"""Command line entry point: parses arguments and wires the pipeline stages together."""

import argparse
import os
import sys
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from weather_platform.adapters.config import ConfigError, Narrative, PipelineConfig, load_config
from weather_platform.adapters.fetch import SourceClient
from weather_platform.adapters.gemini import GeminiClient, GeminiError, api_key
from weather_platform.adapters.store import LandingStore
from weather_platform.adapters.warehouse import connect
from weather_platform.pipeline import ingest, land, narrate

CONFIG_PATH = os.environ.get("WEATHER_CONFIG", "/app/config/pipeline.yml")
WAREHOUSE_PATH = os.environ.get("WEATHER_DUCKDB_PATH", "/data/warehouse/weather.duckdb")


def _land(config: PipelineConfig, args: argparse.Namespace) -> int:
    store = LandingStore(args.landing_root or config.landing_root)
    client = SourceClient(
        timeout=config.source.timeout_seconds,
        attempts=config.source.attempts,
        backoff_seconds=config.source.backoff_seconds,
    )
    run_id = args.run_id or f"local__{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}"
    try:
        manifest = land.run(config, client=client, store=store, run_id=run_id, force=args.force)
    except land.LandingError as exc:
        _print(land.report(exc.manifest))
        for error in exc.manifest.errors:
            print(f"error: {error}", file=sys.stderr)
        return 1
    finally:
        client.close()
    _print(land.report(manifest))
    return 0


def _ingest(config: PipelineConfig, args: argparse.Namespace) -> int:
    store = LandingStore(args.landing_root or config.landing_root)
    try:
        manifest_path = (
            store.manifest_path(args.run_id) if args.run_id else ingest.latest_manifest(store)
        )
    except ingest.IngestError as exc:
        _error(exc)
        return 1
    print(f"manifest {manifest_path.relative_to(store.root).as_posix()}")

    conn = connect(args.warehouse)
    try:
        outcomes = ingest.run(conn, store, manifest_path)
    except ingest.IngestError as exc:
        _print(ingest.report(exc.outcomes))
        _error(exc)
        return 1
    finally:
        conn.close()
    _print(ingest.report(outcomes))
    return 0


def _narrate(config: PipelineConfig, args: argparse.Namespace) -> int:
    settings = config.narrative
    cities = {target.station_id: target.city or target.name for target in config.targets}
    conn = connect(args.warehouse)
    try:
        if args.supersede:
            count = narrate.supersede(conn, settings)
            print(
                f"superseded {count} narrative(s) not matching "
                f"model {settings.model} prompt {settings.prompt_version}"
            )
            return 0
        if args.dry_run:
            requests = narrate.read_requests(conn, settings, cities, limit=args.limit)
            print(f"model {settings.model} prompt {settings.prompt_version}")
            print(f"{len(requests)} request(s) pending")
            if requests:
                print(narrate.build_prompt(requests[0]))
            return 0

        generator = GeminiClient(api_key(), min_interval=60.0 / settings.requests_per_minute)
        result = narrate.run(
            conn,
            settings,
            cities,
            generator,
            limit=args.limit,
            output_dir=args.output_dir,
            validate_llm=args.validate_llm,
        )
    except (narrate.NarrativeError, GeminiError) as exc:
        _error(exc)
        return 1
    finally:
        conn.close()
    return _narrate_report(settings, result)


def _narrate_report(settings: Narrative, run: narrate.NarrativeRun) -> int:
    invalid = [result for result in run.results if not result.validation.passed]
    print(f"model {settings.model} prompt {settings.prompt_version}")
    print(f"{len(run.results)} narrative(s) generated, {len(run.failures)} failed")
    print(f"validation: {len(run.results) - len(invalid)} passed, {len(invalid)} failed")
    if run.output_path:
        print(f"wrote {run.output_path}")
    for failure in run.failures:
        print(
            f"failed {failure.station_id} {failure.observation_date}: {failure.error}",
            file=sys.stderr,
        )
    for result in invalid:
        print(
            f"validation failed {result.request.station_id} "
            f"{result.request.observation_date}: " + "; ".join(result.validation.issues),
            file=sys.stderr,
        )
    return 1 if run.failures or invalid else 0


def _print(lines: list[str]) -> None:
    for line in lines:
        print(line)


def _error(error: object) -> None:
    print(f"error: {error}", file=sys.stderr)


def parser() -> argparse.ArgumentParser:
    command = argparse.ArgumentParser(
        prog="python -m weather_platform",
        description="Local GHCN-Daily pipeline: land, ingest, transform, narrate.",
        epilog="Typical order: land -> ingest -> dbt build -> narrate.",
    )
    stages = command.add_subparsers(dest="stage", required=True)

    land_cmd = stages.add_parser("land", help="fetch source files into the landing store")
    _config_argument(land_cmd)
    land_cmd.add_argument("--landing-root", type=Path)
    land_cmd.add_argument("--run-id")
    land_cmd.add_argument(
        "--force", action="store_true", help="ignore cached validators and re-download"
    )

    ingest_cmd = stages.add_parser("ingest", help="load the newest landed manifest")
    _config_argument(ingest_cmd)
    ingest_cmd.add_argument("--landing-root", type=Path)
    _warehouse_argument(ingest_cmd)
    ingest_cmd.add_argument("--run-id", help="land run to ingest; defaults to the newest manifest")

    narrate_cmd = stages.add_parser("narrate", help="generate narratives for pending station-days")
    _config_argument(narrate_cmd)
    _warehouse_argument(narrate_cmd)
    narrate_cmd.add_argument("--limit", type=int)
    narrate_cmd.add_argument("--output-dir", type=Path)
    narrate_cmd.add_argument(
        "--dry-run", action="store_true", help="show pending work without calling Gemini"
    )
    narrate_cmd.add_argument("--validate-llm", action="store_true")
    narrate_cmd.add_argument(
        "--supersede",
        action="store_true",
        help="mark narratives produced by other models or prompt versions as superseded",
    )
    return command


def _config_argument(command: argparse.ArgumentParser) -> None:
    command.add_argument("--config", default=CONFIG_PATH)


def _warehouse_argument(command: argparse.ArgumentParser) -> None:
    command.add_argument("--warehouse", default=WAREHOUSE_PATH)


STAGES = {"land": _land, "ingest": _ingest, "narrate": _narrate}


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        config = load_config(args.config)
    except ConfigError as exc:
        _error(exc)
        return 1
    try:
        return STAGES[args.stage](config, args)
    except duckdb.Error as exc:
        _error(exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
