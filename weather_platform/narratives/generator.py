"""Bulk Gemini narrative generation with idempotency, rate limiting and export."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import time
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from dotenv import load_dotenv
from google import genai
from google.genai import errors, types

from ..config import PipelineConfig, get_config
from .prompt import SYSTEM_INSTRUCTION, NarrativePayload, build_prompt
from .store import (
    StationDay,
    connect,
    ensure_schema,
    load_narrative,
    load_narratives,
    load_station_days,
    write_narrative,
)


class QuotaExhausted(RuntimeError):
    """The free-tier quota is spent; stop and leave the rest pending."""


class RateLimiter:
    """Space request starts so the configured requests-per-minute is respected."""

    def __init__(self, rpm: int) -> None:
        self.interval = 60.0 / max(rpm, 1)
        self._last = 0.0

    def wait(self) -> None:
        now = time.monotonic()
        delay = self.interval - (now - self._last)
        if delay > 0:
            time.sleep(delay)
        self._last = time.monotonic()


@dataclass(frozen=True)
class Plan:
    day: StationDay
    input_hash: str


def compute_input_hash(day: StationDay, model: str, prompt_version: str) -> str:
    payload = {
        "station_id": day.station_id,
        "obs_date": day.obs_date.isoformat(),
        "model": model,
        "prompt_version": prompt_version,
        "measurements": [
            [element, round(value, 3), unit]
            for element, value, unit in day.measurements
        ],
    }
    encoded = json.dumps(payload, sort_keys=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def client_from_env(config: PipelineConfig) -> genai.Client:
    load_dotenv()
    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not api_key:
        raise SystemExit(
            "GEMINI_API_KEY is not set. Copy .env.example to .env and add a key "
            "from https://aistudio.google.com/apikey"
        )
    return genai.Client(
        api_key=api_key,
        http_options=types.HttpOptions(
            timeout=config.narratives.timeout_seconds * 1000
        ),
    )


def _error_code(exc: Exception) -> int | None:
    code = getattr(exc, "code", None)
    try:
        return int(code) if code is not None else None
    except (TypeError, ValueError):
        return None


def generate_payload(
    client: genai.Client,
    config: PipelineConfig,
    limiter: RateLimiter,
    day: StationDay,
) -> tuple[NarrativePayload, int]:
    prompt = build_prompt(day)
    attempt = 0
    while True:
        attempt += 1
        limiter.wait()
        try:
            response = client.models.generate_content(
                model=config.narratives.model,
                contents=prompt,
                config=types.GenerateContentConfig(
                    system_instruction=SYSTEM_INSTRUCTION,
                    temperature=config.narratives.temperature,
                    response_mime_type="application/json",
                    response_schema=NarrativePayload,
                ),
            )
            payload = getattr(response, "parsed", None)
            if payload is None:
                payload = NarrativePayload.model_validate_json(response.text)
            return payload, attempt
        except errors.APIError as exc:
            code = _error_code(exc)
            retryable = code == 429 or (code is not None and 500 <= code < 600)
            if not retryable or attempt > config.narratives.max_retries:
                if code == 429:
                    raise QuotaExhausted(str(exc)) from exc
                raise
            delay = min(2 ** (attempt - 1), 30)
            print(f"    retry {attempt}/{config.narratives.max_retries} "
                  f"after {delay}s (HTTP {code})")
            time.sleep(delay)
        except Exception as exc:  # noqa: BLE001 - re-raised unless transient
            # Proxy TLS resets and read timeouts are transient; treat them like
            # a 5xx. Anything else is a real bug and propagates.
            transient = isinstance(exc, (ConnectionError, TimeoutError, OSError)) or any(
                token in type(exc).__name__
                for token in ("Connect", "Timeout", "Transport")
            )
            if not transient or attempt > config.narratives.max_retries:
                raise
            delay = min(2 ** (attempt - 1), 30)
            print(f"    retry {attempt}/{config.narratives.max_retries} "
                  f"after {delay}s ({type(exc).__name__})")
            time.sleep(delay)


def plan_window(
    connection,
    config: PipelineConfig,
    start: date,
    end: date,
    force: bool,
) -> tuple[list[Plan], int]:
    days = load_station_days(connection, config, start, end)
    plans: list[Plan] = []
    skipped = 0
    for day in days:
        digest = compute_input_hash(day, config.narratives.model, config.narratives.prompt_version)
        existing = load_narrative(
            connection,
            day.station_id,
            day.obs_date,
            config.narratives.model,
            config.narratives.prompt_version,
        )
        if (
            existing is not None
            and existing.status == "ok"
            and existing.input_hash == digest
            and not force
        ):
            skipped += 1
            continue
        plans.append(Plan(day=day, input_hash=digest))
    return plans, skipped


def run_generate(args: argparse.Namespace) -> int:
    config = get_config()
    start = args.start or config.narratives.start
    end = args.end or config.narratives.end
    connection = connect(config.duckdb_path)
    try:
        ensure_schema(connection)
        plans, skipped = plan_window(connection, config, start, end, args.force)
        total = len(plans) + skipped
        print(f"Model: {config.narratives.model} (prompt {config.narratives.prompt_version})")
        print(f"Window: {start} .. {end}")
        print(f"Station-days: {total}  already ok: {skipped}  to generate: {len(plans)}")

        if args.dry_run:
            if plans:
                print("\n--- sample prompt ---")
                print(build_prompt(plans[0].day))
            return 0
        if not plans:
            print("Nothing to generate.")
            return 0
        if args.limit is not None:
            plans = plans[: args.limit]
            print(f"Limit: generating at most {len(plans)}")

        client = client_from_env(config)
        limiter = RateLimiter(config.narratives.rpm)

        for plan in plans:
            write_narrative(
                connection,
                station_id=plan.day.station_id,
                obs_date=plan.day.obs_date,
                metro=plan.day.metro,
                model=config.narratives.model,
                prompt_version=config.narratives.prompt_version,
                input_hash=plan.input_hash,
                narrative=None,
                facts_json=None,
                status="pending",
                attempts=0,
                error=None,
            )

        generated = failed = 0
        quota_stop = False
        for plan in plans:
            label = f"{plan.day.obs_date} {plan.day.metro:<9}"
            try:
                payload, attempts = generate_payload(client, config, limiter, plan.day)
            except QuotaExhausted as exc:
                quota_stop = True
                print(f"  {label} quota exhausted, stopping: {exc}")
                break
            except Exception as exc:  # noqa: BLE001 - record and continue
                failed += 1
                write_narrative(
                    connection,
                    station_id=plan.day.station_id,
                    obs_date=plan.day.obs_date,
                    metro=plan.day.metro,
                    model=config.narratives.model,
                    prompt_version=config.narratives.prompt_version,
                    input_hash=plan.input_hash,
                    narrative=None,
                    facts_json=None,
                    status="error",
                    attempts=0,
                    error=f"{type(exc).__name__}: {exc}",
                )
                print(f"  {label} ERROR {type(exc).__name__}: {exc}")
                continue

            write_narrative(
                connection,
                station_id=plan.day.station_id,
                obs_date=plan.day.obs_date,
                metro=plan.day.metro,
                model=config.narratives.model,
                prompt_version=config.narratives.prompt_version,
                input_hash=plan.input_hash,
                narrative=payload.narrative,
                facts_json=json.dumps(
                    [fact.model_dump() for fact in payload.facts], ensure_ascii=False
                ),
                status="ok",
                attempts=attempts,
                error=None,
            )
            generated += 1
            print(f"  {label} ok (attempt {attempts}, {len(payload.facts)} facts)")

        print(
            f"\nGenerated {generated}, failed {failed}, "
            f"still pending {len(plans) - generated - failed}"
        )
        if quota_stop:
            print("Quota exhausted. Pending rows are stored; rerun "
                  "`make narratives-full` later to resume.")
        # Per-row failures are persisted with status='error' and are retried by
        # the next run, so a partial batch is a resumable success, not a crash.
        return 0
    finally:
        connection.close()


def run_export(args: argparse.Namespace) -> int:
    config = get_config()
    start = args.start or config.narratives.start
    end = args.end or config.narratives.end
    connection = connect(config.duckdb_path, read_only=True)
    try:
        rows = load_narratives(
            connection,
            start,
            end,
            config.narratives.model,
            config.narratives.prompt_version,
        )
    finally:
        connection.close()

    ok_rows = [row for row in rows if row.status == "ok"]
    if args.limit is not None:
        ok_rows = ok_rows[: args.limit]

    out_path = Path(args.out or "outputs/narratives_sample.json")
    out_path.parent.mkdir(parents=True, exist_ok=True)

    def serialize(row) -> dict:
        return {
            "station_id": row.station_id,
            "obs_date": row.obs_date.isoformat(),
            "metro": row.metro,
            "narrative": row.narrative,
            "facts": json.loads(row.facts_json) if row.facts_json else [],
            "model": row.model,
            "prompt_version": row.prompt_version,
            "input_hash": row.input_hash,
            "generated_at": row.generated_at.isoformat() if row.generated_at else None,
        }

    payload = {
        "model": config.narratives.model,
        "prompt_version": config.narratives.prompt_version,
        "window": {"start": start.isoformat(), "end": end.isoformat()},
        "count": len(ok_rows),
        "narratives": [serialize(row) for row in ok_rows],
    }
    out_path.write_text(
        json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )

    markdown_path = out_path.with_suffix(".md")
    lines = [
        f"# Narrative sample: {config.narratives.model} ({config.narratives.prompt_version})",
        "",
        f"{len(ok_rows)} station-days from {start} to {end}.",
        "",
    ]
    current_date = None
    for row in ok_rows:
        if row.obs_date != current_date:
            current_date = row.obs_date
            lines.append(f"## {current_date.isoformat()}")
            lines.append("")
        lines.append(f"**{row.metro}** ({row.station_id})")
        lines.append("")
        lines.append(row.narrative or "")
        lines.append("")
        facts = json.loads(row.facts_json) if row.facts_json else []
        lines.append(
            "Facts: " + ", ".join(
                f"{f['element']}={f['value']} {f['unit']}" for f in facts
            )
        )
        lines.append("")
    markdown_path.write_text("\n".join(lines), encoding="utf-8")

    print(f"Wrote {len(ok_rows)} narratives to {out_path} and {markdown_path}")
    return 0
