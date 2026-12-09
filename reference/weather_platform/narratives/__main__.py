"""CLI: python -m weather_platform.narratives {generate,validate,export} ..."""

from __future__ import annotations

import argparse
from datetime import date

from .generator import run_export, run_generate
from .validate import run_validate


def _iso_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"expected YYYY-MM-DD, got {value!r}") from exc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m weather_platform.narratives",
        description="Generate and validate Gemini weather narratives.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    generate = subparsers.add_parser("generate", help="generate narratives")
    generate.add_argument("--start", type=_iso_date, default=None)
    generate.add_argument("--end", type=_iso_date, default=None)
    generate.add_argument("--limit", type=int, default=None,
                          help="maximum number of generation calls this run")
    generate.add_argument("--force", action="store_true",
                          help="regenerate even when the stored hash matches")
    generate.add_argument("--dry-run", action="store_true",
                          help="show the plan and one prompt without calling the API")
    generate.set_defaults(func=run_generate)

    validate = subparsers.add_parser("validate", help="validate stored narratives")
    validate.add_argument("--start", type=_iso_date, default=None)
    validate.add_argument("--end", type=_iso_date, default=None)
    validate.set_defaults(func=run_validate)

    export = subparsers.add_parser("export", help="write a sample to outputs/")
    export.add_argument("--start", type=_iso_date, default=None)
    export.add_argument("--end", type=_iso_date, default=None)
    export.add_argument("--limit", type=int, default=15)
    export.add_argument("--out", default="outputs/narratives_sample.json")
    export.set_defaults(func=run_export)

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
