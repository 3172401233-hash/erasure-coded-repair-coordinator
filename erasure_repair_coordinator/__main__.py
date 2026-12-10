"""Command-line entry point for the deterministic incident demo."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .scenario import run_incident

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REPORT_PATH = ROOT / "artifacts" / "erasure-repair-report.json"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run the erasure-coded repair coordinator incident simulation."
    )
    parser.add_argument(
        "command",
        nargs="?",
        default="demo",
        choices=("demo", "json", "report"),
        help="demo prints the scenario; json prints it; report writes artifacts JSON",
    )
    parser.add_argument(
        "--report-path",
        default=str(DEFAULT_REPORT_PATH),
        help="JSON report path for the report command",
    )
    args = parser.parse_args(argv)
    report = run_incident(verbose=(args.command == "demo"))
    if args.command == "json":
        print(json.dumps(report.as_dict(), ensure_ascii=False, indent=2))
    elif args.command == "report":
        report_path = Path(args.report_path)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(
            json.dumps(report.as_dict(), ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        print(f"wrote {report_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
