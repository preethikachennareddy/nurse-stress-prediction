"""Line coverage of the unit tests, as one small JSON for the README badges.

    pytest --cov --cov-report=json:coverage.json tests
    (cd flink-stress-data-processor && mvn verify)            # writes target/site/jacoco/jacoco.csv
    python scripts/coverage_summary.py --python coverage.json \\
        --java flink-stress-data-processor/target/site/jacoco/jacoco.csv --out reports/coverage.json

CI runs the Python and Java halves in separate jobs; each prints its half with --print, and the
two halves from one CI run are combined into reports/coverage.json (source: that run).
Stdlib only.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from typing import Any, Dict, Optional

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))


def python_summary(path: str) -> Dict[str, Any]:
    with open(path, encoding="utf-8") as fh:
        totals = json.load(fh)["totals"]
    return {"lines_covered": totals["covered_lines"], "lines": totals["num_statements"],
            "line_percent": round(100.0 * totals["covered_lines"] / max(totals["num_statements"], 1), 1),
            "tool": "coverage.py (pytest-cov)"}


def java_summary(path: str) -> Dict[str, Any]:
    with open(path, encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    covered = sum(int(r["LINE_COVERED"]) for r in rows)
    total = covered + sum(int(r["LINE_MISSED"]) for r in rows)
    b_cov = sum(int(r["BRANCH_COVERED"]) for r in rows)
    b_tot = b_cov + sum(int(r["BRANCH_MISSED"]) for r in rows)
    return {"lines_covered": covered, "lines": total, "line_percent": round(100.0 * covered / max(total, 1), 1),
            "branch_percent": round(100.0 * b_cov / max(b_tot, 1), 1), "tool": "JaCoCo"}


def badge_color(percent: float) -> str:
    return "brightgreen" if percent >= 90 else "green" if percent >= 80 else "yellow" if percent >= 70 else "orange"


def badge(label: str, percent: Optional[float]) -> str:
    """Markdown for a static shields.io badge (no third-party coverage service)."""
    if percent is None:
        return f"![{label} coverage not measured](https://img.shields.io/badge/{label.replace(' ', '_')}_coverage-TODO-lightgrey)"
    return (f"![{label} coverage {percent:.0f}%](https://img.shields.io/badge/{label.replace(' ', '_')}"
            f"_coverage-{percent:.0f}%25-{badge_color(percent)})")


def main(argv: Optional[list] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--python")
    ap.add_argument("--java")
    ap.add_argument("--out")
    ap.add_argument("--print", action="store_true", help="print the summary as one JSON line")
    args = ap.parse_args(argv)
    out: Dict[str, Any] = {}
    if args.python:
        out["python"] = python_summary(args.python)
    if args.java:
        out["java"] = java_summary(args.java)
    if args.out:
        from datetime import datetime, timezone

        from common import run_source
        out["checked_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        out["source"] = run_source()
        with open(args.out, "w", encoding="utf-8") as fh:
            json.dump(out, fh, indent=2)
            fh.write("\n")
    if args.print or not args.out:
        print("COVERAGE " + json.dumps(out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
