"""CLI: plan, run and inspect a partition backfill."""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys

from .plan import build_plan, parse_day
from .report import build_report, write_report
from .runner import run_plan
from .state import StateStore


def connect(dsn: str) -> sqlite3.Connection:
    conn = sqlite3.connect(dsn)
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def add_range(p: argparse.ArgumentParser) -> None:
    p.add_argument("--spec", required=True, help="stable spec name, e.g. events-v3")
    p.add_argument("--table", required=True, help="target table")
    p.add_argument("--start", required=True, type=parse_day, help="YYYY-MM-DD")
    p.add_argument("--end", required=True, type=parse_day, help="YYYY-MM-DD")
    p.add_argument("--step-days", type=int, default=1)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="backfill")
    sub = parser.add_subparsers(dest="command", required=True)

    plan_p = sub.add_parser("plan", help="print the partitions a run would touch")
    add_range(plan_p)
    plan_p.add_argument("--dsn", default="backfill.db")

    run_p = sub.add_parser("run", help="execute the plan")
    add_range(run_p)
    run_p.add_argument("--dsn", default="backfill.db")
    run_p.add_argument(
        "--sql",
        required=True,
        help="SQL per partition; {day} is replaced with YYYY-MM-DD",
    )
    run_p.add_argument("--dry-run", action="store_true")
    run_p.add_argument("--report", help="write a JSON run report to this path")

    status_p = sub.add_parser("status", help="count runs per status for a table")
    status_p.add_argument("--table", required=True)
    status_p.add_argument("--dsn", default="backfill.db")

    args = parser.parse_args(argv)

    if args.command == "plan":
        try:
            parts = build_plan(args.spec, args.table, args.start, args.end,
                               step_days=args.step_days)
        except ValueError as exc:
            print(f"plan error: {exc}", file=sys.stderr)
            return 2
        for part in parts:
            print(json.dumps({"run_key": part.run_key, "table": part.table,
                              "day": part.day.isoformat()}))
        return 0

    conn = connect(args.dsn)
    try:
        store = StateStore(conn.cursor(), placeholder="?")
        if args.command == "status":
            print(json.dumps(store.counts(args.table), sort_keys=True))
            return 0

        try:
            parts = build_plan(args.spec, args.table, args.start, args.end,
                               step_days=args.step_days)
        except ValueError as exc:
            print(f"plan error: {exc}", file=sys.stderr)
            return 2

        def execute(part) -> None:
            # executescript allows DELETE + INSERT in one partition step.
            try:
                conn.executescript(args.sql.replace("{day}", part.day.isoformat()))
                conn.commit()
            except sqlite3.Error:
                conn.rollback()
                raise

        summary = run_plan(
            parts,
            execute,
            store,
            dry_run=args.dry_run,
            on_event=lambda level, part, msg: print(f"[{level}] {msg}"),
        )
        print(json.dumps(summary.as_dict()))
        if args.report:
            report = build_report(summary, spec=args.spec, table=args.table,
                                  start=args.start, end=args.end)
            write_report(report, args.report)
        if summary.failed or summary.errors:
            for line in summary.errors:
                print(f"[fail] {line}", file=sys.stderr)
            return 1
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
