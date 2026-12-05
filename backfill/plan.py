"""Deterministic partition plans.

A plan is just a list of partition days derived from a bounded date range.
Run keys are derived from the spec, table and day so replanning after a
crash resolves to the same identifiers and therefore to the same state rows.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
import hashlib
import re

IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]*(\.[a-z_][a-z0-9_]*)?$")


@dataclass(frozen=True)
class Partition:
    table: str
    day: date
    run_key: str


def parse_day(value: str) -> date:
    return date.fromisoformat(value)


def _days(start: date, end: date, step_days: int) -> list[date]:
    if step_days < 1:
        raise ValueError("step_days must be >= 1")
    if end < start:
        raise ValueError("end must not be before start")
    days: list[date] = []
    cursor = start
    while cursor <= end:
        days.append(cursor)
        cursor += timedelta(days=step_days)
    return days


def run_key(spec: str, table: str, day: date) -> str:
    raw = f"{spec}|{table}|{day.isoformat()}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


def build_plan(
    spec: str,
    table: str,
    start: date,
    end: date,
    *,
    step_days: int = 1,
) -> list[Partition]:
    """Return one partition per step in [start, end]."""
    if not spec.strip():
        raise ValueError("spec must not be empty")
    if not IDENTIFIER.match(table):
        raise ValueError(f"unsafe table name: {table!r}")
    days = _days(start, end, step_days)
    return [Partition(table, day, run_key(spec, table, day)) for day in days]
