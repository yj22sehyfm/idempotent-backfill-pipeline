"""Plan execution with claim-before-write semantics."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable

from .plan import Partition
from .state import StateStore

Executor = Callable[[Partition], None]
EventHook = Callable[[str, Partition, str], None]


@dataclass
class Summary:
    ran: int = 0
    skipped: int = 0
    failed: int = 0
    planned: int = 0
    errors: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return {
            "ran": self.ran,
            "skipped": self.skipped,
            "failed": self.failed,
            "planned": self.planned,
        }


def _noop(_level: str, _part: Partition, _message: str) -> None:
    return None


def run_plan(
    partitions: list[Partition],
    execute: Executor,
    store: StateStore,
    *,
    dry_run: bool = False,
    on_event: EventHook = _noop,
) -> Summary:
    """Execute every planned partition at most once per successful run.

    A failed partition is reported and re-run on the next invocation; the
    executor must upsert or replace the partition, never append.
    """
    summary = Summary()
    for part in partitions:
        label = f"{part.table}@{part.day.isoformat()}"
        if dry_run:
            summary.planned += 1
            on_event("plan", part, f"would backfill {label}")
            continue
        if not store.claim(part.run_key, part.table, part.day.isoformat()):
            summary.skipped += 1
            on_event("skip", part, f"already succeeded {label}")
            continue
        try:
            execute(part)
        except Exception as exc:  # noqa: BLE001 - per-partition isolation
            store.finish(part.run_key, "failed")
            summary.failed += 1
            summary.errors.append(f"{label}: {exc}")
            on_event("fail", part, f"{label}: {exc}")
            continue
        store.finish(part.run_key, "succeeded")
        summary.ran += 1
        on_event("run", part, f"backfilled {label}")
    return summary
