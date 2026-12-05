"""Machine-readable run report, written next to the operator log."""
from __future__ import annotations

import json
from datetime import date, datetime, timezone
from pathlib import Path

from .runner import Summary


def build_report(
    summary: Summary,
    *,
    spec: str,
    table: str,
    start: date,
    end: date,
) -> dict:
    """Serialize what a run did without leaking executor row payloads."""
    return {
        "spec": spec,
        "table": table,
        "range": {"start": start.isoformat(), "end": end.isoformat()},
        "counts": summary.as_dict(),
        "failed_partitions": [line.split(":", 1)[0] for line in summary.errors],
        "errors": list(summary.errors),
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


def write_report(report: dict, path: str) -> Path:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return target
