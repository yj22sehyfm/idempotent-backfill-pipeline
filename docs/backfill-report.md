# Run reports

`backfill run --report PATH` writes a JSON report after every attempt,
including dry runs. Use it when the runner is driven by a scheduler that
needs structured output rather than stderr parsing.

## Shape

```json
{
  "spec": "events-v3",
  "table": "daily_events",
  "range": {"start": "2026-11-01", "end": "2026-11-07"},
  "counts": {"ran": 6, "skipped": 1, "failed": 1, "planned": 0},
  "failed_partitions": ["daily_events@2026-11-05"],
  "errors": ["daily_events@2026-11-05: no such column: session_id"],
  "generated_at": "2026-12-05T09:14:02+00:00"
}
```

`failed_partitions` is derived from the executor error prefix, so it carries
only `table@day`, not the exception text. `errors` keeps the full lines for
the on-call human.

## Airflow

Pass the report path through XCom-free storage instead of scraping logs:

```python
BashOperator(
    task_id="run_backfill",
    bash_command=(
        "backfill run --spec events-v3 --table daily_events "
        "--start {{ params.start }} --end {{ params.end }} "
        "--dsn /data/backfill.db --report /data/reports/events-v3.json "
        "--sql \"...\""
    ),
    params={"start": "2026-11-01", "end": "2026-11-07"},
)
```

Point the task at the report in a downstream quality gate and fail fast on
`counts.failed > 0`; the runner already exits `1` in that case.

## Retention

Reports are per-attempt and overwrite by path. Archive them under a
date-stamped prefix when an audit trail matters; they contain no row data,
so they are safe to store longer than the state database.
