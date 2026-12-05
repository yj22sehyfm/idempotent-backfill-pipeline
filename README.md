# idempotent-backfill-pipeline

Backfill runner for date-partitioned tables. It plans a bounded range of
partitions, claims each one in a metadata table under a deterministic run
key, and only executes partitions that are not already `succeeded`. Kill it
half way and re-run it: finished partitions are skipped, failed ones are
retried, and no row is written twice by the runner itself.

## Why

Ad-hoc backfills (`WHERE day = '...'` in a loop) fail in three predictable
ways: they miss days when nobody is watching, they duplicate rows when a
retry happens, and they leave no record of what completed. This tool is the
boring fix: state is claimed before the write, the plan is derived from
`--start`/`--end`, and every attempt is recorded.

## Data contract

The runner is only as safe as the statement it executes. In exchange for
restarts it expects:

1. **Partition column.** One day per run; the executor receives the day and
   decides the boundary.
2. **Replace, never append.** The `--sql` statement must be idempotent:
   `DELETE` + `INSERT`, `INSERT ... ON CONFLICT`, or a table swap. Plain
   `INSERT INTO` will duplicate on retry.
3. **Stable spec name.** `--spec` is part of the run key. Rename a spec only
   when the destination semantics change; renaming replays every partition.
4. **One writer per table.** Claiming uses the primary key on `run_key`, so
   two concurrent runners cannot both own a partition. A row already marked
   `succeeded` is never retried.
5. **No partial success marker.** A partition is marked `failed` if the
   executor raises, and retried on the next run.

Run keys are `sha256(spec|table|day)[:16]`; replanning after a crash yields
the same keys and therefore the same state rows.

## Install

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -e .
```

Python 3.10+. The CLI stores state in SQLite (`--dsn`, default
`backfill.db`). For Postgres, apply `sql/state.sql` to a `meta` schema and
pass any DB-API cursor to `StateStore` with `placeholder="%s"`.

## Usage

```bash
# inspect without touching the database
backfill plan --spec events-v3 --table daily_events \
  --start 2026-11-01 --end 2026-11-07

# load seven partitions, replacing instead of appending
backfill run --spec events-v3 --table daily_events \
  --start 2026-11-01 --end 2026-11-07 \
  --sql "INSERT INTO daily_events SELECT * FROM events_staging WHERE day = '{day}'"

# state summary for the table
backfill status --table daily_events
```

`run` exits `1` when any partition failed and `2` when the plan is invalid.

## Sample DAG

```python
from airflow import DAG
from airflow.operators.bash import BashOperator
from pendulum import datetime

with DAG(
    dag_id="backfill_daily_events",
    start_date=datetime(2026, 11, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
) as dag:
    BashOperator(
        task_id="run_backfill",
        bash_command=(
            "backfill run --spec events-v3 --table daily_events "
            "--start {{ params.start }} --end {{ params.end }} "
            "--dsn /data/backfill.db "
            "--sql \"INSERT INTO daily_events SELECT * FROM events_staging "
            "WHERE day = '{day}'\""
        ),
        params={"start": "2026-11-01", "end": "2026-11-07"},
    )
```

`max_active_runs=1` is deliberate: the claim table protects correctness, but
one DAG run makes the log easy to follow.

## Runbook

- **Runner died mid-partition.** Re-run the same command. Rows still marked
  `running` are retried; `succeeded` rows are skipped. If the statement is
  not idempotent, fix that first.
- **`status` shows persistent failures.** Read the stderr lines from the
  last run, fix the statement, then re-run. A failed partition is retried
  automatically; there is no manual reset.
- **Wrong spec name used.** Delete the rows for that spec from
  `backfill_runs` (or plan under the intended name) before re-running, or
  the old keys will not match and everything replays.
- **Unexpected duplicate rows.** The executor appended. Switch to
  `DELETE FROM t WHERE day = '{day}'` in front of the load.
- **Long range blocks the metadata table.** Split it with `--step-days 1`
  per week; claims are per partition, so chunks can run in parallel.

## Layout

```
backfill/plan.py    partition planning and run keys
backfill/state.py   claim/finish/counts against the state table
backfill/runner.py  per-partition execution with claim-before-write
backfill/cli.py     plan, run, status
sql/state.sql       Postgres metadata schema
```

## License

MIT, see [LICENSE](LICENSE).
