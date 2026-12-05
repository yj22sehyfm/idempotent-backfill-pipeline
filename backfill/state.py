"""Run state. One row per (spec, table, day); the primary key is the guard."""
from __future__ import annotations

from dataclasses import dataclass

SCHEMA = """
CREATE TABLE IF NOT EXISTS backfill_runs (
    run_key       TEXT PRIMARY KEY,
    table_name    TEXT NOT NULL,
    partition_day TEXT NOT NULL,
    status        TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed')),
    started_at    TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at   TEXT
)
"""

CLAIM = (
    "INSERT INTO backfill_runs (run_key, table_name, partition_day, status) "
    "VALUES ({p}, {p}, {p}, 'running') "
    "ON CONFLICT (run_key) DO NOTHING"
)
LOOKUP = "SELECT status FROM backfill_runs WHERE run_key = {p}"
FINISH = (
    "UPDATE backfill_runs SET status = {p}, finished_at = CURRENT_TIMESTAMP "
    "WHERE run_key = {p}"
)
COUNTS = (
    "SELECT status, COUNT(*) FROM backfill_runs "
    "WHERE table_name = {p} GROUP BY status"
)


@dataclass
class StateStore:
    """DB-API cursor wrapper.

    `placeholder` is `%s` for psycopg and `?` for sqlite3. Claiming is a
    single INSERT ... ON CONFLICT, so two concurrent runners cannot both
    own the same partition.
    """

    cursor: object
    placeholder: str = "%s"

    def __post_init__(self) -> None:
        self.cursor.execute(SCHEMA)
        self.cursor.connection.commit()

    def _sql(self, template: str) -> str:
        return template.format(p=self.placeholder)

    def claim(self, run_key: str, table: str, day: str) -> bool:
        self.cursor.execute(self._sql(CLAIM), (run_key, table, day))
        claimed = self.cursor.rowcount == 1
        self.cursor.connection.commit()
        if claimed:
            return True
        self.cursor.execute(self._sql(LOOKUP), (run_key,))
        row = self.cursor.fetchone()
        # A row that already succeeded is skipped; failed or interrupted
        # runs are safe to retry because the partition write is idempotent.
        return row is not None and row[0] != "succeeded"

    def finish(self, run_key: str, status: str) -> None:
        if status not in ("succeeded", "failed"):
            raise ValueError(f"bad terminal status: {status}")
        self.cursor.execute(self._sql(FINISH), (status, run_key))
        self.cursor.connection.commit()

    def counts(self, table: str) -> dict[str, int]:
        self.cursor.execute(self._sql(COUNTS), (table,))
        return {status: count for status, count in self.cursor.fetchall()}
