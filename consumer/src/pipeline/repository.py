"""Where enriched reviews are stored.

Idempotency lives here: the event id is the primary key and inserts ignore
duplicates. With at-least-once delivery from Kafka, a redelivered message is
harmless, which gives effectively-once results without distributed transactions.
"""

from __future__ import annotations

from typing import Protocol

from .classify import Classification


class Repository(Protocol):
    def seen(self, event_ids: list[str]) -> set[str]: ...
    def save(self, tenant_by_event: dict[str, str], results: list[Classification]) -> int: ...


class InMemoryRepository:
    def __init__(self) -> None:
        self.rows: dict[str, tuple[str, Classification]] = {}

    def seen(self, event_ids: list[str]) -> set[str]:
        return {e for e in event_ids if e in self.rows}

    def save(self, tenant_by_event: dict[str, str], results: list[Classification]) -> int:
        new = 0
        for r in results:
            if r.event_id not in self.rows:
                self.rows[r.event_id] = (tenant_by_event[r.event_id], r)
                new += 1
        return new


class PostgresRepository:
    DDL = """
    CREATE TABLE IF NOT EXISTS enriched_reviews (
        event_id text PRIMARY KEY,
        tenant_id text NOT NULL,
        sentiment text NOT NULL,
        topics text[] NOT NULL,
        processed_at timestamptz NOT NULL DEFAULT now()
    );
    CREATE INDEX IF NOT EXISTS enriched_reviews_tenant_idx ON enriched_reviews (tenant_id, processed_at);
    """

    def __init__(self, dsn: str) -> None:
        import psycopg

        self.conn = psycopg.connect(dsn, autocommit=True)
        self.conn.execute(self.DDL)

    def seen(self, event_ids: list[str]) -> set[str]:
        rows = self.conn.execute("SELECT event_id FROM enriched_reviews WHERE event_id = ANY(%s)",
                                 (event_ids,)).fetchall()
        return {r[0] for r in rows}

    def save(self, tenant_by_event: dict[str, str], results: list[Classification]) -> int:
        new = 0
        with self.conn.transaction(), self.conn.cursor() as cur:
            for r in results:
                cur.execute(
                    "INSERT INTO enriched_reviews (event_id, tenant_id, sentiment, topics) VALUES (%s, %s, %s, %s) "
                    "ON CONFLICT (event_id) DO NOTHING",
                    (r.event_id, tenant_by_event[r.event_id], r.sentiment, r.topics),
                )
                new += cur.rowcount
        return new
