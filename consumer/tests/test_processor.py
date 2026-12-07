import json
import os

import pytest

from pipeline.classify import KeywordClassifier
from pipeline.processor import process_batch
from pipeline.repository import InMemoryRepository


def msg(event_id: str, tenant: str = "cafe", text: str = "Terrible service, so slow") -> bytes:
    return json.dumps({"event_id": event_id, "tenant_id": tenant, "source": "app", "text": text}).encode()


def test_classifies_and_stores_one_call_per_tenant():
    clf, repo = KeywordClassifier(), InMemoryRepository()
    batch = [msg("a", "cafe"), msg("b", "cafe", "Great coffee, friendly staff"), msg("c", "hotel", "No parking")]
    result = process_batch(batch, clf, repo)
    assert len(result.stored) == 3
    assert clf.calls == 2  # cafe and hotel, not one call per review
    assert repo.rows["a"][1].sentiment == "negative" and "service" in repo.rows["a"][1].topics
    assert repo.rows["c"][0] == "hotel"


def test_redelivered_and_repeated_events_are_processed_once():
    clf, repo = KeywordClassifier(), InMemoryRepository()
    process_batch([msg("a"), msg("b")], clf, repo)
    again = process_batch([msg("a"), msg("b"), msg("b"), msg("c")], clf, repo)
    assert [c.event_id for c in again.stored] == ["c"]
    assert again.duplicates == 3
    assert len(repo.rows) == 3


def test_malformed_messages_go_to_the_dlq_without_blocking_the_batch():
    repo = InMemoryRepository()
    result = process_batch([b"not json", msg("ok"), json.dumps({"event_id": "x"}).encode()],
                           KeywordClassifier(), repo)
    assert len(result.dead_letters) == 2
    assert [d["index"] for d in result.dead_letters] == [0, 2]  # points back to the original message
    assert [c.event_id for c in result.stored] == ["ok"]


class FlakyClassifier(KeywordClassifier):
    def __init__(self, failures: int) -> None:
        super().__init__()
        self.failures = failures

    def classify(self, items):
        if self.failures > 0:
            self.failures -= 1
            raise TimeoutError("model timeout")
        return super().classify(items)


def test_transient_errors_are_retried():
    result = process_batch([msg("a")], FlakyClassifier(failures=2), InMemoryRepository(), base_delay=0)
    assert [c.event_id for c in result.stored] == ["a"]


def test_persistent_errors_dead_letter_only_that_tenant():
    class BrokenForHotel(KeywordClassifier):
        def classify(self, items):
            if any(i.startswith("h") for i, _ in items):
                raise RuntimeError("provider down")
            return super().classify(items)

    repo = InMemoryRepository()
    result = process_batch([msg("c1", "cafe"), msg("h1", "hotel")], BrokenForHotel(), repo, base_delay=0)
    assert [c.event_id for c in result.stored] == ["c1"]
    assert len(result.dead_letters) == 1 and "provider down" in result.dead_letters[0]["error"]
    assert result.dead_letters[0]["index"] == 1
    assert result.dead_letters[0]["payload"] == msg("h1", "hotel").decode()  # original bytes, ready to replay
    assert "h1" not in repo.rows  # not stored, so a replay from the DLQ will process it


class ForgetfulClassifier(KeywordClassifier):
    """Answers for the first item only and invents an id, like a model that loses track."""

    def classify(self, items):
        first = super().classify(items[:1])
        return first + [first[0].model_copy(update={"event_id": "made-up"})]


def test_events_missing_from_the_model_answer_go_to_the_dlq_not_lost():
    repo = InMemoryRepository()
    result = process_batch([msg("a"), msg("b")], ForgetfulClassifier(), repo, base_delay=0)
    assert result.stored == []
    assert len(result.dead_letters) == 2 and "no result for 1 of 2" in result.dead_letters[0]["error"]
    assert "made-up" not in repo.rows


def test_dlq_headers_carry_the_origin_of_the_message():
    from pipeline.main import dlq_headers

    class Record:
        def topic(self):
            return "reviews.raw"

        def partition(self):
            return 4

        def offset(self):
            return 1234

    headers = dlq_headers(Record(), "classification failed: timeout")
    assert headers["source_topic"] == "reviews.raw"
    assert (headers["source_partition"], headers["source_offset"]) == ("4", "1234")
    assert headers["error"].startswith("classification failed") and headers["failed_at"]


@pytest.mark.skipif(not os.getenv("DATABASE_URL"), reason="needs PostgreSQL")
def test_postgres_repository_is_idempotent():
    from pipeline.repository import PostgresRepository

    repo = PostgresRepository(os.environ["DATABASE_URL"])
    repo.conn.execute("TRUNCATE enriched_reviews")
    clf = KeywordClassifier()
    process_batch([msg("p1"), msg("p2")], clf, repo)
    again = process_batch([msg("p1"), msg("p3")], clf, repo)
    assert [c.event_id for c in again.stored] == ["p3"]
    assert repo.conn.execute("SELECT count(*) FROM enriched_reviews").fetchone()[0] == 3
