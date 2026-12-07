"""Batch processing, independent of Kafka so it can be tested without a broker.

For each polled batch:
1. parse and validate; malformed messages go to the dead-letter queue (DLQ);
2. drop events already processed (idempotency);
3. classify the rest in one call per tenant, retrying with exponential backoff;
4. store results; if classification keeps failing, the events go to the DLQ
   with the reason, so the partition is never blocked by one bad batch.
Offsets are committed only after this returns (at-least-once).
"""

from __future__ import annotations

import json
import time
from collections import defaultdict
from dataclasses import dataclass, field

from pydantic import BaseModel, Field, ValidationError

from .classify import Classification, Classifier
from .repository import Repository


class ReviewEvent(BaseModel):
    event_id: str = Field(min_length=1)
    tenant_id: str = Field(min_length=1)
    source: str = "unknown"
    text: str = Field(min_length=1, max_length=5000)


@dataclass
class BatchResult:
    stored: list[Classification] = field(default_factory=list)
    duplicates: int = 0
    # each dead letter: {"index": position in the input batch, "payload": original message, "error": reason}
    dead_letters: list[dict] = field(default_factory=list)


def _with_retries(fn, attempts: int, base_delay: float):
    for attempt in range(attempts):
        try:
            return fn()
        except Exception:
            if attempt == attempts - 1:
                raise
            time.sleep(base_delay * 2**attempt)


class IncompleteClassification(Exception):
    """The model answered, but not for every event in the batch."""


def _classify_all(classifier: Classifier, items: list[ReviewEvent]) -> list[Classification]:
    """Call the classifier and check the answer covers exactly the events sent.

    A model can skip an item or invent an id. Ids that were not sent are ignored;
    a missing id fails the call, so it is retried and, if it keeps failing, the
    events go to the DLQ instead of being committed without a result.
    """
    expected = {e.event_id for e in items}
    results = {
        c.event_id: c for c in classifier.classify([(e.event_id, e.text) for e in items]) if c.event_id in expected
    }
    missing = expected - results.keys()
    if missing:
        raise IncompleteClassification(f"no result for {len(missing)} of {len(expected)} events")
    return [results[e.event_id] for e in items]


def process_batch(
    raw_messages: list[bytes], classifier: Classifier, repo: Repository, attempts: int = 3, base_delay: float = 0.2
) -> BatchResult:
    result = BatchResult()
    events: list[ReviewEvent] = []
    position: dict[str, int] = {}  # event id -> index of its first message in the batch
    for index, raw in enumerate(raw_messages):
        try:
            event = ReviewEvent.model_validate(json.loads(raw))
        except (json.JSONDecodeError, ValidationError) as exc:
            result.dead_letters.append(
                {"index": index, "payload": raw.decode("utf-8", "replace"), "error": f"invalid: {exc}"[:300]}
            )
            continue
        events.append(event)
        position.setdefault(event.event_id, index)

    # Duplicates inside the batch and across batches are both dropped.
    unique = list({e.event_id: e for e in events}.values())
    already = repo.seen([e.event_id for e in unique])
    result.duplicates = len(events) - len(unique) + len(already)
    pending = [e for e in unique if e.event_id not in already]

    by_tenant: dict[str, list[ReviewEvent]] = defaultdict(list)
    for e in pending:
        by_tenant[e.tenant_id].append(e)

    for tenant, items in by_tenant.items():
        try:
            classified = _with_retries(lambda items=items: _classify_all(classifier, items), attempts, base_delay)
        except Exception as exc:  # noqa: BLE001
            # The original bytes go to the DLQ, so a replay sends exactly what the producer sent.
            result.dead_letters.extend(
                {
                    "index": position[e.event_id],
                    "payload": raw_messages[position[e.event_id]].decode("utf-8", "replace"),
                    "error": f"classification failed: {exc}"[:300],
                }
                for e in items
            )
            continue
        repo.save({e.event_id: tenant for e in items}, classified)
        result.stored.extend(classified)
    return result
