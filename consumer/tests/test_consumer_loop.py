"""Runs the real consumer loop (`pipeline.main.run`) against an in-memory fake broker,
to check what reaches the output topics and when offsets are committed."""

import json

import pytest

from pipeline import main


class Err:
    def __init__(self, fatal: bool = False) -> None:
        self._fatal = fatal

    def fatal(self) -> bool:
        return self._fatal

    def __str__(self) -> str:
        return "broker error"


class Msg:
    def __init__(self, value: bytes, offset: int, key: bytes = b"cafe", error=None) -> None:
        self._value, self._offset, self._key, self._error = value, offset, key, error

    def value(self):
        return self._value

    def key(self):
        return self._key

    def topic(self):
        return "reviews.raw"

    def partition(self):
        return 0

    def offset(self):
        return self._offset

    def error(self):
        return self._error


def event(event_id: str) -> bytes:
    return json.dumps({"event_id": event_id, "tenant_id": "cafe", "text": "slow service"}).encode()


def run_loop(monkeypatch, batches, delivery_error=None):
    produced, commits = [], []

    class FakeConsumer:
        def __init__(self, _conf):
            self.batches = list(batches)

        def subscribe(self, _topics):
            pass

        def consume(self, num_messages, timeout):
            if not self.batches:
                raise KeyboardInterrupt  # ends the loop after the last batch
            return self.batches.pop(0)

        def commit(self, asynchronous):
            commits.append(True)

        def close(self):
            pass

    class FakeProducer:
        def __init__(self, _conf):
            self.callbacks = []

        def produce(self, topic, key=None, value=None, headers=None, on_delivery=None):
            produced.append({"topic": topic, "key": key, "value": value, "headers": headers})
            self.callbacks.append(on_delivery)

        def flush(self, _timeout):
            for cb in self.callbacks:
                cb(delivery_error, None)
            self.callbacks.clear()
            return 0

    monkeypatch.setattr(main, "Consumer", FakeConsumer)
    monkeypatch.setattr(main, "Producer", FakeProducer)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("LLM_PROVIDER", "offline")
    with pytest.raises(KeyboardInterrupt):
        main.run()
    return produced, commits


def test_valid_and_invalid_messages_reach_the_right_topics_and_the_batch_is_committed(monkeypatch):
    produced, commits = run_loop(monkeypatch, [[Msg(event("e1"), 10), Msg(b"not json", 11, key=b"hotel")]])
    enriched = [p for p in produced if p["topic"] == "reviews.enriched"]
    dlq = [p for p in produced if p["topic"] == "reviews.dlq"]
    assert len(enriched) == 1 and len(dlq) == 1
    assert dlq[0]["key"] == b"hotel" and dlq[0]["value"] == "not json"
    assert dlq[0]["headers"]["source_offset"] == "11" and dlq[0]["headers"]["source_topic"] == "reviews.raw"
    assert commits == [True]


def test_failed_delivery_stops_before_committing(monkeypatch):
    with pytest.raises(main.DeliveryFailed):
        run_loop(monkeypatch, [[Msg(event("e2"), 20)]], delivery_error="broker down")


def test_broker_errors_are_logged_and_fatal_ones_stop_the_consumer(monkeypatch, caplog):
    with caplog.at_level("WARNING"):
        produced, commits = run_loop(monkeypatch, [[Msg(b"", 30, error=Err()), Msg(event("e3"), 31)]])
    assert "kafka_error" in caplog.text and len(produced) == 1 and commits == [True]
    with pytest.raises(RuntimeError, match="fatal Kafka error"):
        run_loop(monkeypatch, [[Msg(b"", 40, error=Err(fatal=True))]])
