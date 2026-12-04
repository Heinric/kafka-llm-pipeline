# kafka-llm-pipeline

An event pipeline that enriches customer reviews with an LLM as they arrive: a Go producer publishes to Kafka, a Python consumer classifies reviews in micro-batches and stores the results in PostgreSQL. It is built for the unhappy paths: duplicates, malformed messages, provider timeouts and replays.

## The problem

Calling an LLM inside a request path, one item at a time, breaks under real traffic: spikes hit rate limits, a provider timeout loses data, retries create duplicates, and one bad message can block everything behind it. Moving the model call into a stream solves the coupling, but only if delivery semantics are handled on purpose.

## Architecture

```
 reviews.jsonl ─▶ Go producer ──▶ Kafka (Redpanda)  reviews.raw  [6 partitions, key = tenant]
                  idempotent, acks=all                    │
                                                          ▼
                                       Python consumer (group: review-enricher)
                                       poll 100 ─▶ validate ─▶ drop duplicates ─▶ 1 LLM call per tenant
                                                          │            │ retries with backoff
                                       ┌──────────────────┼────────────┴──────────────┐
                                       ▼                  ▼                           ▼
                               PostgreSQL           reviews.enriched           reviews.dlq (+ error header)
                       (event_id PK, ON CONFLICT DO NOTHING)
                                       commit offsets only after the batch is handled
```

- **Ordering per tenant.** The record key is the tenant, so each tenant's events stay in order within a partition.
- **At-least-once + idempotent writes = effectively once.** Offsets are committed after processing; a redelivered event hits the `event_id` primary key and is ignored. The producer derives a deterministic id when the source has none, so a re-sent review is recognized too.
- **Micro-batching.** One model call per tenant per batch instead of one per review: fewer requests, fewer repeated instruction tokens, easier rate limiting.
- **Retries, then the DLQ.** Provider errors are retried with exponential backoff; if they persist, only that tenant's events go to `reviews.dlq` with the reason, and the rest of the batch moves on.
- **Validation at both ends.** The producer refuses events without tenant or text; the consumer sends malformed JSON to the DLQ instead of crashing.

## Run it

```bash
docker compose up -d --build                  # Redpanda, PostgreSQL, topics and the consumer
docker compose --profile load run producer    # publishes the sample 20 times (duplicates included on purpose)
docker compose logs -f consumer               # batch, stored, duplicates, dlq, llm_calls per batch
docker compose exec db psql -U postgres pipeline -c "select tenant_id, sentiment, count(*) from enriched_reviews group by 1, 2"
```

Publishing the same file 20 times stores each review once: the other 19 copies are counted as duplicates.

To classify with Claude instead of the offline keyword model, set `LLM_PROVIDER=anthropic` and `ANTHROPIC_API_KEY` before `docker compose up`.

## Tests

```bash
cd producer && go test ./...                  # validation, deterministic ids, tenant keys
cd consumer && pip install -e ".[dev]" && pytest -q
DATABASE_URL=postgresql://postgres:dev@localhost:5432/pipeline pytest -q   # also the PostgreSQL repository
```

The processing logic is independent of Kafka, so the tests cover duplicates, malformed messages, transient and persistent provider errors without a broker.

## Design notes

- **Why not exactly-once transactions?** Kafka transactions do not extend to PostgreSQL or to the LLM call. An idempotent sink is simpler and survives replays, including replays from the DLQ.
- **Why key by tenant?** Per-tenant order matters for reports and replies, and it isolates a noisy tenant to some partitions.
- **Why Redpanda locally?** Kafka-compatible, a single container and fast startup; the clients are standard Kafka clients (franz-go and librdkafka).

## Roadmap

- DLQ replay command with a fix-and-retry flow.
- Consumer lag and DLQ rate as Prometheus metrics with alerts.
- Schema Registry (Avro or Protobuf) for event contracts.
- Feed the enriched topic into the companion `review-insights-agent` repo.
