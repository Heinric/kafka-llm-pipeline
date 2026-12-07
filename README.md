# kafka-llm-pipeline

[![ci](https://github.com/Heinric/kafka-llm-pipeline/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Heinric/kafka-llm-pipeline/actions/workflows/ci.yml) [![security](https://github.com/Heinric/kafka-llm-pipeline/actions/workflows/security.yml/badge.svg?branch=main)](https://github.com/Heinric/kafka-llm-pipeline/actions/workflows/security.yml) [![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/Heinric/kafka-llm-pipeline/badge)](https://scorecard.dev/viewer/?uri=github.com/Heinric/kafka-llm-pipeline)

I built this to study Kafka with LLMs. A Go producer publishes reviews to Kafka, a Python consumer classifies them with an LLM in small batches and saves the result in PostgreSQL. Most of the code is about what goes wrong: duplicate messages, invalid payloads, provider timeouts, incomplete model answers and reprocessing.

## The problem

Calling the LLM inside the request, one item at a time, causes problems when traffic grows: the provider rate limit is hit during spikes, a timeout can lose data, a retry can create duplicates and one bad message can block the ones behind it. Moving the call to a stream solves part of this, but only if delivery and idempotency are handled from the start.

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
- **DLQ messages can be traced and replayed.** Each dead letter keeps the original bytes and key, plus headers with the reason, source topic, partition, offset and time of failure. Broker errors are logged, and a fatal one stops the consumer instead of being ignored.
- **Validation at both ends.** The producer refuses events without tenant or text; the consumer sends malformed JSON to the DLQ instead of crashing.
- **The model's answer is checked too.** Ids the model invents are ignored, and if it skips an event the call is retried and then dead-lettered, so no event is committed without a result.
- **No commit on failed delivery.** If Kafka does not acknowledge the enriched or DLQ records, the consumer stops before committing; after a restart the batch is redelivered and the idempotent sink absorbs the replay.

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

The processing logic is independent of Kafka, so the tests cover duplicates, malformed messages, incomplete model answers, transient and persistent provider errors without a broker. The consumer loop itself (`main.run`) is also tested against a fake broker: what reaches each topic, the DLQ headers, no commit when delivery fails, and broker errors.

## Quality and security pipeline

Every change goes `dev` → `homolog` → `main` through pull requests, and the same checks run on each step (details in [CONTRIBUTING.md](CONTRIBUTING.md)):

- **Code standards:** ruff lint and format, tests with at least 85% coverage. Go code also goes through `gofmt`, `go vet`, `go test -race` and govulncheck, and both images (producer and consumer) are scanned.
- **Secrets:** gitleaks on the whole git history, plus GitHub secret scanning with push protection.
- **SAST:** CodeQL (`security-extended`) and Semgrep with rules pinned to a commit; high severity findings fail the build, everything else goes to the Security tab.
- **Dependencies (SCA):** pip-audit, govulncheck, Dependabot alerts and updates, and dependency review on pull requests, which also blocks GPL/AGPL licenses.
- **Containers:** hadolint, an SBOM per image (Syft, SPDX) and Grype, which fails on high or critical vulnerabilities that have a fix. Images run as a non-root user.
- **Supply chain:** every GitHub Action pinned to a commit SHA, read-only workflow tokens by default, OpenSSF Scorecard every week.
- **Before the commit:** the same checks with pre-commit (`pip install pre-commit && pre-commit install`).

How to report a vulnerability: [SECURITY.md](SECURITY.md).

## Decisions

- I didn't use Kafka transactions (exactly-once) because they don't cover PostgreSQL or the LLM call. Writing with the event id as the primary key is simpler and also works when messages are reprocessed, including from the DLQ.
- The key is the tenant, so the events of each customer stay in order, and a customer with a lot of traffic only affects some partitions.
- Locally I used Redpanda because it is compatible with Kafka, runs in one container and starts fast. The clients are standard Kafka clients (franz-go and librdkafka).

## Roadmap

- DLQ replay command with a fix-and-retry flow.
- Consumer lag and DLQ rate as Prometheus metrics with alerts.
- Schema Registry (Avro or Protobuf) for event contracts.
- Feed the enriched topic into the companion `review-insights-agent` repo.
