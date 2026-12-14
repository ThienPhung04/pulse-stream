> **Note:** Check `V2_ENGINEERING.md` for the latest V2 implementation, current limitations, and updated commands. Unless noted otherwise, the benchmark numbers below are from V1.

# PulseStream

A payment-event stream processor I built with event-time windows, business-key deduplication, and transactional offset checkpoints. It can run locally via JSONL replay with zero external services, or connect to a single Kafka broker using the optional adapter.

## Architecture

```mermaid
flowchart LR
  A[Payment generator] --> B[JSONL replay]
  A --> C[Kafka producer]
  C --> D[Kafka broker]
  D --> E[Consumer]
  B --> F[Event processor]
  E --> F
  F --> G[(SQLite state and offsets)]
  G --> H[Merchant window metrics]
  G --> I[Rejected events]
```

## Quick start

Requires Python 3.10+ (no external dependencies for local runs). Run from the repo root:

```sh
python -m pulse_stream generate --rows 50000
python -m pulse_stream run
python -m pulse_stream run
python -m pulse_stream report
python -m pip install -e ".[dev]"
python -m pytest -q
```

Check `work/report.json` to see the 1-minute merchant windows, accepted counts, successful payment totals (in VND), watermarks, and offsets. Running `run` a second time should produce the exact same report. If you generate a new stream, point it to a new path and use a fresh `--db` — never mix file replay and Kafka offsets in the same state database.

## Kafka integration (optional)

Requires Docker Desktop and a Python version supported by the Kafka client (3.12 recommended). Start the broker and wait until it's ready in the logs:

```sh
docker compose up -d
python -m pip install -e ".[kafka]"
python -m pulse_stream publish
python -m pulse_stream consume --db work/kafka.db --output work/kafka-report.json --idle-seconds 20
docker compose down
```

Notes on the Kafka mode:
- Default topic is `payments`. Stick to one consumer and one durable SQLite DB per topic/consumer group. If you delete or change a topic, group, or state DB, you'll need a coordinated reset.
- Auto-commit is turned off; broker offsets are committed right after the SQLite transaction. If it crashes in between, the event gets replayed, and the state checkpoint catches the duplicate (not true distributed exactly-once, just safe idempotent replay).
- Kafka may deliver cross-partition events in a different order than local JSONL replay, so global-watermark results can differ slightly.

## Event contract

- **Fields:** `event_id` and `merchant_id` (non-empty strings), `event_time` (UTC Unix seconds), `amount_vnd` (positive integer), and `status` (`SUCCESS` or `FAILED`).
- **Aggregation:** `SUCCESS` adds to both count and amount; `FAILED` only increments the total event count.
- **Deduplication & quarantine:** Exact repeats of an accepted event are ignored as duplicates. Reusing an accepted `event_id` with a different payload gets quarantined as a conflict. Invalid and late events are also quarantined, with their checkpoint still recorded.
- **Windows & watermarks:** Windows are half-open. The watermark is `min(max accepted timestamp per partition) - 120s` (it won't advance until every configured partition has contributed). Any window ending at or before the watermark rejects new events.

## Test run & numbers

On a local run with 50,000 synthetic events (`seed=42`, 3 simulated partitions):
- **Breakdown:** 48,924 accepted, 510 duplicates, 331 invalid amounts, 235 late events; 1,700 merchant windows.
- **Timing:** Initial run took `13.595 s`, replay took `0.321 s` (just local verification, not a prod benchmark).
- **Tests:** 14/14 passing. (Kafka and Docker integration weren't run in that environment.)

## Design limits

- This is a single-worker reference setup: SQLite isn't a distributed state store, offsets assume monotonic delivery per partition, and the min-partition watermark will stall if a partition goes idle.
- Accepted IDs and windows are kept forever for reproducibility.
- For production, I'd add a state retention policy, idle-partition handling, broker monitoring, consumer-group rebalancing with shared/partitioned state, and a proper durable quarantine sink.

All generated data is synthetic. Check `docs/engineering.md` for recovery scenarios and extra notes.
