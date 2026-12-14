# Engineering notes

| Failure | Expected outcome | Verification |
|---|---|---|
| Repeated offset | Skip without changing metrics | `test_replay` |
| Same event ID at a new offset | Count as duplicate | `test_duplicate_across_partitions` |
| Modified payload with same ID | Quarantine conflict | `test_conflict` |
| State write fails | Roll back window, counter and offset | `test_transaction_rolls_back` |
| Window already closed | Quarantine late event | `test_late` |

## Operational runbook

1. Inspect the counters and partition offsets in the JSON report.
2. Inspect `rejects` in the SQLite state database. Do not change its offset table manually.
3. For a process crash, restart with the same state database, topic and group.
4. For an intentional full replay, create a new state database and use a fresh Kafka consumer group or the original JSONL file.
5. Compare merchant aggregates and reject reasons before promoting a replay result.

## Interview topics

Explain partition ordering versus global ordering, the difference between offset replay and business-key duplication, why a broker commit occurs after the local transaction, and why per-partition watermarks are preferable at scale. Explain how retention and compaction would affect deduplication guarantees.
