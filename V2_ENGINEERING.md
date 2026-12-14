# V2 Engineering Notes

V2 rejects events more than 300 seconds ahead of trusted ingestion clock, before they can move watermark. Per-partition max accepted event times are tracked. With a configured partition count, watermark is minimum of partition maxima minus 120s, and waits for all partitions to contribute. Idle partitions can stall indefinitely; there is no idle partition policy. Use `--partitions` to match topic layout (demo: 3). Without an explicit count API callers use observed partitions only; watermark may regress as a new partition appears. CLI defaults to fixed 3. State is bound to source identity; use a new DB for a recreated topic, changed cluster, different source file or different window policy. One consumer per state database; do not reuse broker group offsets with a deleted DB. No distributed consumer rebalance support. Accepted event IDs retained intentionally for financial replay protection; TTL needs a separately agreed retention contract.

```powershell
python -m pulse_stream generate --rows 50000
python -m pulse_stream run
python -m pulse_stream run
python -m pulse_stream report
```

Kafka: `docker compose up -d`, install `.[kafka]`, publish, consume using a new `--db work/kafka-v2.db` and new group. SQLite batch commits before Kafka offset commits; a crash between commits causes replay. Consumer reports lag for assigned partitions at end. Not a distributed exactly-once guarantee. 17 local tests include timestamp poisoning, slow partition, rollback/reopen and source identity. Kafka real broker not run here. V1 state has no source binding, so replay into a new V2 database.
