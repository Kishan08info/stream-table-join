# Stream-Table Join — Event-Time Enrichment with Watermarks & Late Data

**Synthetic data, stdlib-only.** A local stand-in for a Flink / Kafka Streams
temporal join: an out-of-order order stream enriched against a changing
customer dimension, with watermarks, allowed lateness, a late-data side
output, deduplication, and checkpoint/resume. No Kafka broker or Flink
cluster is claimed — the event-time logic is the real thing, the transport
is a seeded in-memory delivery log.

## Business question

Orders arrive out of order, and customers change plan mid-week. If you join
each order to the customer's *current* plan, revenue-by-plan is wrong. If
you accept every late event forever, downstream aggregates never settle.
How do you enrich in event time, decide how late is too late, and survive
a crash with at-least-once redelivery — without double-counting?

## Approach

- **Temporal (as-of) join**: the customer dimension is versioned
  (`effective_from` / `effective_to`, SCD-style). Each order is enriched
  with the plan effective **at its event time**, via binary search over the
  customer's versions — not the plan at arrival time, not today's plan.
- **Watermark**: `max_event_time_seen − 15 min` (bounded out-of-orderness).
  It only moves forward and is the processor's statement "event time has
  progressed to here."
- **Allowed lateness (60 min)**: events behind the watermark but within
  60 minutes are accepted and flagged `accepted_late`; events further
  behind go to a **late-data side output** with how far behind the
  watermark they were, instead of silently rewriting settled aggregates.
- **Dead-letter output**: negative amounts, unknown statuses, and orders
  for unknown customers, each with a reason.
- **Deduplication** by `order_id` for at-least-once deliveries.
- **Checkpoint / resume**: state (offset, seen ids, watermark, outputs) is
  checkpointed to disk; the run simulates a crash at 40% of the stream,
  restores purely from the checkpoint, and replays the last 200 deliveries
  (at-least-once redelivery). Every replayed valid event is absorbed by
  the restored dedupe set.
- Every delivery is routed to exactly one output, so
  `enriched + late + DLQ + duplicates == deliveries` must hold exactly.

Synthetic stream (seed 42): 300 customers (102 change plan during the
week, 402 dimension versions), 6,000 orders over 7 days with planted
ingest delays (85% ≤ 5 min, 10% 5–45 min, 4% 45 min–6 h, 1% 6–48 h),
plus 150 duplicate deliveries, 60 invalid events, and 40 orders for
nonexistent customers — 6,250 deliveries in arrival order.

## Results (real run, reproduced byte-identically from scratch)

| Outcome | Count |
|---|---|
| Deliveries processed | 6,250 |
| Enriched | 5,742 (440 of them accepted late, within allowed lateness) |
| Late side output (> 60 min behind watermark) | 258 |
| Dead-letter | 100 (30 negative amount, 30 unknown status, 40 unknown customer) |
| Duplicates removed | 150 |
| Reconciliation | 5,742 + 258 + 100 + 150 = 6,250 ✓ |

- **The naive join misattributes 677 of 3,835 paid orders (17.7%).**
  Same total revenue ($978,978.92), wrong plans: starter revenue is
  $320,954.04 under the temporal join vs $273,199.50 under a
  current-plan join (−$47,754.54), while growth is overstated by
  $40,335.75 and enterprise by $10,380.93. Upgrades make "current plan"
  reporting systematically flatter the higher tiers.
- **Late data is real money**: the 258 side-output events include
  $45,265.84 of paid revenue that a settled aggregate would miss — the
  side output exists so that number is a deliberate, visible trade-off
  (reprocess it in a correction job), not a silent loss.
- **Crash + replay double-counts nothing**: after restoring from the
  checkpoint and replaying 200 deliveries, 196 were absorbed as
  duplicates and 4 invalid events re-landed in the DLQ (invalid events
  are never added to the dedupe set — disclosed in the summary); final
  outputs count each unique delivery once.
- Enriched lag: p50 2.8 min, p95 28.4 min, max 172.3 min (the max is an
  event that arrived while the watermark was still behind it — lateness
  is judged against the watermark, not wall-clock delay).

## Run it

```bash
python3 stream_table_join.py     # writes data/ + results/summary.json etc.
python3 -m pytest tests/ -q      # 9 tests
```

Outputs: `results/enriched_orders.csv`, `results/late_side_output.csv`,
`results/dlq.csv`, `results/summary.json`; inputs in `data/`.

## Limitations (honest)

- Local stand-in: no Kafka/Flink, no partitioning, no parallel subtasks,
  no state backend (RocksDB) — checkpointing is a JSON snapshot of
  in-memory state, and the dimension fits in memory. In production the
  dimension side is a broadcast / versioned state table and the watermark
  is per-partition with idleness handling.
- The dimension is treated as complete history known up front; a real
  temporal join must also handle dimension updates arriving late relative
  to the stream (Flink's temporal join requires the versioned table's
  watermark to advance with the stream's).
- Delay distribution and plan-change rate are planted; the transferable
  results are the routing/reconciliation guarantees and the direction of
  the naive-join bias, not the exact percentages.
- Exactly-once here means "dedupe state survives in the checkpoint";
  a real sink also needs transactional/idempotent writes downstream.
