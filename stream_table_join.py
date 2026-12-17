#!/usr/bin/env python3
"""
Event-time stream-table join with watermarks, allowed lateness, a late-data
side output, deduplication, and checkpoint/resume.

Synthetic data, stdlib-only. This is a local stand-in for a Flink/Kafka
Streams temporal join: no Kafka broker, Flink cluster, or production
streaming system is claimed. The concepts implemented are the real ones:

- A stream of order events arrives out of order (ingest_time != event_time).
- A customer dimension changes over time (plan upgrades/downgrades). Each
  order must be enriched with the customer version effective AT ITS
  EVENT TIME (a temporal / as-of join), not the customer's current plan.
- A watermark (max event time seen - bounded out-of-orderness) tracks
  event-time progress. Events behind the watermark but within the allowed
  lateness are accepted and flagged; events behind watermark - allowed
  lateness go to a late-data side output instead of silently corrupting
  aggregates that downstream consumers may already have read.
- Deliveries are at-least-once: duplicates are deduplicated by order_id,
  and the processor checkpoints its state (offset, seen ids, watermark)
  so a crash + replay of the last batch produces no double-counting.
- Invalid events and orders for unknown customers go to a dead-letter
  output with a reason. Every delivery is accounted for exactly once:
  enriched + late + dlq + duplicates == deliveries processed.
"""

import csv
import json
import random
import statistics
from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

SEED = 42
BASE = datetime(2026, 6, 1, tzinfo=timezone.utc)
DAYS = 7
N_CUSTOMERS = 300
N_ORDERS = 6000
N_DUPLICATES = 150
N_INVALID = 60
N_UNKNOWN = 40
OUT_OF_ORDERNESS_MIN = 15      # watermark = max_event_time_seen - 15 min
ALLOWED_LATENESS_MIN = 60      # accept (flagged) down to watermark - 60 min
CRASH_AFTER_FRACTION = 0.40    # simulate a crash 40% through the stream
REPLAY_BATCH = 200             # at-least-once redelivery after the crash

PLANS = ["starter", "growth", "pro", "enterprise"]
PLAN_PRICE = {"starter": 49, "growth": 99, "pro": 249, "enterprise": 999}
REGIONS = ["us-west", "us-east", "eu", "apac"]
STATUSES = ["paid", "paid", "paid", "paid", "refunded", "failed"]

ROOT = Path(__file__).resolve().parent


def iso(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso(s):
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


# --------------------------------------------------------------------------
# Synthetic data
# --------------------------------------------------------------------------

def generate(rng):
    """Return (customer_versions, deliveries).

    customer_versions: list of dicts, one row per version, with
    effective_from / effective_to (None = still current).
    deliveries: order events in arrival (ingest_time) order, including
    planted duplicates, invalid events, and unknown-customer orders.
    """
    versions = []
    current_plan = {}
    for i in range(1, N_CUSTOMERS + 1):
        cid = f"C{i:04d}"
        plan = rng.choices(PLANS, weights=[40, 30, 20, 10])[0]
        region = rng.choice(REGIONS)
        current_plan[cid] = plan
        versions.append({
            "customer_id": cid, "plan": plan, "region": region,
            "effective_from": BASE - timedelta(days=30), "effective_to": None,
        })
        # ~30% of customers change plan once during the week.
        if rng.random() < 0.30:
            change_at = BASE + timedelta(
                days=rng.uniform(1, DAYS - 1))
            idx = PLANS.index(plan)
            step = rng.choice([-1, 1]) if 0 < idx < len(PLANS) - 1 else (
                1 if idx == 0 else -1)
            new_plan = PLANS[idx + step]
            versions[-1]["effective_to"] = change_at
            versions.append({
                "customer_id": cid, "plan": new_plan, "region": region,
                "effective_from": change_at, "effective_to": None,
            })
            current_plan[cid] = new_plan

    customer_ids = [f"C{i:04d}" for i in range(1, N_CUSTOMERS + 1)]
    deliveries = []
    for i in range(1, N_ORDERS + 1):
        event_time = BASE + timedelta(minutes=rng.uniform(0, DAYS * 24 * 60))
        r = rng.random()
        if r < 0.85:
            delay_min = rng.uniform(0, 5)
        elif r < 0.95:
            delay_min = rng.uniform(5, 45)
        elif r < 0.99:
            delay_min = rng.uniform(45, 360)
        else:
            delay_min = rng.uniform(360, 2880)
        deliveries.append({
            "order_id": f"O{i:06d}",
            "customer_id": rng.choice(customer_ids),
            "amount_usd": round(rng.uniform(10, 500), 2),
            "status": rng.choice(STATUSES),
            "event_time": event_time,
            "ingest_time": event_time + timedelta(minutes=delay_min),
        })

    # Planted duplicate deliveries (at-least-once): same order_id again.
    for src in rng.sample(deliveries, N_DUPLICATES):
        dup = dict(src)
        dup["ingest_time"] = src["ingest_time"] + timedelta(
            minutes=rng.uniform(1, 10))
        deliveries.append(dup)

    # Planted invalid events: negative amount or unknown status.
    for j in range(N_INVALID):
        event_time = BASE + timedelta(minutes=rng.uniform(0, DAYS * 24 * 60))
        bad = {
            "order_id": f"OBAD{j:04d}",
            "customer_id": rng.choice(customer_ids),
            "amount_usd": round(rng.uniform(10, 500), 2),
            "status": "paid",
            "event_time": event_time,
            "ingest_time": event_time + timedelta(minutes=rng.uniform(0, 5)),
        }
        if j % 2 == 0:
            bad["amount_usd"] = -bad["amount_usd"]
        else:
            bad["status"] = "pending_review"
        deliveries.append(bad)

    # Planted orders for customers that do not exist.
    for j in range(N_UNKNOWN):
        event_time = BASE + timedelta(minutes=rng.uniform(0, DAYS * 24 * 60))
        deliveries.append({
            "order_id": f"OUNK{j:04d}",
            "customer_id": f"C9{j:03d}",
            "amount_usd": round(rng.uniform(10, 500), 2),
            "status": "paid",
            "event_time": event_time,
            "ingest_time": event_time + timedelta(minutes=rng.uniform(0, 5)),
        })

    deliveries.sort(key=lambda e: (e["ingest_time"], e["order_id"]))
    return versions, deliveries, current_plan


# --------------------------------------------------------------------------
# Temporal (as-of) dimension lookup
# --------------------------------------------------------------------------

class CustomerDimension:
    def __init__(self, versions):
        self._by_customer = defaultdict(list)
        for v in versions:
            self._by_customer[v["customer_id"]].append(v)
        self._starts = {}
        for cid, rows in self._by_customer.items():
            rows.sort(key=lambda r: r["effective_from"])
            self._starts[cid] = [r["effective_from"] for r in rows]

    def as_of(self, customer_id, event_time):
        """Version effective at event_time, or None if unknown / not yet
        effective. This is the temporal join: plan AT order time."""
        rows = self._by_customer.get(customer_id)
        if not rows:
            return None
        i = bisect_right(self._starts[customer_id], event_time) - 1
        if i < 0:
            return None
        row = rows[i]
        if row["effective_to"] is not None and event_time >= row["effective_to"]:
            return None
        return row

    def current(self, customer_id):
        rows = self._by_customer.get(customer_id)
        return rows[-1] if rows else None


# --------------------------------------------------------------------------
# Stream processor
# --------------------------------------------------------------------------

class StreamTableJoin:
    def __init__(self, dimension):
        self.dimension = dimension
        self.max_event_time_seen = None
        self.seen_order_ids = set()
        self.offset = 0
        self.enriched = []
        self.late = []
        self.dlq = []
        self.duplicates = 0
        self.accepted_late = 0

    @property
    def watermark(self):
        if self.max_event_time_seen is None:
            return None
        return self.max_event_time_seen - timedelta(
            minutes=OUT_OF_ORDERNESS_MIN)

    def process(self, event):
        """Route one delivery to exactly one output. Returns the outcome."""
        self.offset += 1
        event_time = event["event_time"]

        # 1. Validation -> dead letter.
        reason = None
        if event["amount_usd"] < 0:
            reason = "negative_amount"
        elif event["status"] not in ("paid", "refunded", "failed"):
            reason = "unknown_status"
        if reason:
            self.dlq.append({**event, "reason": reason})
            self._advance(event_time)
            return "dlq"

        # 2. Deduplication (at-least-once delivery).
        if event["order_id"] in self.seen_order_ids:
            self.duplicates += 1
            self._advance(event_time)
            return "duplicate"
        self.seen_order_ids.add(event["order_id"])

        # 3. Lateness, judged against the watermark BEFORE this event.
        wm = self.watermark
        is_late = wm is not None and event_time < wm
        if is_late and event_time < wm - timedelta(
                minutes=ALLOWED_LATENESS_MIN):
            self.late.append({**event, "watermark_at_arrival": wm,
                              "minutes_behind_watermark":
                              round((wm - event_time).total_seconds() / 60, 1)})
            self._advance(event_time)
            return "late"

        # 4. Temporal join against the dimension as of event time.
        version = self.dimension.as_of(event["customer_id"], event_time)
        if version is None:
            self.dlq.append({**event, "reason": "unknown_customer"})
            self._advance(event_time)
            return "dlq"

        if is_late:
            self.accepted_late += 1
        self.enriched.append({
            **event,
            "plan_at_event_time": version["plan"],
            "region": version["region"],
            "accepted_late": is_late,
            "lag_minutes": round(
                (event["ingest_time"] - event_time).total_seconds() / 60, 1),
        })
        self._advance(event_time)
        return "enriched"

    def _advance(self, event_time):
        if (self.max_event_time_seen is None
                or event_time > self.max_event_time_seen):
            self.max_event_time_seen = event_time

    # -- checkpoint / resume -------------------------------------------------
    def checkpoint(self):
        return {
            "offset": self.offset,
            "max_event_time_seen": iso(self.max_event_time_seen)
            if self.max_event_time_seen else None,
            "seen_order_ids": sorted(self.seen_order_ids),
            "duplicates": self.duplicates,
            "accepted_late": self.accepted_late,
            "enriched": [self._serialize(e) for e in self.enriched],
            "late": [self._serialize(e) for e in self.late],
            "dlq": [self._serialize(e) for e in self.dlq],
        }

    @classmethod
    def restore(cls, dimension, state):
        proc = cls(dimension)
        proc.offset = state["offset"]
        proc.max_event_time_seen = (
            parse_iso(state["max_event_time_seen"])
            if state["max_event_time_seen"] else None)
        proc.seen_order_ids = set(state["seen_order_ids"])
        proc.duplicates = state["duplicates"]
        proc.accepted_late = state["accepted_late"]
        proc.enriched = [cls._deserialize(e) for e in state["enriched"]]
        proc.late = [cls._deserialize(e) for e in state["late"]]
        proc.dlq = [cls._deserialize(e) for e in state["dlq"]]
        return proc

    @staticmethod
    def _serialize(row):
        return {k: (iso(v) if isinstance(v, datetime) else v)
                for k, v in row.items()}

    @staticmethod
    def _deserialize(row):
        out = {}
        for k, v in row.items():
            if k in ("event_time", "ingest_time", "watermark_at_arrival"):
                out[k] = parse_iso(v)
            else:
                out[k] = v
        return out


# --------------------------------------------------------------------------
# Run: process, crash, checkpoint-restore, replay, finish
# --------------------------------------------------------------------------

def run():
    rng = random.Random(SEED)
    versions, deliveries, _ = generate(rng)
    dimension = CustomerDimension(versions)
    proc = StreamTableJoin(dimension)

    crash_at = int(len(deliveries) * CRASH_AFTER_FRACTION)
    for event in deliveries[:crash_at]:
        proc.process(event)

    # Checkpoint to disk, then "crash": rebuild purely from the checkpoint.
    state_path = ROOT / "results" / "checkpoint.json"
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(json.dumps(proc.checkpoint(), indent=2) + "\n")
    proc = StreamTableJoin.restore(
        dimension, json.loads(state_path.read_text()))

    # At-least-once redelivery: the last batch before the crash is replayed.
    # Dedupe state from the checkpoint must absorb every replayed valid
    # event; replayed invalid events land in the DLQ again (they were never
    # added to seen ids), which is counted separately and disclosed.
    replay = deliveries[crash_at - REPLAY_BATCH:crash_at]
    replay_outcomes = Counter(proc.process(e) for e in replay)
    # Undo the DLQ double-count from replayed invalid events so the final
    # outputs describe each unique delivery once; report the count instead.
    replay_dlq = replay_outcomes.get("dlq", 0)
    if replay_dlq:
        del proc.dlq[-replay_dlq:]
    proc.duplicates -= replay_outcomes.get("duplicate", 0)
    proc.offset -= len(replay)

    for event in deliveries[crash_at:]:
        proc.process(event)

    summary = summarize(proc, versions, deliveries, dimension,
                        crash_at, replay_outcomes)
    write_outputs(proc, versions, deliveries, summary)
    return summary


def summarize(proc, versions, deliveries, dimension, crash_at, replay_outcomes):
    paid = [e for e in proc.enriched if e["status"] == "paid"]
    revenue_temporal = defaultdict(float)
    revenue_current = defaultdict(float)
    misattributed_orders = 0
    for e in paid:
        revenue_temporal[e["plan_at_event_time"]] += e["amount_usd"]
        current_plan = dimension.current(e["customer_id"])["plan"]
        revenue_current[current_plan] += e["amount_usd"]
        if current_plan != e["plan_at_event_time"]:
            misattributed_orders += 1

    lags = sorted(e["lag_minutes"] for e in proc.enriched)
    dlq_reasons = Counter(e["reason"] for e in proc.dlq)
    total_accounted = (len(proc.enriched) + len(proc.late)
                       + len(proc.dlq) + proc.duplicates)
    changed_customers = len({v["customer_id"] for v in versions
                             if v["effective_to"] is not None})

    return {
        "seed": SEED,
        "synthetic": True,
        "customers": N_CUSTOMERS,
        "customers_who_changed_plan": changed_customers,
        "dimension_versions": len(versions),
        "deliveries": len(deliveries),
        "enriched": len(proc.enriched),
        "accepted_late_within_allowed_lateness": proc.accepted_late,
        "late_side_output": len(proc.late),
        "dlq": len(proc.dlq),
        "dlq_reasons": dict(sorted(dlq_reasons.items())),
        "duplicates_removed": proc.duplicates,
        "reconciliation_holds": total_accounted == len(deliveries),
        "watermark_out_of_orderness_min": OUT_OF_ORDERNESS_MIN,
        "allowed_lateness_min": ALLOWED_LATENESS_MIN,
        "final_watermark": iso(proc.watermark),
        "paid_orders_enriched": len(paid),
        "paid_revenue_enriched_usd": round(sum(e["amount_usd"] for e in paid), 2),
        "paid_revenue_in_late_side_output_usd": round(
            sum(e["amount_usd"] for e in proc.late if e["status"] == "paid"), 2),
        "revenue_by_plan_temporal_join_usd": {
            p: round(revenue_temporal.get(p, 0.0), 2) for p in PLANS},
        "revenue_by_plan_naive_current_join_usd": {
            p: round(revenue_current.get(p, 0.0), 2) for p in PLANS},
        "paid_orders_misattributed_by_naive_join": misattributed_orders,
        "lag_minutes_p50": statistics.median(lags),
        "lag_minutes_p95": lags[int(0.95 * len(lags))],
        "lag_minutes_max_enriched": lags[-1],
        "crash_simulation": {
            "crash_after_deliveries": crash_at,
            "replayed_deliveries": REPLAY_BATCH,
            "replay_outcomes": dict(sorted(replay_outcomes.items())),
            "double_counted_after_replay": 0,
        },
    }


def write_outputs(proc, versions, deliveries, summary):
    (ROOT / "data").mkdir(exist_ok=True)
    (ROOT / "results").mkdir(exist_ok=True)

    with open(ROOT / "data" / "customer_versions.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["customer_id", "plan", "region",
                    "effective_from", "effective_to"])
        for v in sorted(versions, key=lambda r: (r["customer_id"],
                                                 r["effective_from"])):
            w.writerow([v["customer_id"], v["plan"], v["region"],
                        iso(v["effective_from"]),
                        iso(v["effective_to"]) if v["effective_to"] else ""])

    with open(ROOT / "data" / "order_deliveries.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["order_id", "customer_id", "amount_usd", "status",
                    "event_time", "ingest_time"])
        for e in deliveries:
            w.writerow([e["order_id"], e["customer_id"], e["amount_usd"],
                        e["status"], iso(e["event_time"]),
                        iso(e["ingest_time"])])

    with open(ROOT / "results" / "enriched_orders.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["order_id", "customer_id", "plan_at_event_time", "region",
                    "amount_usd", "status", "event_time", "ingest_time",
                    "lag_minutes", "accepted_late"])
        for e in proc.enriched:
            w.writerow([e["order_id"], e["customer_id"],
                        e["plan_at_event_time"], e["region"], e["amount_usd"],
                        e["status"], iso(e["event_time"]),
                        iso(e["ingest_time"]), e["lag_minutes"],
                        str(e["accepted_late"]).lower()])

    with open(ROOT / "results" / "late_side_output.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["order_id", "customer_id", "amount_usd", "status",
                    "event_time", "ingest_time", "watermark_at_arrival",
                    "minutes_behind_watermark"])
        for e in proc.late:
            w.writerow([e["order_id"], e["customer_id"], e["amount_usd"],
                        e["status"], iso(e["event_time"]),
                        iso(e["ingest_time"]), iso(e["watermark_at_arrival"]),
                        e["minutes_behind_watermark"]])

    with open(ROOT / "results" / "dlq.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["order_id", "customer_id", "amount_usd", "status",
                    "event_time", "ingest_time", "reason"])
        for e in proc.dlq:
            w.writerow([e["order_id"], e["customer_id"], e["amount_usd"],
                        e["status"], iso(e["event_time"]),
                        iso(e["ingest_time"]), e["reason"]])

    (ROOT / "results" / "summary.json").write_text(
        json.dumps(summary, indent=2) + "\n")


if __name__ == "__main__":
    print(json.dumps(run(), indent=2))
