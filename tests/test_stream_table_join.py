import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from stream_table_join import (  # noqa: E402
    CustomerDimension, StreamTableJoin, generate, run,
)
import random  # noqa: E402

BASE = datetime(2026, 6, 1, tzinfo=timezone.utc)


def dimension():
    return CustomerDimension([
        {"customer_id": "C0001", "plan": "starter", "region": "us-west",
         "effective_from": BASE - timedelta(days=30),
         "effective_to": BASE + timedelta(days=2)},
        {"customer_id": "C0001", "plan": "pro", "region": "us-west",
         "effective_from": BASE + timedelta(days=2), "effective_to": None},
    ])


def event(order_id="O1", customer_id="C0001", amount=100.0, status="paid",
          event_time=BASE, ingest_time=None):
    return {
        "order_id": order_id, "customer_id": customer_id,
        "amount_usd": amount, "status": status,
        "event_time": event_time,
        "ingest_time": ingest_time or event_time + timedelta(minutes=1),
    }


def test_temporal_join_uses_plan_at_event_time_not_current():
    proc = StreamTableJoin(dimension())
    # Order placed before the upgrade, delivered after it.
    proc.process(event(event_time=BASE + timedelta(days=1),
                       ingest_time=BASE + timedelta(days=3)))
    assert proc.enriched[0]["plan_at_event_time"] == "starter"
    proc2 = StreamTableJoin(dimension())
    proc2.process(event(event_time=BASE + timedelta(days=3)))
    assert proc2.enriched[0]["plan_at_event_time"] == "pro"


def test_unknown_customer_goes_to_dlq():
    proc = StreamTableJoin(dimension())
    assert proc.process(event(customer_id="C9999")) == "dlq"
    assert proc.dlq[0]["reason"] == "unknown_customer"


def test_invalid_events_go_to_dlq_with_reasons():
    proc = StreamTableJoin(dimension())
    assert proc.process(event(order_id="O1", amount=-5.0)) == "dlq"
    assert proc.process(event(order_id="O2", status="pending")) == "dlq"
    assert [d["reason"] for d in proc.dlq] == [
        "negative_amount", "unknown_status"]


def test_duplicate_delivery_is_deduplicated():
    proc = StreamTableJoin(dimension())
    assert proc.process(event()) == "enriched"
    assert proc.process(event()) == "duplicate"
    assert len(proc.enriched) == 1 and proc.duplicates == 1


def test_watermark_and_allowed_lateness():
    proc = StreamTableJoin(dimension())
    # Advance event time to BASE+10h -> watermark = BASE+9h45m.
    proc.process(event(order_id="O1", event_time=BASE + timedelta(hours=10)))
    # 30 min behind the watermark: within 60 min allowed lateness.
    assert proc.process(event(
        order_id="O2",
        event_time=BASE + timedelta(hours=9, minutes=15))) == "enriched"
    assert proc.enriched[-1]["accepted_late"] is True
    assert proc.accepted_late == 1
    # 2 hours behind the watermark: beyond allowed lateness -> side output.
    assert proc.process(event(
        order_id="O3", event_time=BASE + timedelta(hours=7, minutes=45))
    ) == "late"
    assert proc.late[0]["minutes_behind_watermark"] == 120.0


def test_watermark_never_moves_backwards():
    proc = StreamTableJoin(dimension())
    proc.process(event(order_id="O1", event_time=BASE + timedelta(hours=10)))
    wm = proc.watermark
    proc.process(event(order_id="O2", event_time=BASE))
    assert proc.watermark == wm


def test_checkpoint_restore_replay_does_not_double_count():
    dim = dimension()
    proc = StreamTableJoin(dim)
    batch = [event(order_id=f"O{i}",
                   event_time=BASE + timedelta(minutes=i))
             for i in range(10)]
    for e in batch:
        proc.process(e)
    restored = StreamTableJoin.restore(
        dim, json.loads(json.dumps(proc.checkpoint())))
    outcomes = [restored.process(e) for e in batch]  # at-least-once replay
    assert outcomes == ["duplicate"] * 10
    assert len(restored.enriched) == 10


def test_full_run_reconciles_and_is_deterministic():
    summary = run()
    assert summary["reconciliation_holds"] is True
    assert (summary["enriched"] + summary["late_side_output"]
            + summary["dlq"] + summary["duplicates_removed"]
            == summary["deliveries"])
    assert summary["duplicates_removed"] == 150
    assert summary["dlq_reasons"] == {
        "negative_amount": 30, "unknown_customer": 40,
        "unknown_status": 30}
    assert summary["crash_simulation"]["double_counted_after_replay"] == 0
    # Revenue by plan is the same total under both joins; only the
    # attribution across plans differs.
    temporal = summary["revenue_by_plan_temporal_join_usd"]
    naive = summary["revenue_by_plan_naive_current_join_usd"]
    assert abs(sum(temporal.values()) - sum(naive.values())) < 0.01
    assert temporal != naive
    assert summary["paid_orders_misattributed_by_naive_join"] > 0


def test_generation_is_seeded():
    _, deliveries_a, _ = generate(random.Random(42))
    _, deliveries_b, _ = generate(random.Random(42))
    assert [d["order_id"] for d in deliveries_a] == [
        d["order_id"] for d in deliveries_b]
    assert len(deliveries_a) == 6000 + 150 + 60 + 40
