import pandas as pd
import pytest

from ecommerce_lakehouse.generator import (
    TABLES,
    generate_batch,
    validate_batch,
    validate_batch_detailed,
)


def test_initial_batch_has_all_five_tables_and_deterministic_counts() -> None:
    first = generate_batch("2026-11-01", seed=42)
    second = generate_batch("2026-11-01", seed=42)

    assert tuple(first.keys()) == TABLES
    assert len(first["customers"]) >= 150
    assert len(first["products"]) >= 25
    assert len(first["orders"]) >= 400

    for table in TABLES:
        pd.testing.assert_frame_equal(first[table], second[table])

    order_months = pd.to_datetime(first["orders"]["order_date"]).dt.to_period("M").nunique()
    assert order_months >= 6


def test_baseline_batch_uses_requested_batch_date() -> None:
    earlier = generate_batch("2026-10-31", seed=42)
    assert set(earlier["customers"]["ingest_date"]) == {"2026-10-31"}
    assert set(earlier["products"]["ingest_date"]) == {"2026-10-31"}


def test_initial_batch_includes_controlled_duplicate_order_event() -> None:
    batch = generate_batch("2026-11-01", seed=42)
    orders = batch["orders"]
    dup_counts = orders["order_id"].value_counts()
    assert (dup_counts > 1).any(), "Expected at least one duplicate order_id for deduplication test"


def test_refunded_orders_have_capture_and_refund_payments() -> None:
    batch = generate_batch("2026-11-01", seed=42)
    refunded_ids = set(batch["orders"].loc[batch["orders"]["status"] == "refunded", "order_id"])
    assert len(refunded_ids) > 0
    refund_payments = batch["payments"][batch["payments"]["order_id"].isin(refunded_ids)]
    for oid in refunded_ids:
        statuses = list(
            refund_payments[refund_payments["order_id"] == oid]
            .sort_values("paid_at")["payment_status"]
        )
        assert statuses == ["captured", "refunded"]


def test_incremental_batches_rotate_scd2_updates_and_include_late_events() -> None:
    day1 = generate_batch("2026-11-01", seed=42)
    day2 = generate_batch("2026-11-02", seed=42)
    day3 = generate_batch("2026-11-03", seed=42)

    day1_order_ids = set(day1["orders"]["order_id"])
    day2_order_ids = set(day2["orders"]["order_id"])
    assert len(day2_order_ids - day1_order_ids) >= 35

    # Late-arriving order in day 2 has order_date < 2026-11-01
    assert (day2["orders"]["order_date"] < "2026-11-01").any()

    # Late payment settlement in day 2 references a day-1 pending order
    pending_d1_ids = set(day1["orders"].loc[day1["orders"]["status"] == "pending", "order_id"])
    late_settlements = day2["payments"][day2["payments"]["order_id"].isin(pending_d1_ids)]
    assert len(late_settlements) == 1
    assert late_settlements.iloc[0]["payment_status"] == "captured"

    # Day 2 and Day 3 update distinct customer slices (10 each) + 2 unchanged re-emissions
    m2 = day1["customers"].merge(day2["customers"], on="customer_id", suffixes=("_d1", "_d2"))
    changed_d2 = set(m2.loc[m2["loyalty_tier_d1"] != m2["loyalty_tier_d2"], "customer_id"])
    unchanged_d2 = set(m2.loc[m2["loyalty_tier_d1"] == m2["loyalty_tier_d2"], "customer_id"])
    assert len(changed_d2) == 10
    assert len(unchanged_d2) == 2

    m3 = day1["customers"].merge(day3["customers"], on="customer_id", suffixes=("_d1", "_d3"))
    changed_d3 = set(m3.loc[m3["loyalty_tier_d1"] != m3["loyalty_tier_d3"], "customer_id"])
    assert len(changed_d3) == 10
    assert changed_d2.isdisjoint(changed_d3)


def test_validate_batch_returns_counts_and_rejects_negative_payment() -> None:
    batch = generate_batch("2026-11-01", seed=42)
    counts = validate_batch(batch)
    assert set(counts.keys()) == set(TABLES)
    assert all(c > 0 for c in counts.values())

    broken = {k: v.copy() for k, v in batch.items()}
    broken["payments"].loc[0, "amount_usd"] = -10.0
    with pytest.raises(ValueError, match="negative"):
        validate_batch(broken)


def test_validate_batch_detailed_reports_duplicates_schema_drift_and_rejects_bad_rows() -> None:
    batch = generate_batch("2026-11-01", seed=42)
    report = validate_batch_detailed(batch)
    assert report.duplicate_counts["orders"] == 3
    assert report.extra_columns == {}

    # Additive schema evolution is allowed with a warning
    evolved = {k: v.copy() for k, v in batch.items()}
    evolved["orders"]["promo_code"] = None
    evolved_report = validate_batch_detailed(evolved)
    assert evolved_report.extra_columns == {"orders": ["promo_code"]}
    assert any("Additive schema evolution" in w for w in evolved_report.warnings)

    # Null primary key rejected
    null_pk = {k: v.copy() for k, v in batch.items()}
    null_pk["orders"].loc[0, "order_id"] = None
    with pytest.raises(ValueError, match="null values"):
        validate_batch_detailed(null_pk)

    # Invalid ISO date rejected
    bad_date = {k: v.copy() for k, v in batch.items()}
    bad_date["orders"].loc[0, "order_date"] = "11/01/2026"
    with pytest.raises(ValueError, match="Invalid ISO date"):
        validate_batch_detailed(bad_date)

    # Unexpected enum rejected
    bad_enum = {k: v.copy() for k, v in batch.items()}
    bad_enum["orders"].loc[0, "status"] = "chargeback_unknown"
    with pytest.raises(ValueError, match="Unexpected values"):
        validate_batch_detailed(bad_enum)

    # Discount exceeding gross line amount rejected
    bad_discount = {k: v.copy() for k, v in batch.items()}
    bad_discount["order_items"].loc[0, "discount_usd"] = 99999.0
    with pytest.raises(ValueError, match="discount_usd exceeding"):
        validate_batch_detailed(bad_discount)
