import pandas as pd
import pytest

from ecommerce_lakehouse.generator import TABLES, generate_batch, validate_batch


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


def test_initial_batch_includes_controlled_duplicate_order_event() -> None:
    batch = generate_batch("2026-11-01", seed=42)
    orders = batch["orders"]
    dup_counts = orders["order_id"].value_counts()
    assert (dup_counts > 1).any(), "Expected at least one duplicate order_id for deduplication test"


def test_incremental_batch_produces_new_orders_and_customer_tier_updates() -> None:
    day1 = generate_batch("2026-11-01", seed=42)
    day2 = generate_batch("2026-11-02", seed=42)

    # New orders on day 2
    day1_order_ids = set(day1["orders"]["order_id"])
    day2_order_ids = set(day2["orders"]["order_id"])
    assert len(day2_order_ids - day1_order_ids) >= 20

    # Existing customer attribute updates (SCD Type 2)
    merged = day1["customers"].merge(
        day2["customers"], on="customer_id", suffixes=("_d1", "_d2")
    )
    changed_tiers = (merged["loyalty_tier_d1"] != merged["loyalty_tier_d2"]).sum()
    assert changed_tiers >= 5


def test_validate_batch_returns_counts_and_rejects_negative_payment() -> None:
    batch = generate_batch("2026-11-01", seed=42)
    counts = validate_batch(batch)
    assert set(counts.keys()) == set(TABLES)
    assert all(c > 0 for c in counts.values())

    broken = {k: v.copy() for k, v in batch.items()}
    broken["payments"].loc[0, "amount_usd"] = -10.0
    with pytest.raises(ValueError, match="negative"):
        validate_batch(broken)
