"""Deterministic multi-batch synthetic e-commerce data generator."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
import logging
import random
from typing import Final

import pandas as pd

logger = logging.getLogger(__name__)

PRIMARY_KEYS: Final[dict[str, str]] = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "payments": "payment_id",
}

NON_NULL_COLUMNS: Final[dict[str, tuple[str, ...]]] = {
    "customers": ("customer_id", "email", "loyalty_tier", "signup_date", "updated_at", "ingest_date"),
    "products": ("product_id", "sku", "category", "unit_price_usd", "unit_cost_usd", "ingest_date"),
    "orders": ("order_id", "customer_id", "order_date", "status", "shipping_usd", "updated_at", "ingest_date"),
    "order_items": ("order_item_id", "order_id", "product_id", "quantity", "unit_price_usd", "discount_usd", "ingest_date"),
    "payments": ("payment_id", "order_id", "payment_method", "payment_status", "amount_usd", "paid_at", "ingest_date"),
}

VALID_ENUMS: Final[dict[tuple[str, str], set[str]]] = {
    ("customers", "loyalty_tier"): {"bronze", "silver", "gold"},
    ("orders", "status"): {"completed", "pending", "cancelled", "refunded"},
    ("payments", "payment_status"): {"captured", "authorized", "refunded", "voided"},
}


@dataclass(frozen=True)
class ValidationReport:
    row_counts: dict[str, int]
    duplicate_counts: dict[str, int]
    extra_columns: dict[str, list[str]]
    warnings: list[str]

TABLES: Final[tuple[str, ...]] = (
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
)

BASELINE_DATE: Final[str] = "2026-11-01"

REQUIRED_COLUMNS: Final[dict[str, set[str]]] = {
    "customers": {
        "customer_id",
        "email",
        "country",
        "city",
        "loyalty_tier",
        "signup_date",
        "updated_at",
        "ingest_date",
    },
    "products": {
        "product_id",
        "sku",
        "product_name",
        "category",
        "unit_price_usd",
        "unit_cost_usd",
        "updated_at",
        "ingest_date",
    },
    "orders": {
        "order_id",
        "customer_id",
        "order_date",
        "status",
        "shipping_usd",
        "updated_at",
        "ingest_date",
    },
    "order_items": {
        "order_item_id",
        "order_id",
        "product_id",
        "quantity",
        "unit_price_usd",
        "discount_usd",
        "ingest_date",
    },
    "payments": {
        "payment_id",
        "order_id",
        "payment_method",
        "payment_status",
        "amount_usd",
        "paid_at",
        "ingest_date",
    },
}

_LOCATIONS: Final[list[tuple[str, list[str]]]] = [
    ("Argentina", ["Buenos Aires", "Cordoba", "Parana", "Rosario"]),
    ("Brazil", ["Sao Paulo", "Curitiba", "Florianopolis"]),
    ("Mexico", ["Mexico City", "Monterrey", "Guadalajara"]),
    ("Colombia", ["Bogota", "Medellin"]),
    ("Chile", ["Santiago", "Valparaiso"]),
    ("United States", ["Austin", "Miami", "New York"]),
]

_CATEGORIES: Final[list[tuple[str, tuple[float, float]]]] = [
    ("Electronics", (49.0, 299.0)),
    ("Home & Office", (29.0, 189.0)),
    ("Apparel", (19.0, 95.0)),
    ("Sports", (25.0, 149.0)),
    ("Accessories", (12.0, 65.0)),
]

_PAYMENT_METHODS: Final[tuple[str, ...]] = (
    "credit_card",
    "debit_card",
    "bank_transfer",
    "wallet",
)


def _build_baseline_entities(seed: int, batch_date: str) -> tuple[list[dict], list[dict]]:
    rng = random.Random(seed)
    start = date(2026, 5, 1)

    customers: list[dict] = []
    for idx in range(1, 181):
        country, cities = rng.choice(_LOCATIONS)
        signup_dt = start + timedelta(days=rng.randint(0, 175))
        customers.append(
            {
                "customer_id": f"CUST-{idx:04d}",
                "email": f"customer{idx:04d}@example.com",
                "country": country,
                "city": rng.choice(cities),
                "loyalty_tier": rng.choices(["bronze", "silver", "gold"], weights=[55, 30, 15])[0],
                "signup_date": signup_dt.isoformat(),
                "updated_at": f"{batch_date}T00:00:00",
                "ingest_date": batch_date,
            }
        )

    products: list[dict] = []
    for idx in range(1, 31):
        category, (low, high) = _CATEGORIES[(idx - 1) % len(_CATEGORIES)]
        price = round(rng.uniform(low, high), 2)
        cost = round(price * rng.uniform(0.45, 0.72), 2)
        products.append(
            {
                "product_id": f"PROD-{idx:03d}",
                "sku": f"SKU-{category[:3].upper()}-{idx:03d}",
                "product_name": f"{category} Item {idx:02d}",
                "category": category,
                "unit_price_usd": price,
                "unit_cost_usd": cost,
                "updated_at": f"{batch_date}T00:00:00",
                "ingest_date": batch_date,
            }
        )

    return customers, products


def _make_order_bundle(
    rng: random.Random,
    order_num: int,
    customer_id: str,
    order_dt: date,
    status: str,
    products: list[dict],
    ingest_date: str,
    updated_at: str,
) -> tuple[dict, list[dict], list[dict]]:
    order_id = f"ORD-{order_num:06d}"
    shipping = round(rng.choice([0.0, 5.99, 9.99, 14.99]), 2)
    order_row = {
        "order_id": order_id,
        "customer_id": customer_id,
        "order_date": order_dt.isoformat(),
        "status": status,
        "shipping_usd": shipping,
        "updated_at": updated_at,
        "ingest_date": ingest_date,
    }

    chosen_products = rng.sample(products, k=rng.randint(1, 3))
    items: list[dict] = []
    net_items_total = 0.0
    for item_pos, prod in enumerate(chosen_products, start=1):
        qty = rng.randint(1, 3)
        unit_price = prod["unit_price_usd"]
        gross_line = round(qty * unit_price, 2)
        discount = round(gross_line * rng.choice([0.0, 0.0, 0.05, 0.10]), 2)
        net_items_total = round(net_items_total + (gross_line - discount), 2)
        items.append(
            {
                "order_item_id": f"OI-{order_num:06d}-{item_pos}",
                "order_id": order_id,
                "product_id": prod["product_id"],
                "quantity": qty,
                "unit_price_usd": unit_price,
                "discount_usd": discount,
                "ingest_date": ingest_date,
            }
        )

    order_total = round(net_items_total + shipping, 2)
    payments: list[dict] = []
    if status == "completed":
        payments.append(
            {
                "payment_id": f"PAY-{order_num:06d}-1",
                "order_id": order_id,
                "payment_method": rng.choice(_PAYMENT_METHODS),
                "payment_status": "captured",
                "amount_usd": order_total,
                "paid_at": f"{order_dt.isoformat()}T14:30:00",
                "ingest_date": ingest_date,
            }
        )
    elif status == "pending":
        partial = round(order_total * 0.5, 2)
        payments.append(
            {
                "payment_id": f"PAY-{order_num:06d}-1",
                "order_id": order_id,
                "payment_method": rng.choice(_PAYMENT_METHODS),
                "payment_status": "authorized",
                "amount_usd": partial,
                "paid_at": f"{order_dt.isoformat()}T10:15:00",
                "ingest_date": ingest_date,
            }
        )
    elif status == "refunded":
        method = rng.choice(_PAYMENT_METHODS)
        payments.append(
            {
                "payment_id": f"PAY-{order_num:06d}-1",
                "order_id": order_id,
                "payment_method": method,
                "payment_status": "captured",
                "amount_usd": order_total,
                "paid_at": f"{order_dt.isoformat()}T14:30:00",
                "ingest_date": ingest_date,
            }
        )
        payments.append(
            {
                "payment_id": f"PAY-{order_num:06d}-2",
                "order_id": order_id,
                "payment_method": method,
                "payment_status": "refunded",
                "amount_usd": order_total,
                "paid_at": f"{order_dt.isoformat()}T16:00:00",
                "ingest_date": ingest_date,
            }
        )
    else:
        payments.append(
            {
                "payment_id": f"PAY-{order_num:06d}-1",
                "order_id": order_id,
                "payment_method": rng.choice(_PAYMENT_METHODS),
                "payment_status": "voided",
                "amount_usd": 0.0,
                "paid_at": f"{order_dt.isoformat()}T11:00:00",
                "ingest_date": ingest_date,
            }
        )

    return order_row, items, payments


def _generate_baseline_orders(
    seed: int,
    batch_date: str,
    customers_base: list[dict],
    products_base: list[dict],
) -> tuple[list[dict], list[dict], list[dict]]:
    baseline = date.fromisoformat(BASELINE_DATE)
    rng = random.Random(seed + 100)
    orders: list[dict] = []
    items: list[dict] = []
    payments: list[dict] = []

    for order_num in range(1, 451):
        cust = rng.choice(customers_base)
        signup_dt = date.fromisoformat(cust["signup_date"])
        max_span = max((baseline - signup_dt).days, 1)
        order_dt = signup_dt + timedelta(days=rng.randint(0, max_span))
        status = rng.choices(
            ["completed", "pending", "cancelled", "refunded"],
            weights=[78, 9, 8, 5],
        )[0]
        order_row, order_items, order_payments = _make_order_bundle(
            rng=rng,
            order_num=order_num,
            customer_id=cust["customer_id"],
            order_dt=order_dt,
            status=status,
            products=products_base,
            ingest_date=batch_date,
            updated_at=f"{order_dt.isoformat()}T18:00:00",
        )
        orders.append(order_row)
        items.extend(order_items)
        payments.extend(order_payments)

    return orders, items, payments


def generate_batch(batch_date: str, seed: int = 42) -> dict[str, pd.DataFrame]:
    """Generate a deterministic 5-table e-commerce batch for a given YYYY-MM-DD date."""
    parsed_batch = date.fromisoformat(batch_date)
    baseline = date.fromisoformat(BASELINE_DATE)
    customers_base, products_base = _build_baseline_entities(seed, batch_date=batch_date)

    if parsed_batch <= baseline:
        orders, items, payments = _generate_baseline_orders(
            seed=seed,
            batch_date=batch_date,
            customers_base=customers_base,
            products_base=products_base,
        )

        # Inject 3 controlled stale duplicates to test version-aware deduplication in staging
        for dup_idx in range(3):
            stale_copy = dict(orders[dup_idx])
            stale_copy["status"] = "pending"
            stale_copy["updated_at"] = f"{stale_copy['order_date']}T08:00:00"
            orders.append(stale_copy)

        return {
            "customers": pd.DataFrame(customers_base),
            "products": pd.DataFrame(products_base),
            "orders": pd.DataFrame(orders),
            "order_items": pd.DataFrame(items),
            "payments": pd.DataFrame(payments),
        }

    # Incremental batch (> BASELINE_DATE)
    day_offset = (parsed_batch - baseline).days
    rng = random.Random(seed + 1000 + day_offset)

    # 1) Rotating 10-customer slice changes loyalty_tier per day for SCD Type 2
    #    + 2 unchanged re-emitted customers with newer updated_at (verifies check-strategy SCD2)
    #    + 8 brand-new customers
    tier_upgrade = {"bronze": "silver", "silver": "gold", "gold": "silver"}
    updated_customers: list[dict] = []
    slice_start = ((day_offset - 1) * 10) % 100
    for cust in customers_base[slice_start : slice_start + 10]:
        changed = dict(cust)
        changed["loyalty_tier"] = tier_upgrade[cust["loyalty_tier"]]
        changed["updated_at"] = f"{batch_date}T12:00:00"
        changed["ingest_date"] = batch_date
        updated_customers.append(changed)

    # Unchanged re-emissions (newer updated_at, identical tracked attributes)
    for cust in customers_base[150:152]:
        unchanged = dict(cust)
        unchanged["updated_at"] = f"{batch_date}T12:00:00"
        unchanged["ingest_date"] = batch_date
        updated_customers.append(unchanged)

    base_cust_id = 180 + (day_offset - 1) * 8
    new_customers: list[dict] = []
    for idx in range(1, 9):
        cid = base_cust_id + idx
        country, cities = rng.choice(_LOCATIONS)
        new_customers.append(
            {
                "customer_id": f"CUST-{cid:04d}",
                "email": f"customer{cid:04d}@example.com",
                "country": country,
                "city": rng.choice(cities),
                "loyalty_tier": "bronze",
                "signup_date": batch_date,
                "updated_at": f"{batch_date}T09:00:00",
                "ingest_date": batch_date,
            }
        )
    updated_customers.extend(new_customers)

    # 2) Product price adjustments (2 existing) + 2 new products
    updated_products: list[dict] = []
    prod_slice = ((day_offset - 1) * 2) % 20
    for prod in products_base[prod_slice : prod_slice + 2]:
        changed_prod = dict(prod)
        changed_prod["unit_price_usd"] = round(prod["unit_price_usd"] * 1.05, 2)
        changed_prod["updated_at"] = f"{batch_date}T08:00:00"
        changed_prod["ingest_date"] = batch_date
        updated_products.append(changed_prod)

    base_prod_id = 30 + (day_offset - 1) * 2
    new_products: list[dict] = []
    for idx in range(1, 3):
        pid = base_prod_id + idx
        category, (low, high) = _CATEGORIES[(pid - 1) % len(_CATEGORIES)]
        price = round(rng.uniform(low, high), 2)
        new_products.append(
            {
                "product_id": f"PROD-{pid:03d}",
                "sku": f"SKU-{category[:3].upper()}-{pid:03d}",
                "product_name": f"{category} Item {pid:02d}",
                "category": category,
                "unit_price_usd": price,
                "unit_cost_usd": round(price * 0.58, 2),
                "updated_at": f"{batch_date}T08:00:00",
                "ingest_date": batch_date,
            }
        )
    updated_products.extend(new_products)

    all_customers_pool = customers_base + new_customers
    all_products_pool = products_base + new_products

    # 3) 35 new incremental orders
    orders_inc: list[dict] = []
    items_inc: list[dict] = []
    payments_inc: list[dict] = []
    start_order_num = 450 + (day_offset - 1) * 40 + 1

    for order_num in range(start_order_num, start_order_num + 35):
        cust = rng.choice(all_customers_pool)
        status = rng.choices(
            ["completed", "pending", "cancelled", "refunded"],
            weights=[82, 8, 6, 4],
        )[0]
        order_row, order_items, order_payments = _make_order_bundle(
            rng=rng,
            order_num=order_num,
            customer_id=cust["customer_id"],
            order_dt=parsed_batch,
            status=status,
            products=all_products_pool,
            ingest_date=batch_date,
            updated_at=f"{batch_date}T19:00:00",
        )
        orders_inc.append(order_row)
        items_inc.extend(order_items)
        payments_inc.extend(order_payments)

    # 4) On day 2 (day_offset == 1), inject controlled late-arriving scenarios:
    #    (a) 1 late-arriving completed order with older order_date/updated_at (2026-10-25)
    #    (b) 1 late payment settlement for the first baseline pending order (no order updated_at bump)
    if day_offset == 1:
        late_order_num = start_order_num + 35
        late_dt = date(2026, 10, 25)
        late_order, late_items, late_payments = _make_order_bundle(
            rng=rng,
            order_num=late_order_num,
            customer_id=customers_base[0]["customer_id"],
            order_dt=late_dt,
            status="completed",
            products=products_base,
            ingest_date=batch_date,
            updated_at=f"{late_dt.isoformat()}T18:00:00",
        )
        orders_inc.append(late_order)
        items_inc.extend(late_items)
        payments_inc.extend(late_payments)

        base_customers, base_products = _build_baseline_entities(seed, batch_date=BASELINE_DATE)
        base_orders, base_items, _ = _generate_baseline_orders(
            seed=seed,
            batch_date=BASELINE_DATE,
            customers_base=base_customers,
            products_base=base_products,
        )
        first_pending = next(o for o in base_orders if o["status"] == "pending")
        pending_items = [it for it in base_items if it["order_id"] == first_pending["order_id"]]
        pending_net = round(
            sum((it["quantity"] * it["unit_price_usd"]) - it["discount_usd"] for it in pending_items),
            2,
        )
        pending_total = round(pending_net + first_pending["shipping_usd"], 2)
        payments_inc.append(
            {
                "payment_id": f"PAY-{first_pending['order_id'].split('-')[1]}-2",
                "order_id": first_pending["order_id"],
                "payment_method": "credit_card",
                "payment_status": "captured",
                "amount_usd": pending_total,
                "paid_at": f"{batch_date}T15:00:00",
                "ingest_date": batch_date,
            }
        )

    return {
        "customers": pd.DataFrame(updated_customers),
        "products": pd.DataFrame(updated_products),
        "orders": pd.DataFrame(orders_inc),
        "order_items": pd.DataFrame(items_inc),
        "payments": pd.DataFrame(payments_inc),
    }


def validate_batch_detailed(tables: dict[str, pd.DataFrame]) -> ValidationReport:
    """Validate schemas, non-null keys, ISO dates, enums, numeric bounds, duplicates, and schema drift."""
    counts: dict[str, int] = {}
    duplicate_counts: dict[str, int] = {}
    extra_columns: dict[str, list[str]] = {}
    warnings: list[str] = []

    for table_name in TABLES:
        if table_name not in tables:
            raise ValueError(f"Missing required table: {table_name}")
        df = tables[table_name]
        if df.empty:
            raise ValueError(f"Table {table_name} is empty")
        present_cols = set(df.columns)
        missing_cols = REQUIRED_COLUMNS[table_name] - present_cols
        if missing_cols:
            raise ValueError(f"Table {table_name} missing columns: {sorted(missing_cols)}")

        extra = sorted(present_cols - REQUIRED_COLUMNS[table_name])
        if extra:
            extra_columns[table_name] = extra
            msg = f"Additive schema evolution detected in {table_name}: extra columns {extra}"
            warnings.append(msg)
            logger.warning(msg)

        for col in NON_NULL_COLUMNS[table_name]:
            if df[col].isna().any():
                raise ValueError(f"Found null values in required column {table_name}.{col}")

        pk_col = PRIMARY_KEYS[table_name]
        dup_count = int(df.duplicated(subset=[pk_col]).sum())
        duplicate_counts[table_name] = dup_count
        if dup_count > 0:
            msg = f"Detected {dup_count} duplicate {pk_col} rows in raw {table_name} batch"
            warnings.append(msg)
            logger.info(msg)

        counts[table_name] = len(df)

    # Validate ISO date & timestamp parseability
    for table_name, col in (
        ("customers", "signup_date"),
        ("customers", "ingest_date"),
        ("orders", "order_date"),
        ("orders", "ingest_date"),
    ):
        try:
            for val in tables[table_name][col]:
                date.fromisoformat(str(val))
        except ValueError as exc:
            raise ValueError(f"Invalid ISO date in {table_name}.{col}: {exc}") from exc

    for table_name, col in (
        ("customers", "updated_at"),
        ("products", "updated_at"),
        ("orders", "updated_at"),
        ("payments", "paid_at"),
    ):
        try:
            for val in tables[table_name][col]:
                datetime.fromisoformat(str(val))
        except ValueError as exc:
            raise ValueError(f"Invalid ISO timestamp in {table_name}.{col}: {exc}") from exc

    # Validate controlled categorical domains
    for (table_name, col), allowed in VALID_ENUMS.items():
        actual = {str(v).strip().lower() for v in tables[table_name][col]}
        unexpected = sorted(actual - allowed)
        if unexpected:
            raise ValueError(
                f"Unexpected values in {table_name}.{col}: {unexpected} (allowed: {sorted(allowed)})"
            )

    # Validate monetary & quantity bounds
    if (tables["payments"]["amount_usd"] < 0).any():
        raise ValueError("Found negative payment amounts in payments table")
    if (tables["orders"]["shipping_usd"] < 0).any():
        raise ValueError("Found negative shipping_usd in orders table")
    if (tables["order_items"]["quantity"] <= 0).any():
        raise ValueError("Found non-positive quantity in order_items table")
    if (tables["order_items"]["discount_usd"] < 0).any():
        raise ValueError("Found negative discount_usd in order_items table")
    gross_lines = tables["order_items"]["quantity"] * tables["order_items"]["unit_price_usd"]
    if (tables["order_items"]["discount_usd"] > gross_lines + 0.01).any():
        raise ValueError("Found discount_usd exceeding gross line amount in order_items table")
    if (tables["products"]["unit_price_usd"] <= 0).any():
        raise ValueError("Found non-positive unit_price_usd in products table")
    if (tables["products"]["unit_cost_usd"] < 0).any():
        raise ValueError("Found negative unit_cost_usd in products table")

    return ValidationReport(
        row_counts=counts,
        duplicate_counts=duplicate_counts,
        extra_columns=extra_columns,
        warnings=warnings,
    )


def validate_batch(tables: dict[str, pd.DataFrame]) -> dict[str, int]:
    """Validate required schemas, bounds, and keys, returning per-table row counts."""
    return validate_batch_detailed(tables).row_counts
