"""Deterministic multi-batch synthetic e-commerce data generator."""

from __future__ import annotations

from datetime import date, datetime, timedelta
import random
from typing import Final

import pandas as pd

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


def _build_baseline_entities(seed: int) -> tuple[list[dict], list[dict]]:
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
                "updated_at": f"{BASELINE_DATE}T00:00:00",
                "ingest_date": BASELINE_DATE,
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
                "updated_at": f"{BASELINE_DATE}T00:00:00",
                "ingest_date": BASELINE_DATE,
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
        payments.append(
            {
                "payment_id": f"PAY-{order_num:06d}-1",
                "order_id": order_id,
                "payment_method": rng.choice(_PAYMENT_METHODS),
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


def generate_batch(batch_date: str, seed: int = 42) -> dict[str, pd.DataFrame]:
    """Generate a deterministic 5-table e-commerce batch for a given YYYY-MM-DD date."""
    parsed_batch = date.fromisoformat(batch_date)
    baseline = date.fromisoformat(BASELINE_DATE)
    customers_base, products_base = _build_baseline_entities(seed)

    if parsed_batch <= baseline:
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

    # 1) Customer updates (10 existing customers change loyalty_tier/city for SCD Type 2) + 8 new customers
    tier_upgrade = {"bronze": "silver", "silver": "gold", "gold": "silver"}
    updated_customers: list[dict] = []
    for cust in customers_base[:10]:
        changed = dict(cust)
        changed["loyalty_tier"] = tier_upgrade[cust["loyalty_tier"]]
        changed["updated_at"] = f"{batch_date}T12:00:00"
        changed["ingest_date"] = batch_date
        updated_customers.append(changed)

    base_cust_id = 180 + (day_offset - 1) * 8
    for idx in range(1, 9):
        cid = base_cust_id + idx
        country, cities = rng.choice(_LOCATIONS)
        updated_customers.append(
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

    # 2) Product price adjustments (2 existing) + 2 new products
    updated_products: list[dict] = []
    for prod in products_base[:2]:
        changed_prod = dict(prod)
        changed_prod["unit_price_usd"] = round(prod["unit_price_usd"] * 1.05, 2)
        changed_prod["updated_at"] = f"{batch_date}T08:00:00"
        changed_prod["ingest_date"] = batch_date
        updated_products.append(changed_prod)

    base_prod_id = 30 + (day_offset - 1) * 2
    for idx in range(1, 3):
        pid = base_prod_id + idx
        category, (low, high) = _CATEGORIES[(pid - 1) % len(_CATEGORIES)]
        price = round(rng.uniform(low, high), 2)
        updated_products.append(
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

    all_customers_pool = customers_base + updated_customers[10:]
    all_products_pool = products_base + updated_products[2:]

    # 3) 35 new incremental orders
    orders_inc: list[dict] = []
    items_inc: list[dict] = []
    payments_inc: list[dict] = []
    start_order_num = 450 + (day_offset - 1) * 35 + 1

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

    return {
        "customers": pd.DataFrame(updated_customers),
        "products": pd.DataFrame(updated_products),
        "orders": pd.DataFrame(orders_inc),
        "order_items": pd.DataFrame(items_inc),
        "payments": pd.DataFrame(payments_inc),
    }


def validate_batch(tables: dict[str, pd.DataFrame]) -> dict[str, int]:
    """Validate required schemas, non-empty frames, and non-negative monetary values."""
    counts: dict[str, int] = {}
    for table_name in TABLES:
        if table_name not in tables:
            raise ValueError(f"Missing required table: {table_name}")
        df = tables[table_name]
        if df.empty:
            raise ValueError(f"Table {table_name} is empty")
        missing_cols = REQUIRED_COLUMNS[table_name] - set(df.columns)
        if missing_cols:
            raise ValueError(f"Table {table_name} missing columns: {sorted(missing_cols)}")
        counts[table_name] = len(df)

    if (tables["payments"]["amount_usd"] < 0).any():
        raise ValueError("Found negative payment amounts in payments table")
    if (tables["order_items"]["quantity"] <= 0).any():
        raise ValueError("Found non-positive quantity in order_items table")
    if (tables["products"]["unit_price_usd"] <= 0).any():
        raise ValueError("Found non-positive unit_price_usd in products table")

    return counts
