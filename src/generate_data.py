"""Synthetic messy multi-day e-commerce data generator for Medallion Lakehouse testing.

Generates 10,000+ raw rows across 3 batch dates (orders as JSONL, customers & products
as CSV) and intentionally injects realistic data quality defects (~6% of records):
  - Null / blank primary keys
  - Duplicate order IDs with different timestamps
  - Negative or zero unit prices and quantities
  - Malformed date/timestamp strings
  - Orphaned customer IDs (referential integrity violations)
  - Unexpected extra columns on later batch dates (schema drift)
"""

from __future__ import annotations

import argparse
import csv
import json
import random
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from src.config import DEFAULT_BATCH_DATES
from src.logging_utils import get_logger, log_event

logger = get_logger(__name__)

COUNTRIES_MESSY = [
    "US",
    "us",
    " USA ",
    "United States",
    "CA",
    "ca",
    "UK",
    "uk",
    "United Kingdom",
    "DE",
    " de ",
    "IN",
    "in",
]
SEGMENTS = ["consumer", "SMB", "Enterprise", "  vip ", "Consumer"]
CATEGORIES = ["Electronics", "Home & Kitchen", "Apparel", "Books", "Sports"]
STATUSES = ["completed", "COMPLETED", "pending", "shipped", "cancelled"]
CURRENCIES = ["USD", "usd", "EUR", "eur", "GBP", "CAD"]
PAYMENT_METHODS = ["card", "paypal", "bank_transfer", "apple_pay"]


def _random_timestamp(rng: random.Random, batch_date: str) -> str:
    base = datetime.strptime(batch_date, "%Y-%m-%d")
    offset = timedelta(
        hours=rng.randint(0, 23),
        minutes=rng.randint(0, 59),
        seconds=rng.randint(0, 59),
    )
    dt = base + offset
    # Mix ISO-8601 and space-separated timestamps to exercise standardization
    if rng.random() < 0.25:
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _generate_customers_for_batch(
    rng: random.Random,
    batch_date: str,
    batch_idx: int,
    known_customer_ids: list[str],
    next_customer_num: int,
) -> tuple[list[dict[str, Any]], int, bool]:
    rows: list[dict[str, Any]] = []
    include_drift = batch_idx >= 1  # Schema drift starting on Day 2

    if batch_idx == 0:
        # Day 1: initial customer load
        new_count = 1500
        update_count = 0
    else:
        # Subsequent days: new signups + SCD Type 2 attribute updates
        new_count = 350
        update_count = 150

    for _ in range(new_count):
        cid = f"CUST-{next_customer_num:05d}"
        next_customer_num += 1
        known_customer_ids.append(cid)
        row: dict[str, Any] = {
            "customer_id": cid,
            "full_name": f"  Customer {cid[-5:]}  " if rng.random() < 0.2 else f"Customer {cid[-5:]}",
            "email": f"{cid.lower()}@EXAMPLE.COM" if rng.random() < 0.2 else f"{cid.lower()}@example.com",
            "country": rng.choice(COUNTRIES_MESSY),
            "segment": rng.choice(SEGMENTS),
            "updated_at": _random_timestamp(rng, batch_date),
        }
        if include_drift:
            row["legacy_crm_segment"] = rng.choice(["tier_a", "tier_b", ""])
        rows.append(row)

    # Emit SCD Type 2 updates for existing customers with later timestamps
    if update_count > 0 and known_customer_ids:
        sampled_ids = rng.sample(known_customer_ids, k=min(update_count, len(known_customer_ids)))
        for cid in sampled_ids:
            row = {
                "customer_id": cid,
                "full_name": f"Customer {cid[-5:]}",
                "email": f"{cid.lower()}+updated{batch_idx}@example.com",
                "country": rng.choice(["US", "CA", "UK", "DE", "IN"]),
                "segment": rng.choice(["Enterprise", "VIP", "SMB"]),
                "updated_at": _random_timestamp(rng, batch_date),
            }
            if include_drift:
                row["legacy_crm_segment"] = "upgraded"
            rows.append(row)

    # Inject ~6% defects into customers
    defect_count = max(5, int(len(rows) * 0.06))
    for i in range(defect_count):
        defect_kind = i % 3
        if defect_kind == 0:
            # Null/empty primary key
            bad_row = {
                "customer_id": "",
                "full_name": "Missing PK User",
                "email": "nopk@example.com",
                "country": "US",
                "segment": "Consumer",
                "updated_at": _random_timestamp(rng, batch_date),
            }
        elif defect_kind == 1:
            # Malformed date string
            bad_row = {
                "customer_id": f"CUST-BADDATE-{batch_idx}-{i}",
                "full_name": "Bad Date User",
                "email": f"baddate{i}@example.com",
                "country": "US",
                "segment": "SMB",
                "updated_at": rng.choice(["not-a-date", "2026/99/99", "31-02-2026"]),
            }
        else:
            # Duplicate customer_id within the same batch with different timestamp
            dup_cid = rng.choice(known_customer_ids)
            base_dt = datetime.strptime(batch_date, "%Y-%m-%d") + timedelta(hours=1)
            later_dt = base_dt + timedelta(hours=6)
            dup_early = {
                "customer_id": dup_cid,
                "full_name": f"Customer {dup_cid[-5:]} Old",
                "email": f"{dup_cid.lower()}@example.com",
                "country": "US",
                "segment": "Consumer",
                "updated_at": base_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
            dup_late = {
                "customer_id": dup_cid,
                "full_name": f"Customer {dup_cid[-5:]} Latest",
                "email": f"{dup_cid.lower()}@example.com",
                "country": "US",
                "segment": "VIP",
                "updated_at": later_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
            if include_drift:
                dup_early["legacy_crm_segment"] = "dup_old"
                dup_late["legacy_crm_segment"] = "dup_new"
            rows.extend([dup_early, dup_late])
            continue

        if include_drift:
            bad_row["legacy_crm_segment"] = "defect"
        rows.append(bad_row)

    rng.shuffle(rows)
    return rows, next_customer_num, include_drift


def _generate_products_for_batch(
    rng: random.Random,
    batch_date: str,
    batch_idx: int,
    known_product_ids: list[str],
    next_product_num: int,
) -> tuple[list[dict[str, Any]], int]:
    rows: list[dict[str, Any]] = []
    new_count = 350 if batch_idx == 0 else 100

    for _ in range(new_count):
        pid = f"PROD-{next_product_num:04d}"
        next_product_num += 1
        known_product_ids.append(pid)
        price = round(rng.uniform(5.0, 499.99), 2)
        rows.append(
            {
                "product_id": pid,
                "product_name": f"Product {pid[-4:]}",
                "category": rng.choice(CATEGORIES),
                "unit_price": f"${price}" if rng.random() < 0.15 else f"{price:.2f}",
                "currency": rng.choice(CURRENCIES),
                "updated_at": _random_timestamp(rng, batch_date),
            }
        )

    # Inject ~6% defects into products
    defect_count = max(4, int(len(rows) * 0.06))
    for i in range(defect_count):
        kind = i % 3
        if kind == 0:
            rows.append(
                {
                    "product_id": "",
                    "product_name": "Missing Product ID",
                    "category": "Electronics",
                    "unit_price": "29.99",
                    "currency": "USD",
                    "updated_at": _random_timestamp(rng, batch_date),
                }
            )
        elif kind == 1:
            rows.append(
                {
                    "product_id": f"PROD-NEG-{batch_idx}-{i}",
                    "product_name": "Negative Price Item",
                    "category": "Books",
                    "unit_price": rng.choice(["-19.99", "0.00", "-0.50"]),
                    "currency": "USD",
                    "updated_at": _random_timestamp(rng, batch_date),
                }
            )
        else:
            rows.append(
                {
                    "product_id": f"PROD-BADDATE-{batch_idx}-{i}",
                    "product_name": "Malformed Date Product",
                    "category": "Apparel",
                    "unit_price": "49.50",
                    "currency": "USD",
                    "updated_at": "invalid-timestamp",
                }
            )

    rng.shuffle(rows)
    return rows, next_product_num


def _generate_orders_for_batch(
    rng: random.Random,
    batch_date: str,
    batch_idx: int,
    known_customer_ids: list[str],
    known_product_ids: list[str],
    next_order_num: int,
) -> tuple[list[dict[str, Any]], int]:
    rows: list[dict[str, Any]] = []
    clean_count = 3200 + (batch_idx * 100)
    include_drift = batch_idx >= 1

    for _ in range(clean_count):
        oid = f"ORD-{batch_date.replace('-', '')}-{next_order_num:06d}"
        next_order_num += 1
        unit_price = round(rng.uniform(8.0, 450.0), 2)
        record: dict[str, Any] = {
            "order_id": oid,
            "customer_id": rng.choice(known_customer_ids),
            "product_id": rng.choice(known_product_ids),
            "quantity": rng.randint(1, 5),
            "unit_price": f"${unit_price}" if rng.random() < 0.1 else unit_price,
            "currency": rng.choice(CURRENCIES),
            "order_status": rng.choice(STATUSES),
            "payment_method": rng.choice(PAYMENT_METHODS),
            "order_timestamp": _random_timestamp(rng, batch_date),
        }
        if include_drift:
            # Unexpected extra columns simulating upstream app schema drift
            record["debug_trace_id"] = f"trace-{rng.randint(100000, 999999)}"
            if batch_idx >= 2:
                record["source_app_version"] = rng.choice(["2.4.1", "2.5.0-beta"])
        rows.append(record)

    # Inject ~7% data quality defects (~220-250 records per batch)
    defect_target = int(clean_count * 0.07)
    for i in range(defect_target):
        defect_type = i % 5
        base_rec: dict[str, Any] = {
            "order_id": f"ORD-ERR-{batch_date.replace('-', '')}-{i:05d}",
            "customer_id": rng.choice(known_customer_ids),
            "product_id": rng.choice(known_product_ids),
            "quantity": rng.randint(1, 3),
            "unit_price": round(rng.uniform(15.0, 120.0), 2),
            "currency": "USD",
            "order_status": "completed",
            "payment_method": "card",
            "order_timestamp": _random_timestamp(rng, batch_date),
        }
        if defect_type == 0:
            # Null or blank order_id
            base_rec["order_id"] = None if i % 2 == 0 else ""
        elif defect_type == 1:
            # Duplicate order_id with earlier and later timestamps
            dup_oid = f"ORD-DUP-{batch_date.replace('-', '')}-{i:05d}"
            base_dt = datetime.strptime(batch_date, "%Y-%m-%d") + timedelta(hours=2)
            early_rec = {
                **base_rec,
                "order_id": dup_oid,
                "order_status": "pending",
                "order_timestamp": base_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
            late_rec = {
                **base_rec,
                "order_id": dup_oid,
                "order_status": "completed",
                "order_timestamp": (base_dt + timedelta(hours=4)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
            if include_drift:
                early_rec["debug_trace_id"] = f"dup-early-{i}"
                late_rec["debug_trace_id"] = f"dup-late-{i}"
            rows.extend([early_rec, late_rec])
            continue
        elif defect_type == 2:
            # Negative or zero unit_price
            base_rec["unit_price"] = rng.choice([-25.50, 0.0, -1.0])
        elif defect_type == 3:
            # Malformed date string
            base_rec["order_timestamp"] = rng.choice(["not-a-date", "2026/99/99", "13-32-2026", ""])
        else:
            # Orphaned customer_id not present in customers.csv
            base_rec["customer_id"] = f"CUST-ORPHAN-{9000 + i}"

        if include_drift:
            base_rec["debug_trace_id"] = f"err-trace-{i}"
        rows.append(base_rec)

    rng.shuffle(rows)
    return rows, next_order_num


def generate_dataset(
    output_dir: Path | str = Path("data/raw"),
    batch_dates: tuple[str, ...] = DEFAULT_BATCH_DATES,
    seed: int = 42,
) -> dict[str, dict[str, int]]:
    """Generate messy multi-day raw e-commerce files and return per-batch row counts."""
    rng = random.Random(seed)
    base_dir = Path(output_dir)
    base_dir.mkdir(parents=True, exist_ok=True)

    known_customer_ids: list[str] = []
    known_product_ids: list[str] = []
    next_customer_num = 1
    next_product_num = 1
    next_order_num = 1
    summary: dict[str, dict[str, int]] = {}

    for batch_idx, batch_date in enumerate(batch_dates):
        batch_dir = base_dir / batch_date
        batch_dir.mkdir(parents=True, exist_ok=True)

        customers, next_customer_num, has_customer_drift = _generate_customers_for_batch(
            rng, batch_date, batch_idx, known_customer_ids, next_customer_num
        )
        products, next_product_num = _generate_products_for_batch(
            rng, batch_date, batch_idx, known_product_ids, next_product_num
        )
        orders, next_order_num = _generate_orders_for_batch(
            rng, batch_date, batch_idx, known_customer_ids, known_product_ids, next_order_num
        )

        # Write customers.csv
        customer_fields = ["customer_id", "full_name", "email", "country", "segment", "updated_at"]
        if has_customer_drift:
            customer_fields.append("legacy_crm_segment")
        with (batch_dir / "customers.csv").open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=customer_fields)
            writer.writeheader()
            writer.writerows(customers)

        # Write products.csv
        product_fields = [
            "product_id",
            "product_name",
            "category",
            "unit_price",
            "currency",
            "updated_at",
        ]
        with (batch_dir / "products.csv").open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=product_fields)
            writer.writeheader()
            writer.writerows(products)

        # Write orders.jsonl
        with (batch_dir / "orders.jsonl").open("w", encoding="utf-8") as f:
            for record in orders:
                f.write(json.dumps(record) + "\n")

        summary[batch_date] = {
            "customers": len(customers),
            "products": len(products),
            "orders": len(orders),
            "total": len(customers) + len(products) + len(orders),
        }
        log_event(
            logger,
            "Generated raw batch data",
            batch_date=batch_date,
            **summary[batch_date],
        )

    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic messy e-commerce raw data.")
    parser.add_argument(
        "--output-dir",
        default="data/raw",
        help="Output directory for raw batch folders (default: data/raw).",
    )
    parser.add_argument(
        "--batches",
        nargs="+",
        default=list(DEFAULT_BATCH_DATES),
        help="Batch dates (YYYY-MM-DD) to generate.",
    )
    parser.add_argument("--seed", type=int, default=42, help="Random seed (default: 42).")
    args = parser.parse_args()

    summary = generate_dataset(
        output_dir=Path(args.output_dir),
        batch_dates=tuple(args.batches),
        seed=args.seed,
    )
    grand_total = sum(counts["total"] for counts in summary.values())
    log_event(logger, "Raw dataset generation complete", grand_total=grand_total)


if __name__ == "__main__":
    main()
