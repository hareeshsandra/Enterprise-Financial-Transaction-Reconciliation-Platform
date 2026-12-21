"""
Module 1: Deterministic Synthetic Payment Ledger Generator
========================================================
Generates an initial batch plus two incremental CDC batches of synthetic
payment data matching `sql/sql_server/01_source_schema.sql`.

Defaults to production-like scale (50,000 initial + 15,000 x 2 incremental
= 80,000 unique orders) with deterministic seed=42, and cleans `data/raw/`
before writing so stale artifacts never accumulate.

    For `batch_02_incremental`, applies a realistic contracted MDR fee-tier update
    for `MRC-1001` (`0.0210` -> `0.0240`, effective `2026-12-05 00:00:00.000`)
    and writes `merchants.csv` so SCD Type 2 closes the historical row, opens
    the new row, and keeps historical orders on the old 2.10% rate.

Explicitly injects 4 realistic financial reconciliation edge cases at
proportional rates:
  1. Duplicate gateway capture callbacks (~6% of successful captures)
  2. T+1 / T+2 delayed bank settlements (~55% of settled orders, including
     cross-batch arrivals into incremental windows)
  3. MDR fee discrepancy rows (~5% of successful captures, where
     `net_settled != gross_amount - fee_amount - tax_amount`)
  4. Post-settlement refund/chargeback reversals (~2% of batch volume)
"""

from __future__ import annotations

import argparse
import csv
import random
import shutil
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Dict, List, Sequence, Set, Tuple

DEFAULT_SEED = 42
DEFAULT_NUM_MERCHANTS = 40
DEFAULT_INITIAL_ORDERS = 50_000
DEFAULT_INCREMENTAL_ORDERS = 15_000

TWO_PLACES = Decimal("0.01")
FOUR_PLACES = Decimal("0.0001")
HUNDRED = Decimal("100")

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUTPUT_DIR = PROJECT_ROOT / "data" / "raw"

PAYMENT_METHODS = ("CARD", "UPI", "NETBANKING", "WALLET")
GATEWAYS = ("STRIPE", "ADYEN", "RAZORPAY", "CHECKOUT")
DISCREPANCY_DELTAS = (
    Decimal("1.25"),
    Decimal("2.75"),
    Decimal("4.50"),
    Decimal("8.90"),
    Decimal("12.40"),
)

MERCHANT_COLUMNS = [
    "merchant_id", "merchant_name", "mcc_code", "settlement_currency",
    "contracted_mdr_rate", "tax_rate_on_fee", "settlement_cycle_days",
    "status", "created_at", "updated_at",
]
ORDER_COLUMNS = [
    "order_id", "merchant_id", "customer_id", "payment_method",
    "currency", "gross_amount", "order_status", "order_timestamp",
    "created_at", "updated_at",
]
CAPTURE_COLUMNS = [
    "capture_id", "order_id", "gateway_name", "gateway_txn_id",
    "captured_amount", "gateway_fee_amount", "capture_status",
    "is_duplicate_callback", "callback_received_at", "created_at", "updated_at",
]
SETTLEMENT_COLUMNS = [
    "settlement_id", "order_id", "capture_id", "settlement_batch_id",
    "settlement_type", "gross_amount", "fee_amount", "tax_amount",
    "net_settled", "settlement_lag_days", "settlement_date",
    "settled_at", "created_at", "updated_at",
]
WATERMARK_COLUMNS = [
    "table_name", "last_watermark_ts", "last_batch_id", "rows_processed", "updated_at",
]


def d2(value: Decimal) -> Decimal:
    """Quantize a Decimal strictly to DECIMAL(18,2)."""
    return value.quantize(TWO_PLACES, rounding=ROUND_HALF_UP)


def fmt_ts(dt: datetime) -> str:
    """Format UTC datetime in ISO-8601 format compatible with SQL Server DATETIME2(3)."""
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def fmt_date(dt: datetime) -> str:
    """Format UTC date as YYYY-MM-DD."""
    return dt.strftime("%Y-%m-%d")


@dataclass(frozen=True)
class BatchWindow:
    batch_id: str
    folder_name: str
    start_ts: datetime
    end_ts: datetime
    num_new_orders: int


@dataclass
class SettledRecord:
    order_id: str
    capture_id: str
    gross_amount: Decimal
    settled_at: datetime


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse CLI options for configurable scale and reproducibility."""
    parser = argparse.ArgumentParser(
        description="Generate deterministic synthetic payment batches (initial + 2 incremental CDC)."
    )
    parser.add_argument(
        "--num-merchants",
        type=int,
        default=DEFAULT_NUM_MERCHANTS,
        help=f"Number of unique merchants in catalog (default: {DEFAULT_NUM_MERCHANTS})",
    )
    parser.add_argument(
        "--initial-orders",
        type=int,
        default=DEFAULT_INITIAL_ORDERS,
        help=f"Number of new orders in batch_00_initial (default: {DEFAULT_INITIAL_ORDERS})",
    )
    parser.add_argument(
        "--incremental-orders",
        type=int,
        default=DEFAULT_INCREMENTAL_ORDERS,
        help=f"Number of new orders in each incremental batch (default: {DEFAULT_INCREMENTAL_ORDERS})",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=DEFAULT_SEED,
        help=f"Deterministic PRNG seed (default: {DEFAULT_SEED})",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help=f"Target directory for batch CSV folders (default: {DEFAULT_OUTPUT_DIR})",
    )
    parser.add_argument(
        "--no-clean",
        action="store_true",
        help="Do not delete existing files inside --output-dir before generating.",
    )
    args = parser.parse_args(argv)
    if args.num_merchants < 1 or args.initial_orders < 50 or args.incremental_orders < 20:
        parser.error("--num-merchants >= 1, --initial-orders >= 50, and --incremental-orders >= 20.")
    return args


def clean_output_dir(output_dir: Path) -> None:
    """Remove stale batch folders and CSV files before regenerating."""
    if output_dir.exists():
        for child in output_dir.iterdir():
            if child.is_dir():
                shutil.rmtree(child)
            else:
                child.unlink()
    output_dir.mkdir(parents=True, exist_ok=True)


def build_merchants(base_ts: datetime, num_merchants: int, seed: int) -> List[Dict[str, str]]:
    """Create a deterministic catalog of merchants with varied MCCs and MDR fee tiers."""
    base_specs = [
        ("Apex Electronics Retail", "5732", "0.0210", 1),
        ("Nimbus Cloud SaaS", "5734", "0.0250", 1),
        ("Horizon Travel & Air", "4511", "0.0275", 2),
        ("FreshCart Grocers", "5411", "0.0150", 1),
        ("Pulse Fitness Club", "7997", "0.0225", 1),
        ("Lumina Luxury Apparel", "5651", "0.0240", 2),
        ("ByteStream Gaming", "5816", "0.0290", 1),
        ("Metro Health Pharmacy", "5912", "0.0185", 1),
        ("Verde Home Furnishings", "5712", "0.0220", 2),
        ("Summit Auto Parts", "5533", "0.0200", 1),
    ]
    prefixes = (
        "Atlas", "Beacon", "Crest", "Delta", "Echo", "Frontier", "Glide", "Harbor",
        "Ion", "Junction", "Kinetix", "Latitude", "Meridian", "Nova", "Orbit",
        "Pinnacle", "Quantum", "Redwood", "Solstice", "Terra", "Upland", "Vanguard",
        "Wave", "Zenith", "Aurora", "Bridge", "Cobalt", "Everest", "Fusion", "Granite",
    )
    verticals = (
        ("Digital Media", "5815", "0.0260", 1),
        ("Logistics Express", "4215", "0.0195", 1),
        ("Boutique Fashion", "5691", "0.0235", 2),
        ("Enterprise Software", "7372", "0.0245", 1),
        ("Hospitality Group", "7011", "0.0270", 2),
        ("Specialty Coffee", "5814", "0.0175", 1),
        ("Telecom Services", "4814", "0.0165", 1),
        ("Online Education", "8299", "0.0215", 1),
        ("Sporting Goods", "5941", "0.0225", 2),
        ("Pet Supplies", "5995", "0.0190", 1),
    )

    m_rng = random.Random(seed)
    rows: List[Dict[str, str]] = []
    for idx in range(num_merchants):
        merchant_id = f"MRC-{1001 + idx}"
        if idx < len(base_specs):
            name, mcc, mdr, cycle = base_specs[idx]
        else:
            p_idx = (idx - len(base_specs)) % len(prefixes)
            v_idx = (idx - len(base_specs)) % len(verticals)
            vertical_name, mcc, base_mdr, cycle = verticals[v_idx]
            name = f"{prefixes[p_idx]} {vertical_name}"
            jitter = Decimal(m_rng.choice((-15, -10, 0, 10, 15))) / Decimal("10000")
            mdr = str((Decimal(base_mdr) + jitter).quantize(FOUR_PLACES))

        created = base_ts - timedelta(days=60 - (idx % 45))
        rows.append(
            {
                "merchant_id": merchant_id,
                "merchant_name": name,
                "mcc_code": mcc,
                "settlement_currency": "USD",
                "contracted_mdr_rate": str(Decimal(mdr).quantize(FOUR_PLACES)),
                "tax_rate_on_fee": "0.1800",
                "settlement_cycle_days": str(cycle),
                "status": "ACTIVE",
                "created_at": fmt_ts(created),
                "updated_at": fmt_ts(created),
            }
        )
    return rows


def write_csv(path: Path, fieldnames: List[str], rows: List[Dict[str, str]]) -> None:
    """Write rows to CSV with UTF-8 encoding and consistent headers."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def generate_all_batches(
    num_merchants: int,
    initial_orders: int,
    incremental_orders: int,
    seed: int,
    output_dir: Path,
    clean: bool = True,
) -> List[Dict[str, object]]:
    """Generate initial + 2 incremental payment ledger batches with deterministic seed."""
    if clean:
        clean_output_dir(output_dir)

    rng = random.Random(seed)
    base_ts = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)

    merchants = build_merchants(base_ts, num_merchants=num_merchants, seed=seed)
    merchant_rates = {
        m["merchant_id"]: (
            m["settlement_currency"],
            Decimal(m["contracted_mdr_rate"]),
            Decimal(m["tax_rate_on_fee"]),
        )
        for m in merchants
    }
    merchant_ids = tuple(merchant_rates.keys())

    batches = [
        BatchWindow("BATCH_20261201_00", "batch_00_initial", base_ts, base_ts + timedelta(days=3), initial_orders),
        BatchWindow("BATCH_20261204_01", "batch_01_incremental", base_ts + timedelta(days=3), base_ts + timedelta(days=4), incremental_orders),
        BatchWindow("BATCH_20261205_02", "batch_02_incremental", base_ts + timedelta(days=4), base_ts + timedelta(days=5), incremental_orders),
    ]

    all_orders_by_id: Dict[str, Dict[str, str]] = {}
    settled_candidates: List[SettledRecord] = []
    reversed_order_ids: Set[str] = set()
    deferred_settlements: List[Tuple[datetime, Dict[str, str], bool]] = []

    order_seq = 1
    capture_seq = 1
    settlement_seq = 1
    batch_stats: List[Dict[str, object]] = []

    for b_idx, batch in enumerate(batches):
        batch_orders: List[Dict[str, str]] = []
        batch_captures: List[Dict[str, str]] = []
        batch_settlements: List[Dict[str, str]] = []

        dup_callbacks_in_batch = 0
        t1_t2_delayed_in_batch = 0
        mdr_discrepancy_in_batch = 0
        reversals_in_batch = 0

        window_seconds = int((batch.end_ts - batch.start_ts).total_seconds())

        # 0) Emit an SCD Type 2 merchant fee-tier update in batch_02_incremental (MRC-1001: 2.10% -> 2.40%)
        batch_merchants: List[Dict[str, str]] = []
        if b_idx == 2:
            updated_merchant = dict(merchants[0])
            updated_merchant["contracted_mdr_rate"] = "0.0240"
            updated_merchant["updated_at"] = fmt_ts(batch.start_ts)
            merchants[0] = updated_merchant
            batch_merchants.append(updated_merchant)
            merchant_rates["MRC-1001"] = (
                updated_merchant["settlement_currency"],
                Decimal("0.0240"),
                Decimal(updated_merchant["tax_rate_on_fee"]),
            )

        # 1) Materialize deferred settlements whose settled_at falls within this batch window
        remaining_deferred: List[Tuple[datetime, Dict[str, str], bool]] = []
        for settled_at, stl_row, is_mdr_disc in deferred_settlements:
            if settled_at < batch.end_ts:
                batch_settlements.append(stl_row)
                if int(stl_row["settlement_lag_days"]) in (1, 2):
                    t1_t2_delayed_in_batch += 1
                if is_mdr_disc:
                    mdr_discrepancy_in_batch += 1

                oid = stl_row["order_id"]
                updated_order = dict(all_orders_by_id[oid])
                updated_order["order_status"] = "SETTLED"
                updated_order["updated_at"] = fmt_ts(settled_at)
                all_orders_by_id[oid] = updated_order
                batch_orders.append(updated_order)

                settled_candidates.append(
                    SettledRecord(
                        order_id=oid,
                        capture_id=stl_row["capture_id"],
                        gross_amount=Decimal(stl_row["gross_amount"]),
                        settled_at=settled_at,
                    )
                )
            else:
                remaining_deferred.append((settled_at, stl_row, is_mdr_disc))
        deferred_settlements = remaining_deferred

        # 2) Generate new orders, gateway captures, and bank settlements for this batch
        for i in range(batch.num_new_orders):
            order_id = f"ORD-{order_seq:07d}"
            order_seq += 1

            merchant_id = rng.choice(merchant_ids)
            currency, mdr_rate, tax_rate = merchant_rates[merchant_id]
            customer_id = f"CUST-{rng.randint(10000, 99999)}"
            payment_method = rng.choice(PAYMENT_METHODS)
            gross_amount = Decimal(rng.randint(1200, 145000)) / HUNDRED

            offset_sec = rng.randint(0, max(1, window_seconds - 7200))
            order_ts = batch.start_ts + timedelta(seconds=offset_sec)

            is_failed = (i % 25 == 24)
            inject_duplicate_cb = (not is_failed) and (i % 16 == 3)
            inject_mdr_discrepancy = (not is_failed) and (i % 20 == 7)

            mod_lag = i % 10
            if mod_lag in (1, 2, 3):
                lag_days = 1
            elif mod_lag in (4, 5):
                lag_days = 2
            else:
                lag_days = 0

            capture_ts = order_ts + timedelta(seconds=rng.randint(2, 45))
            gateway_name = rng.choice(GATEWAYS)
            # Include order_seq in gateway_txn_id so only intentional duplicate callbacks share a txn_id
            gateway_txn_id = f"GW-{gateway_name[:3]}-{order_seq - 1:07d}-{rng.randint(1000, 9999)}"

            fee_amount = d2(gross_amount * mdr_rate)
            tax_amount = d2(fee_amount * tax_rate)

            capture_id = f"CAP-{capture_seq:07d}"
            capture_seq += 1

            capture_status = "FAILED" if is_failed else "SUCCESS"
            captured_amt = Decimal("0.00") if is_failed else gross_amount
            gw_fee_amt = Decimal("0.00") if is_failed else fee_amount
            cap_ts_str = fmt_ts(capture_ts)

            batch_captures.append(
                {
                    "capture_id": capture_id,
                    "order_id": order_id,
                    "gateway_name": gateway_name,
                    "gateway_txn_id": gateway_txn_id,
                    "captured_amount": str(captured_amt),
                    "gateway_fee_amount": str(gw_fee_amt),
                    "capture_status": capture_status,
                    "is_duplicate_callback": "0",
                    "callback_received_at": cap_ts_str,
                    "created_at": cap_ts_str,
                    "updated_at": cap_ts_str,
                }
            )

            # Edge Case 1: Duplicate gateway capture callback (same gateway_txn_id)
            if inject_duplicate_cb:
                dup_ts = min(
                    capture_ts + timedelta(seconds=rng.randint(15, 180)),
                    batch.end_ts - timedelta(seconds=5),
                )
                dup_ts_str = fmt_ts(dup_ts)
                dup_capture_id = f"CAP-{capture_seq:07d}"
                capture_seq += 1
                batch_captures.append(
                    {
                        "capture_id": dup_capture_id,
                        "order_id": order_id,
                        "gateway_name": gateway_name,
                        "gateway_txn_id": gateway_txn_id,
                        "captured_amount": str(captured_amt),
                        "gateway_fee_amount": str(gw_fee_amt),
                        "capture_status": capture_status,
                        "is_duplicate_callback": "1",
                        "callback_received_at": dup_ts_str,
                        "created_at": dup_ts_str,
                        "updated_at": dup_ts_str,
                    }
                )
                dup_callbacks_in_batch += 1

            if is_failed:
                order_row = {
                    "order_id": order_id,
                    "merchant_id": merchant_id,
                    "customer_id": customer_id,
                    "payment_method": payment_method,
                    "currency": currency,
                    "gross_amount": str(gross_amount),
                    "order_status": "FAILED",
                    "order_timestamp": fmt_ts(order_ts),
                    "created_at": fmt_ts(order_ts),
                    "updated_at": cap_ts_str,
                }
                all_orders_by_id[order_id] = order_row
                batch_orders.append(order_row)
                continue

            settled_at = capture_ts + timedelta(days=lag_days, hours=rng.randint(1, 4))
            expected_net = d2(gross_amount - fee_amount - tax_amount)

            # Edge Case 3: MDR fee discrepancy where net_settled != gross_amount - fee_amount - tax_amount
            if inject_mdr_discrepancy:
                net_settled = d2(expected_net - rng.choice(DISCREPANCY_DELTAS))
            else:
                net_settled = expected_net

            settlement_id = f"STL-{settlement_seq:07d}"
            settlement_seq += 1
            settled_ts_str = fmt_ts(settled_at)
            settled_date_str = fmt_date(settled_at)

            stl_row = {
                "settlement_id": settlement_id,
                "order_id": order_id,
                "capture_id": capture_id,
                "settlement_batch_id": f"BANK-{settled_date_str.replace('-', '')}",
                "settlement_type": "SETTLEMENT",
                "gross_amount": str(gross_amount),
                "fee_amount": str(fee_amount),
                "tax_amount": str(tax_amount),
                "net_settled": str(net_settled),
                "settlement_lag_days": str(lag_days),
                "settlement_date": settled_date_str,
                "settled_at": settled_ts_str,
                "created_at": settled_ts_str,
                "updated_at": settled_ts_str,
            }

            if settled_at < batch.end_ts:
                order_row = {
                    "order_id": order_id,
                    "merchant_id": merchant_id,
                    "customer_id": customer_id,
                    "payment_method": payment_method,
                    "currency": currency,
                    "gross_amount": str(gross_amount),
                    "order_status": "SETTLED",
                    "order_timestamp": fmt_ts(order_ts),
                    "created_at": fmt_ts(order_ts),
                    "updated_at": settled_ts_str,
                }
                all_orders_by_id[order_id] = order_row
                batch_orders.append(order_row)
                batch_settlements.append(stl_row)

                if lag_days in (1, 2):
                    t1_t2_delayed_in_batch += 1
                if inject_mdr_discrepancy:
                    mdr_discrepancy_in_batch += 1

                settled_candidates.append(
                    SettledRecord(
                        order_id=order_id,
                        capture_id=capture_id,
                        gross_amount=gross_amount,
                        settled_at=settled_at,
                    )
                )
            else:
                # Edge Case 2 (cross-batch): order is CAPTURED now, T+1/T+2 settlement lands later
                order_row = {
                    "order_id": order_id,
                    "merchant_id": merchant_id,
                    "customer_id": customer_id,
                    "payment_method": payment_method,
                    "currency": currency,
                    "gross_amount": str(gross_amount),
                    "order_status": "CAPTURED",
                    "order_timestamp": fmt_ts(order_ts),
                    "created_at": fmt_ts(order_ts),
                    "updated_at": cap_ts_str,
                }
                all_orders_by_id[order_id] = order_row
                batch_orders.append(order_row)
                deferred_settlements.append((settled_at, stl_row, inject_mdr_discrepancy))

        # 3) Edge Case 4: Refund & chargeback reversals after settlement (~2% of batch volume)
        reversal_quota = max(4, int(batch.num_new_orders * 0.02))
        cutoff = batch.end_ts - timedelta(hours=6)
        eligible = [
            rec
            for rec in settled_candidates
            if rec.settled_at < cutoff and rec.order_id not in reversed_order_ids
        ]
        chosen_reversals = rng.sample(eligible, k=min(reversal_quota, len(eligible)))

        for idx_rev, rec in enumerate(chosen_reversals):
            rev_type = "REFUND_REVERSAL" if idx_rev % 2 == 0 else "CHARGEBACK_REVERSAL"
            new_order_status = "REFUNDED" if rev_type == "REFUND_REVERSAL" else "CHARGEBACK"

            earliest_rev = max(batch.start_ts, rec.settled_at + timedelta(hours=4))
            max_span = max(60, int((batch.end_ts - earliest_rev).total_seconds()) - 60)
            rev_ts = earliest_rev + timedelta(seconds=rng.randint(30, max_span))
            rev_ts_str = fmt_ts(rev_ts)
            rev_date_str = fmt_date(rev_ts)

            rev_amount = str(-d2(rec.gross_amount))
            rev_id = f"STL-{settlement_seq:07d}"
            settlement_seq += 1

            batch_settlements.append(
                {
                    "settlement_id": rev_id,
                    "order_id": rec.order_id,
                    "capture_id": rec.capture_id,
                    "settlement_batch_id": f"REV-{rev_date_str.replace('-', '')}",
                    "settlement_type": rev_type,
                    "gross_amount": rev_amount,
                    "fee_amount": "0.00",
                    "tax_amount": "0.00",
                    "net_settled": rev_amount,
                    "settlement_lag_days": str((rev_ts.date() - rec.settled_at.date()).days),
                    "settlement_date": rev_date_str,
                    "settled_at": rev_ts_str,
                    "created_at": rev_ts_str,
                    "updated_at": rev_ts_str,
                }
            )

            updated_order = dict(all_orders_by_id[rec.order_id])
            updated_order["order_status"] = new_order_status
            updated_order["updated_at"] = rev_ts_str
            all_orders_by_id[rec.order_id] = updated_order
            batch_orders.append(updated_order)
            reversed_order_ids.add(rec.order_id)
            reversals_in_batch += 1

        # 4) Build watermark rows and flush batch CSVs
        watermark_ts = fmt_ts(batch.end_ts)
        exported_merchants_count = len(merchants) if b_idx == 0 else len(batch_merchants)
        watermark_rows = [
            {
                "table_name": "merchants",
                "last_watermark_ts": watermark_ts,
                "last_batch_id": batch.batch_id,
                "rows_processed": str(exported_merchants_count),
                "updated_at": watermark_ts,
            },
            {
                "table_name": "payment_orders",
                "last_watermark_ts": watermark_ts,
                "last_batch_id": batch.batch_id,
                "rows_processed": str(len(batch_orders)),
                "updated_at": watermark_ts,
            },
            {
                "table_name": "gateway_captures",
                "last_watermark_ts": watermark_ts,
                "last_batch_id": batch.batch_id,
                "rows_processed": str(len(batch_captures)),
                "updated_at": watermark_ts,
            },
            {
                "table_name": "bank_settlements",
                "last_watermark_ts": watermark_ts,
                "last_batch_id": batch.batch_id,
                "rows_processed": str(len(batch_settlements)),
                "updated_at": watermark_ts,
            },
        ]

        batch_dir = output_dir / batch.folder_name
        if b_idx == 0:
            write_csv(batch_dir / "merchants.csv", MERCHANT_COLUMNS, merchants)
        elif batch_merchants:
            write_csv(batch_dir / "merchants.csv", MERCHANT_COLUMNS, batch_merchants)
        write_csv(batch_dir / "payment_orders.csv", ORDER_COLUMNS, batch_orders)
        write_csv(batch_dir / "gateway_captures.csv", CAPTURE_COLUMNS, batch_captures)
        write_csv(batch_dir / "bank_settlements.csv", SETTLEMENT_COLUMNS, batch_settlements)
        write_csv(batch_dir / "etl_watermark.csv", WATERMARK_COLUMNS, watermark_rows)

        batch_stats.append(
            {
                "batch": batch.folder_name,
                "merchants": exported_merchants_count,
                "payment_orders": len(batch_orders),
                "gateway_captures": len(batch_captures),
                "bank_settlements": len(batch_settlements),
                "dup_callbacks": dup_callbacks_in_batch,
                "t1_t2_delayed": t1_t2_delayed_in_batch,
                "mdr_discrepancies": mdr_discrepancy_in_batch,
                "reversals": reversals_in_batch,
            }
        )

    return batch_stats


def verify_and_print_summary(
    batch_stats: List[Dict[str, object]],
    output_dir: Path,
    seed: int,
    elapsed_sec: float,
) -> None:
    """Read back generated CSVs from disk to verify FKs, precision, and edge-case counts."""
    merchant_ids: Set[str] = set()
    order_ids: Set[str] = set()
    capture_ids: Set[str] = set()
    txn_id_counts: Dict[str, int] = {}

    total_orders_rows = 0
    total_captures_rows = 0
    total_settlements_rows = 0
    verified_t1_t2 = 0
    verified_mdr_disc = 0
    verified_reversals = 0

    for idx, stat in enumerate(batch_stats):
        bdir = output_dir / str(stat["batch"])
        if idx == 0:
            with (bdir / "merchants.csv").open(encoding="utf-8") as f:
                for row in csv.DictReader(f):
                    merchant_ids.add(row["merchant_id"])

        with (bdir / "payment_orders.csv").open(encoding="utf-8") as f:
            for row in csv.DictReader(f):
                assert row["merchant_id"] in merchant_ids, f"Orphan merchant_id: {row['merchant_id']}"
                assert Decimal(row["gross_amount"]) == d2(Decimal(row["gross_amount"]))
                order_ids.add(row["order_id"])
                total_orders_rows += 1

        with (bdir / "gateway_captures.csv").open(encoding="utf-8") as f:
            for row in csv.DictReader(f):
                assert row["order_id"] in order_ids, f"Orphan capture order_id: {row['order_id']}"
                capture_ids.add(row["capture_id"])
                txn_id_counts[row["gateway_txn_id"]] = txn_id_counts.get(row["gateway_txn_id"], 0) + 1
                total_captures_rows += 1

        with (bdir / "bank_settlements.csv").open(encoding="utf-8") as f:
            for row in csv.DictReader(f):
                assert row["order_id"] in order_ids, f"Orphan settlement order_id: {row['order_id']}"
                assert row["capture_id"] in capture_ids, f"Orphan settlement capture_id: {row['capture_id']}"
                total_settlements_rows += 1

                if row["settlement_type"] == "SETTLEMENT":
                    if int(row["settlement_lag_days"]) in (1, 2):
                        verified_t1_t2 += 1
                    gross = Decimal(row["gross_amount"])
                    fee = Decimal(row["fee_amount"])
                    tax = Decimal(row["tax_amount"])
                    net = Decimal(row["net_settled"])
                    if net != (gross - fee - tax):
                        verified_mdr_disc += 1
                elif row["settlement_type"] in ("REFUND_REVERSAL", "CHARGEBACK_REVERSAL"):
                    verified_reversals += 1

    verified_dup_txns = sum(c - 1 for c in txn_id_counts.values() if c > 1)

    expected_dups = sum(int(s["dup_callbacks"]) for s in batch_stats)
    expected_t1_t2 = sum(int(s["t1_t2_delayed"]) for s in batch_stats)
    expected_mdr = sum(int(s["mdr_discrepancies"]) for s in batch_stats)
    expected_rev = sum(int(s["reversals"]) for s in batch_stats)

    assert verified_dup_txns == expected_dups, f"Dup mismatch: {verified_dup_txns} != {expected_dups}"
    assert verified_t1_t2 == expected_t1_t2, f"T+1/T+2 mismatch: {verified_t1_t2} != {expected_t1_t2}"
    assert verified_mdr_disc == expected_mdr, f"MDR mismatch: {verified_mdr_disc} != {expected_mdr}"
    assert verified_reversals == expected_rev, f"Reversal mismatch: {verified_reversals} != {expected_rev}"

    print("=" * 78)
    print(f"Synthetic Payment Data Generation Summary (seed={seed}, elapsed={elapsed_sec:.2f}s)")
    print(f"Output directory: {output_dir}")
    print("=" * 78)
    for s in batch_stats:
        print(
            f"[{s['batch']}] "
            f"merchants={s['merchants']:,}, "
            f"orders={s['payment_orders']:,}, "
            f"captures={s['gateway_captures']:,}, "
            f"settlements={s['bank_settlements']:,}"
        )
        print(
            f"    Edge cases -> dup_callbacks={s['dup_callbacks']:,}, "
            f"t1_t2_delayed={s['t1_t2_delayed']:,}, "
            f"mdr_discrepancies={s['mdr_discrepancies']:,}, "
            f"reversals={s['reversals']:,}"
        )

    print("-" * 78)
    print(f"Total unique merchants       : {len(merchant_ids):,}")
    print(f"Total unique payment_orders  : {len(order_ids):,} (CDC rows written: {total_orders_rows:,})")
    print(f"Total gateway_captures rows  : {total_captures_rows:,}")
    print(f"Total bank_settlements rows  : {total_settlements_rows:,}")
    print("-" * 78)
    print("Verified Edge Cases Across All Batches (disk read-back):")
    print(f"  1. Duplicate gateway_txn_id callbacks : {verified_dup_txns:,}")
    print(f"  2. T+1 / T+2 delayed settlements      : {verified_t1_t2:,}")
    print(f"  3. MDR fee discrepancy rows           : {verified_mdr_disc:,}")
    print(f"  4. Post-settlement reversals          : {verified_reversals:,}")
    print("=" * 78)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    start = time.perf_counter()
    batch_stats = generate_all_batches(
        num_merchants=args.num_merchants,
        initial_orders=args.initial_orders,
        incremental_orders=args.incremental_orders,
        seed=args.seed,
        output_dir=args.output_dir,
        clean=not args.no_clean,
    )
    elapsed = time.perf_counter() - start
    verify_and_print_summary(batch_stats, args.output_dir, args.seed, elapsed)


if __name__ == "__main__":
    main()
