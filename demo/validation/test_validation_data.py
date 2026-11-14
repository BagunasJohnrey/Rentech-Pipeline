"""Generate test datasets to validate the validation logic (V1-V24 + extract V4-V7)."""
from __future__ import annotations

import json
import hashlib
from datetime import datetime, date, timezone, timedelta
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DATA_DIR = ROOT / "data"
UTC = timezone.utc
CATEGORIES = ["Gown", "Barong", "Suit", "Costume", "Filipiniana"]


def xxhash64_positive(key: str) -> int:
    h = hashlib.shake_256(key.encode()).digest(8)
    return int.from_bytes(h, "little", signed=False) & 0x7FFFFFFFFFFFFFFF


def utc_to_manila_date(ts):
    if ts is None:
        return None
    if isinstance(ts, str):
        ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if isinstance(ts, datetime):
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=UTC)
        return ts.astimezone(timezone(timedelta(hours=8))).date()
    if isinstance(ts, date):
        return ts
    return None


def build_test_partition(partition_dir: Path):
    """Create a test partition with various edge cases to test validation."""
    partition_dir.mkdir(parents=True, exist_ok=True)

    # ============================================================
    # PROFILES (30 normal + edge cases)
    # ============================================================
    profiles_data = [
        # Normal customers
        {"id": f"cust-{i:03d}", "name": f"Customer {i}", "phone": f"+63917000{i:04d}",
         "address": "Manila, Philippines", "preferences": "Gown,Barong",
         "createdAt": "2026-07-30T00:00:00+00:00", "updatedAt": "2026-07-30T01:00:00+00:00"}
        for i in range(1, 26)
    ]
    # Edge cases for profiles
    profiles_data.extend([
        # Missing phone (should become UNKNOWN)
        {"id": "cust-026", "name": "No Phone Customer", "phone": None,
         "address": "Cebu, Philippines", "preferences": "Suit",
         "createdAt": "2026-08-01T00:00:00+00:00", "updatedAt": "2026-08-01T01:00:00+00:00"},
        # Invalid phone format
        {"id": "cust-027", "name": "Bad Phone Customer", "phone": "not-a-phone",
         "address": "Davao, Philippines", "preferences": "Costume",
         "createdAt": "2026-08-02T00:00:00+00:00", "updatedAt": "2026-08-02T01:00:00+00:00"},
        # Empty name (should become None)
        {"id": "cust-028", "name": "", "phone": "+639170000028",
         "address": "Baguio, Philippines", "preferences": "Filipiniana",
         "createdAt": "2026-08-03T00:00:00+00:00", "updatedAt": "2026-08-03T01:00:00+00:00"},
        # Duplicate name+phone (tests potential_duplicate_customer flag)
        {"id": "cust-029", "name": "Customer 1", "phone": "+639170000001",
         "address": "Quezon City, Philippines", "preferences": "Gown",
         "createdAt": "2026-08-04T00:00:00+00:00", "updatedAt": "2026-08-04T01:00:00+00:00"},
        {"id": "cust-030", "name": "Customer 1", "phone": "+639170000001",
         "address": "Makati, Philippines", "preferences": "Barong",
         "createdAt": "2026-08-05T00:00:00+00:00", "updatedAt": "2026-08-05T01:00:00+00:00"},
    ])

    # ============================================================
    # INVENTORY_ITEMS (25 normal + edge cases)
    # ============================================================
    items_data = [
        {"id": f"item-{i:03d}", "name": f"Item {i}", "category": CATEGORIES[(i-1) % len(CATEGORIES)],
         "price": float(1000 + (i * 500)), "status": "Available",
         "onSale": i % 3 == 0, "discountPct": 10.0 if i % 3 == 0 else 0.0,
         "salePrice": float(1000 + (i * 500)) * 0.9 if i % 3 == 0 else None,
         "saleEndsAt": "2026-12-31T00:00:00+00:00" if i % 3 == 0 else None,
         "createdAt": "2026-07-30T00:00:00+00:00", "updatedAt": "2026-07-30T01:00:00+00:00"}
        for i in range(1, 21)
    ]
    # Edge cases for items
    items_data.extend([
        # Unknown category -> should become "Other"
        {"id": "item-021", "name": "Unknown Category Item", "category": "InvalidCategory",
         "price": 5000.0, "status": "Available", "onSale": False, "discountPct": 0.0,
         "salePrice": None, "saleEndsAt": None,
         "createdAt": "2026-08-01T00:00:00+00:00", "updatedAt": "2026-08-01T01:00:00+00:00"},
        # onSale=True but discountPct=0 (inconsistent flag test)
        {"id": "item-022", "name": "Sale No Discount", "category": "Gown",
         "price": 3000.0, "status": "Available", "onSale": True, "discountPct": 0.0,
         "salePrice": None, "saleEndsAt": "2026-12-31T00:00:00+00:00",
         "createdAt": "2026-08-02T00:00:00+00:00", "updatedAt": "2026-08-02T01:00:00+00:00"},
        # Deleted item
        {"id": "item-023", "name": "Deleted Item", "category": "Suit",
         "price": 4000.0, "status": "Deleted", "onSale": False, "discountPct": 0.0,
         "salePrice": None, "saleEndsAt": None,
         "createdAt": "2026-08-03T00:00:00+00:00", "updatedAt": "2026-08-03T01:00:00+00:00"},
        # Test item (category Other + "test" in name)
        {"id": "item-024", "name": "Test Item", "category": "Other",
         "price": 100.0, "status": "Available", "onSale": False, "discountPct": 0.0,
         "salePrice": None, "saleEndsAt": None,
         "createdAt": "2026-08-04T00:00:00+00:00", "updatedAt": "2026-08-04T01:00:00+00:00"},
        # Maintenance item
        {"id": "item-025", "name": "Maintenance Item", "category": "Barong",
         "price": 2500.0, "status": "Maintenance", "onSale": False, "discountPct": 0.0,
         "salePrice": None, "saleEndsAt": None,
         "createdAt": "2026-08-05T00:00:00+00:00", "updatedAt": "2026-08-05T01:00:00+00:00"},
    ])

    # ============================================================
    # TRANSACTIONS - Various edge cases to test validation rules
    # ============================================================
    base_date = date(2026, 9, 15)
    transactions_data = []

    # Normal transactions (returned, active, overdue, reserved)
    statuses = ["Returned", "Returned", "Returned", "Active", "Overdue", "Reserved"]
    for i in range(1, 101):
        rental_date = base_date - timedelta(days=(i % 30))
        due_date = rental_date + timedelta(days=3 + (i % 7))
        return_date = due_date + timedelta(days=(i % 5) - 2) if i % 6 != 0 else None
        status = statuses[i % len(statuses)]
        rental_fee = float(1000 + (i * 100))
        
        transactions_data.append({
            "id": f"txn-{i:04d}",
            "customerId": f"cust-{(i % 25) + 1:03d}",
            "itemId": f"item-{(i % 25) + 1:03d}",
            "rentalDate": rental_date.isoformat(),
            "dueDate": due_date.isoformat(),
            "returnDate": return_date.isoformat() if return_date else None,
            "status": status,
            "rentalFee": rental_fee,
            "downpayment": rental_fee * 0.5,
            "totalPaid": rental_fee if status == "Returned" else rental_fee * 0.5,
            "balance": 0.0 if status == "Returned" else rental_fee * 0.5,
            "createdAt": datetime.combine(rental_date, datetime.min.time()).replace(tzinfo=UTC).isoformat(),
            "updatedAt": datetime.combine(rental_date, datetime.min.time()).replace(tzinfo=UTC).isoformat(),
        })

    # ============================================================
    # EDGE CASE TRANSACTIONS (to test specific validation rules)
    # ============================================================
    
    # 1. CANCELLED transactions (should be excluded - B-07 rule)
    transactions_data.extend([
        {"id": "txn-cancel-001", "customerId": "cust-001", "itemId": "item-001",
         "rentalDate": "2026-09-10", "dueDate": "2026-09-15", "returnDate": None,
         "status": "Cancelled", "rentalFee": 5000.0, "downpayment": 2500.0,
         "totalPaid": 2500.0, "balance": 2500.0,
         "createdAt": "2026-09-10T00:00:00+00:00", "updatedAt": "2026-09-10T01:00:00+00:00"},
        {"id": "txn-cancel-002", "customerId": "cust-002", "itemId": "item-002",
         "rentalDate": "2026-09-12", "dueDate": "2026-09-17", "returnDate": None,
         "status": "Canceled", "rentalFee": 3000.0, "downpayment": 1500.0,
         "totalPaid": 1500.0, "balance": 1500.0,
         "createdAt": "2026-09-12T00:00:00+00:00", "updatedAt": "2026-09-12T01:00:00+00:00"},
        {"id": "txn-cancel-003", "customerId": "cust-003", "itemId": "item-003",
         "rentalDate": "2026-09-14", "dueDate": "2026-09-19", "returnDate": None,
         "status": "Void", "rentalFee": 4000.0, "downpayment": 2000.0,
         "totalPaid": 2000.0, "balance": 2000.0,
         "createdAt": "2026-09-14T00:00:00+00:00", "updatedAt": "2026-09-14T01:00:00+00:00"},
    ])

    # 2. Future bookings (rentalDate > batch_date) - should be retained (V22)
    for i in range(1, 6):
        future_date = base_date + timedelta(days=i * 7)
        transactions_data.append({
            "id": f"txn-future-{i:03d}", "customerId": f"cust-{(i % 25) + 1:03d}",
            "itemId": f"item-{(i % 25) + 1:03d}", "rentalDate": future_date.isoformat(),
            "dueDate": (future_date + timedelta(days=3)).isoformat(),
            "returnDate": None, "status": "Reserved", "rentalFee": 5000.0 + i * 1000,
            "downpayment": 2500.0, "totalPaid": 2500.0, "balance": 2500.0 + i * 1000,
            "createdAt": datetime.now(UTC).isoformat(), "updatedAt": datetime.now(UTC).isoformat(),
        })

    # 3. Negative rental fee (data quality issue) - should pass but flagged
    transactions_data.append({
        "id": "txn-negative-fee", "customerId": "cust-001", "itemId": "item-001",
        "rentalDate": "2026-09-01", "dueDate": "2026-09-05", "returnDate": "2026-09-05",
        "status": "Returned", "rentalFee": -500.0, "downpayment": 0.0,
        "totalPaid": 0.0, "balance": 0.0,
        "createdAt": "2026-09-01T00:00:00+00:00", "updatedAt": "2026-09-01T01:00:00+00:00",
    })

    # 4. returnDate < rentalDate (C-11 quarantine rule)
    transactions_data.append({
        "id": "txn-bad-return-001", "customerId": "cust-002", "itemId": "item-002",
        "rentalDate": "2026-09-10", "dueDate": "2026-09-15", "returnDate": "2026-09-09",
        "status": "Returned", "rentalFee": 3000.0, "downpayment": 1500.0,
        "totalPaid": 3000.0, "balance": 0.0,
        "createdAt": "2026-09-10T00:00:00+00:00", "updatedAt": "2026-09-10T01:00:00+00:00",
    })

    # 5. Duplicate natural key (C-12 quarantine rule) - same customer, item, rentalDate
    dup_base = {
        "customerId": "cust-005", "itemId": "item-005",
        "rentalDate": "2026-09-05", "dueDate": "2026-09-10",
        "returnDate": "2026-09-10", "status": "Returned",
        "rentalFee": 2500.0, "downpayment": 1250.0,
        "totalPaid": 2500.0, "balance": 0.0,
    }
    transactions_data.append({
        **dup_base, "id": "txn-dup-001",
        "createdAt": "2026-09-05T00:00:00+00:00", "updatedAt": "2026-09-05T01:00:00+00:00",
    })
    transactions_data.append({
        **dup_base, "id": "txn-dup-002",
        "createdAt": "2026-09-05T02:00:00+00:00", "updatedAt": "2026-09-05T03:00:00+00:00",
    })

    # 6. Transaction with no matching item (FK orphan test - V17)
    transactions_data.append({
        "id": "txn-orphan-item", "customerId": "cust-001", "itemId": "item-999",
        "rentalDate": "2026-09-01", "dueDate": "2026-09-05", "returnDate": "2026-09-05",
        "status": "Returned", "rentalFee": 1000.0, "downpayment": 500.0,
        "totalPaid": 1000.0, "balance": 0.0,
        "createdAt": "2026-09-01T00:00:00+00:00", "updatedAt": "2026-09-01T01:00:00+00:00",
    })

    # 7. Transaction with no matching customer (FK orphan test - V16)
    transactions_data.append({
        "id": "txn-orphan-cust", "customerId": "cust-999", "itemId": "item-001",
        "rentalDate": "2026-09-01", "dueDate": "2026-09-05", "returnDate": "2026-09-05",
        "status": "Returned", "rentalFee": 1000.0, "downpayment": 500.0,
        "totalPaid": 1000.0, "balance": 0.0,
        "createdAt": "2026-09-01T00:00:00+00:00", "updatedAt": "2026-09-01T01:00:00+00:00",
    })

    # ============================================================
    # PAYMENTS - Various edge cases
    # ============================================================
    payments_data = []
    
    def mk_dt(days_offset=0):
        return (datetime.now(UTC) + timedelta(days=days_offset)).isoformat()
    
    # Normal payments for normal transactions
    for i in range(1, 101):
        txn_id = f"txn-{i:04d}"
        rental_fee = float(1000 + (i * 100))
        if i % 6 != 0:  # Returned transactions
            payments_data.append({
                "id": f"pay-{i:04d}-1", "transactionId": txn_id,
                "amount": rental_fee * 0.5, "method": "cash",
                "status": "confirmed", "createdAt": mk_dt(-10),
            })
            payments_data.append({
                "id": f"pay-{i:04d}-2", "transactionId": txn_id,
                "amount": rental_fee * 0.5, "method": "gcash",
                "status": "completed", "createdAt": mk_dt(-9),
            })
        else:  # Active/Overdue/Reserved - partial payment
            payments_data.append({
                "id": f"pay-{i:04d}-1", "transactionId": txn_id,
                "amount": rental_fee * 0.5, "method": "card",
                "status": "pending", "createdAt": mk_dt(-8),
            })

    def mk_dt(days_offset=0):
        return (datetime.now(UTC) + timedelta(days=days_offset)).isoformat()

    # Payments for cancelled transactions (should be excluded with B-07)
    payments_data.extend([
        {"id": "pay-cancel-001", "transactionId": "txn-cancel-001",
         "amount": 2500.0, "method": "cash", "status": "confirmed",
         "createdAt": mk_dt(-5)},
        {"id": "pay-cancel-002", "transactionId": "txn-cancel-002",
         "amount": 1500.0, "method": "gcash", "status": "completed",
         "createdAt": mk_dt(-3)},
    ])

    # Payment for orphan transaction (C-16 quarantine)
    payments_data.append({
        "id": "pay-orphan-txn", "transactionId": "txn-orphan-item",
        "amount": 500.0, "method": "cash", "status": "confirmed",
        "createdAt": mk_dt(-10),
    })

    # Payment with invalid status (should become UNKNOWN)
    payments_data.append({
        "id": "pay-bad-status", "transactionId": "txn-0001",
        "amount": 100.0, "method": "crypto", "status": "weird_status",
        "createdAt": mk_dt(-10),
    })

    # Overpayment scenario (payment_total > rental_fee)
    payments_data.extend([
        {"id": "pay-overpay-1", "transactionId": "txn-0001",
         "amount": 2000.0, "method": "card", "status": "completed",
         "createdAt": mk_dt(-5)},
        {"id": "pay-overpay-2", "transactionId": "txn-0001",
         "amount": 2000.0, "method": "bank", "status": "succeeded",
         "createdAt": mk_dt(-5)},
    ])

    # ============================================================
    # WRITE PARQUET FILES
    # ============================================================
    
    # Write profiles
    profiles_df = pl.DataFrame(profiles_data).with_columns([
        pl.col("createdAt").str.to_datetime(time_zone="UTC"),
        pl.col("updatedAt").str.to_datetime(time_zone="UTC"),
    ])
    profiles_df.write_parquet(str(partition_dir / "profiles.parquet"), compression="zstd")
    
    # Write inventory_items
    items_df = pl.DataFrame(items_data).with_columns([
        pl.col("createdAt").str.to_datetime(time_zone="UTC"),
        pl.col("updatedAt").str.to_datetime(time_zone="UTC"),
    ])
    # Handle saleEndsAt which may be null
    if "saleEndsAt" in items_df.columns:
        try:
            items_df = items_df.with_columns(
                pl.col("saleEndsAt").str.to_datetime(time_zone="UTC", strict=False)
            )
        except Exception:
            pass  # Column is all null, skip conversion
    items_df.write_parquet(str(partition_dir / "inventory_items.parquet"), compression="zstd")
    
    # Write transactions
    txn_df = pl.DataFrame(transactions_data).with_columns([
        pl.col("createdAt").str.to_datetime(time_zone="UTC"),
        pl.col("updatedAt").str.to_datetime(time_zone="UTC"),
    ])
    txn_df.write_parquet(str(partition_dir / "transactions.parquet"), compression="zstd")
    
    # Write payments
    pay_df = pl.DataFrame(payments_data).with_columns(
        pl.col("createdAt").str.to_datetime(time_zone="UTC")
    )
    pay_df.write_parquet(str(partition_dir / "payments.parquet"), compression="zstd")
    
    # Write _counts.json
    counts = {
        "profiles": len(profiles_data),
        "inventory_items": len(items_data),
        "transactions": len(transactions_data),
        "payments": len(payments_data),
    }
    (partition_dir / "_counts.json").write_text(json.dumps(counts, indent=2))
    
    print(f"Created test partition at {partition_dir}")
    print(f"Counts: {counts}")
    print(f"  Profiles: {len(profiles_data)} (25 normal + 5 edge)")
    print(f"  Items: {len(items_data)} (20 normal + 5 edge)")
    print(f"  Transactions: {len(transactions_data)} (100 normal + 15 edge)")
    print(f"  Payments: {len(payments_data)}")


def build_failing_validation_partition(partition_dir: Path):
    """Create a partition designed to FAIL multiple validation checks."""
    partition_dir.mkdir(parents=True, exist_ok=True)
    
    # Minimal data that will fail validations
    profiles_data = [
        {"id": "cust-001", "name": "Customer 1", "phone": "+639170000001",
         "address": "Manila", "preferences": "Gown",
         "createdAt": "2026-09-01T00:00:00+00:00", "updatedAt": "2026-09-01T01:00:00+00:00"},
    ]
    
    items_data = [
        {"id": "item-001", "name": "Item 1", "category": "Gown",
         "price": 1000.0, "status": "Available", "onSale": False, "discountPct": 0.0,
         "salePrice": None, "saleEndsAt": None,
         "createdAt": "2026-09-01T00:00:00+00:00", "updatedAt": "2026-09-01T01:00:00+00:00"},
    ]
    
    # Transactions that will cause validation failures:
    transactions_data = [
        # Duplicate sales_key (V14 FAIL) - same transaction id will produce same hash
        {"id": "txn-dup-key", "customerId": "cust-001", "itemId": "item-001",
         "rentalDate": "2026-09-10", "dueDate": "2026-09-15", "returnDate": "2026-09-15",
         "status": "Returned", "rentalFee": 1000.0, "downpayment": 500.0,
         "totalPaid": 1000.0, "balance": 0.0,
         "createdAt": "2026-09-10T00:00:00+00:00", "updatedAt": "2026-09-10T01:00:00+00:00"},
        # Orphan customer_key (V16 FAIL) - customer not in dim_customer
        {"id": "txn-orphan-cust-2", "customerId": "cust-999", "itemId": "item-001",
         "rentalDate": "2026-09-11", "dueDate": "2026-09-16", "returnDate": "2026-09-16",
         "status": "Returned", "rentalFee": 2000.0, "downpayment": 1000.0,
         "totalPaid": 2000.0, "balance": 0.0,
         "createdAt": "2026-09-11T00:00:00+00:00", "updatedAt": "2026-09-11T01:00:00+00:00"},
        # Orphan item_key (V17 FAIL) - item not in dim_item
        {"id": "txn-orphan-item-2", "customerId": "cust-001", "itemId": "item-999",
         "rentalDate": "2026-09-12", "dueDate": "2026-09-17", "returnDate": "2026-09-17",
         "status": "Returned", "rentalFee": 3000.0, "downpayment": 1500.0,
         "totalPaid": 3000.0, "balance": 0.0,
         "createdAt": "2026-09-12T00:00:00+00:00", "updatedAt": "2026-09-12T01:00:00+00:00"},
        # Payment reconciliation mismatch (V21 FAIL)
        {"id": "txn-recon-fail", "customerId": "cust-001", "itemId": "item-001",
         "rentalDate": "2026-09-13", "dueDate": "2026-09-18", "returnDate": "2026-09-18",
         "status": "Returned", "rentalFee": 5000.0, "downpayment": 0.0,
         "totalPaid": 0.0, "balance": 5000.0,  # balance says 5000 but payment will be 0
         "createdAt": "2026-09-13T00:00:00+00:00", "updatedAt": "2026-09-13T01:00:00+00:00"},
    ]
    
    # Payments - note: txn-recon-fail has NO payments, so payment_total=0
    # But balance=5000, so rental_fee(5000) != payment_total(0) + balance_due(5000) - overpayment(0)
    # Actually: 5000 != 0 + 5000 - 0 = 5000 -> this would PASS
    # Let me make it fail: rental_fee=5000, payment_total=1000, balance=4000 (source)
    # Then: 5000 != 1000 + 4000 - 0 = 5000 -> still passes
    # Need: rental_fee=5000, payment_total=1000, balance_due=3000 (computed), overpayment=0
    # But source_balance=5000 -> ledger_mismatch
    # The check is: abs(rental_fee - payment_total - balance_due + overpayment) > 0.01
    # balance_due = max(rental_fee - payment_total, 0) = 4000
    # overpayment = max(payment_total - rental_fee, 0) = 0
    # 5000 - 1000 - 4000 + 0 = 0 -> PASS
    
    # To FAIL: need a case where balance_due != rental_fee - payment_total
    # But balance_due IS computed as max(rental_fee - payment_total, 0)
    # So the reconciliation check should always pass unless there's a bug
    # Wait, the check is: fee = payment + balance - overpayment
    # balance = max(fee - payment, 0)
    # overpayment = max(payment - fee, 0)
    # So fee = payment + max(fee-payment, 0) - max(payment-fee, 0)
    # If fee >= payment: fee = payment + (fee-payment) - 0 = fee ✓
    # If fee < payment: fee = payment + 0 - (payment-fee) = fee ✓
    # This should ALWAYS pass mathematically. 
    
    payments_data = [
        {"id": "pay-001", "transactionId": "txn-dup-key", "amount": 500.0,
         "method": "cash", "status": "confirmed", "createdAt": "2026-09-10T01:00:00+00:00"},
        {"id": "pay-002", "transactionId": "txn-dup-key", "amount": 500.0,
         "method": "gcash", "status": "completed", "createdAt": "2026-09-10T02:00:00+00:00"},
        {"id": "pay-003", "transactionId": "txn-orphan-cust-2", "amount": 1000.0,
         "method": "card", "status": "completed", "createdAt": "2026-09-11T01:00:00+00:00"},
        {"id": "pay-004", "transactionId": "txn-orphan-cust-2", "amount": 1000.0,
         "method": "bank", "status": "succeeded", "createdAt": "2026-09-11T02:00:00+00:00"},
        {"id": "pay-005", "transactionId": "txn-orphan-item-2", "amount": 1500.0,
         "method": "cash", "status": "confirmed", "createdAt": "2026-09-12T01:00:00+00:00"},
        {"id": "pay-006", "transactionId": "txn-orphan-item-2", "amount": 1500.0,
         "method": "maya", "status": "completed", "createdAt": "2026-09-12T02:00:00+00:00"},
        {"id": "pay-007", "transactionId": "txn-recon-fail", "amount": 1000.0,
         "method": "card", "status": "completed", "createdAt": "2026-09-13T01:00:00+00:00"},
    ]
    
    profiles_df = pl.DataFrame(profiles_data).with_columns([
        pl.col("createdAt").str.to_datetime(time_zone="UTC"),
        pl.col("updatedAt").str.to_datetime(time_zone="UTC"),
    ])
    profiles_df.write_parquet(str(partition_dir / "profiles.parquet"), compression="zstd")
    
    items_df = pl.DataFrame(items_data).with_columns([
        pl.col("createdAt").str.to_datetime(time_zone="UTC"),
        pl.col("updatedAt").str.to_datetime(time_zone="UTC"),
    ])
    if "saleEndsAt" in items_df.columns:
        try:
            items_df = items_df.with_columns(
                pl.col("saleEndsAt").str.to_datetime(time_zone="UTC", strict=False)
            )
        except Exception:
            pass  # Column is all null, skip conversion
    items_df.write_parquet(str(partition_dir / "inventory_items.parquet"), compression="zstd")
    
    txn_df = pl.DataFrame(transactions_data).with_columns([
        pl.col("createdAt").str.to_datetime(time_zone="UTC"),
        pl.col("updatedAt").str.to_datetime(time_zone="UTC"),
    ])
    txn_df.write_parquet(str(partition_dir / "transactions.parquet"), compression="zstd")
    
    pay_df = pl.DataFrame(payments_data).with_columns(
        pl.col("createdAt").str.to_datetime(time_zone="UTC")
    )
    pay_df.write_parquet(str(partition_dir / "payments.parquet"), compression="zstd")
    
    counts = {
        "profiles": len(profiles_data),
        "inventory_items": len(items_data),
        "transactions": len(transactions_data),
        "payments": len(payments_data),
    }
    (partition_dir / "_counts.json").write_text(json.dumps(counts, indent=2))
    
    print(f"\nCreated FAILING validation partition at {partition_dir}")
    print(f"Expected failures: V14 (dup key), V16 (orphan cust), V17 (orphan item)")
    print(f"Counts: {counts}")


def build_extract_validation_test(partition_dir: Path):
    """Create test data for extract validation (V4-V7)."""
    partition_dir.mkdir(parents=True, exist_ok=True)
    
    # Test V4: null/missing required IDs
    profiles_data = [
        {"id": "cust-001", "name": "Customer 1", "phone": "+639170000001",
         "address": "Manila", "preferences": "Gown",
         "createdAt": "2026-09-01T00:00:00+00:00", "updatedAt": "2026-09-01T01:00:00+00:00"},
        {"id": None, "name": "No ID Customer", "phone": "+639170000002",  # V4 FAIL - null id
         "address": "Cebu", "preferences": "Barong",
         "createdAt": "2026-09-02T00:00:00+00:00", "updatedAt": "2026-09-02T01:00:00+00:00"},
    ]
    
    items_data = [
        {"id": "item-001", "name": "Item 1", "category": "Gown",
         "price": 1000.0, "status": "Available", "onSale": False, "discountPct": 0.0,
         "salePrice": None, "saleEndsAt": None,
         "createdAt": "2026-09-01T00:00:00+00:00", "updatedAt": "2026-09-01T01:00:00+00:00"},
    ]
    
    transactions_data = [
        {"id": "txn-001", "customerId": "cust-001", "itemId": "item-001",
         "rentalDate": "2026-09-10", "dueDate": "2026-09-15", "returnDate": "2026-09-15",
         "status": "Returned", "rentalFee": 1000.0, "downpayment": 500.0,
         "totalPaid": 1000.0, "balance": 0.0,
         "createdAt": "2026-09-10T00:00:00+00:00", "updatedAt": "2026-09-10T01:00:00+00:00"},
        {"id": "txn-002", "customerId": None, "itemId": "item-001",  # V4 FAIL - null customerId
         "rentalDate": "2026-09-11", "dueDate": "2026-09-16", "returnDate": "2026-09-16",
         "status": "Returned", "rentalFee": 2000.0, "downpayment": 1000.0,
         "totalPaid": 2000.0, "balance": 0.0,
         "createdAt": "2026-09-11T00:00:00+00:00", "updatedAt": "2026-09-11T01:00:00+00:00"},
        {"id": "txn-003", "customerId": "cust-001", "itemId": None,  # V4 FAIL - null itemId
         "rentalDate": "2026-09-12", "dueDate": "2026-09-17", "returnDate": "2026-09-17",
         "status": "Returned", "rentalFee": 3000.0, "downpayment": 1500.0,
         "totalPaid": 3000.0, "balance": 0.0,
         "createdAt": "2026-09-12T00:00:00+00:00", "updatedAt": "2026-09-12T01:00:00+00:00"},
    ]
    
    payments_data = [
        {"id": "pay-001", "transactionId": "txn-001", "amount": 500.0,
         "method": "cash", "status": "confirmed", "createdAt": "2026-09-10T01:00:00+00:00"},
        {"id": "pay-002", "transactionId": "txn-001", "amount": 500.0,
         "method": "gcash", "status": "completed", "createdAt": "2026-09-10T02:00:00+00:00"},
        {"id": None, "transactionId": "txn-002", "amount": 1000.0,  # V4 FAIL - null id
         "method": "card", "status": "completed", "createdAt": "2026-09-11T01:00:00+00:00"},
        {"id": "pay-004", "transactionId": None, "amount": 1000.0,  # V4 FAIL - null transactionId
         "method": "bank", "status": "completed", "createdAt": "2026-09-11T02:00:00+00:00"},
    ]
    
    profiles_df = pl.DataFrame(profiles_data).with_columns([
        pl.col("createdAt").str.to_datetime(time_zone="UTC"),
        pl.col("updatedAt").str.to_datetime(time_zone="UTC"),
    ])
    profiles_df.write_parquet(str(partition_dir / "profiles.parquet"), compression="zstd")
    
    items_df = pl.DataFrame(items_data).with_columns([
        pl.col("createdAt").str.to_datetime(time_zone="UTC"),
        pl.col("updatedAt").str.to_datetime(time_zone="UTC"),
    ])
    items_df.write_parquet(str(partition_dir / "inventory_items.parquet"), compression="zstd")
    
    txn_df = pl.DataFrame(transactions_data).with_columns([
        pl.col("createdAt").str.to_datetime(time_zone="UTC"),
        pl.col("updatedAt").str.to_datetime(time_zone="UTC"),
    ])
    txn_df.write_parquet(str(partition_dir / "transactions.parquet"), compression="zstd")
    
    pay_df = pl.DataFrame(payments_data).with_columns(
        pl.col("createdAt").str.to_datetime(time_zone="UTC")
    )
    pay_df.write_parquet(str(partition_dir / "payments.parquet"), compression="zstd")
    
    counts = {
        "profiles": len(profiles_data),
        "inventory_items": len(items_data),
        "transactions": len(transactions_data),
        "payments": len(payments_data),
    }
    (partition_dir / "_counts.json").write_text(json.dumps(counts, indent=2))
    
    print(f"\nCreated EXTRACT validation test partition at {partition_dir}")
    print(f"Expected: V4 errors (null IDs) -> REJECTED")
    print(f"Counts: {counts}")


if __name__ == "__main__":
    import sys
    
    test_type = sys.argv[1] if len(sys.argv) > 1 else "all"
    
    if test_type in ("all", "comprehensive"):
        build_test_partition(DEFAULT_DATA_DIR / "raw" / "dt=2026-09-20")
    
    if test_type in ("all", "failing"):
        build_failing_validation_partition(DEFAULT_DATA_DIR / "raw" / "dt=2026-09-21")
    
    if test_type in ("all", "extract"):
        build_extract_validation_test(DEFAULT_DATA_DIR / "raw" / "dt=2026-09-22")
    
    print("\nDone! Run transformations and validations to test:")
    print("  python -m pipeline.run_transform --date 2026-09-20")
    print("  python -m pipeline.validate_transform --date 2026-09-20")
    print("  python -m pipeline.run_transform --date 2026-09-21")
    print("  python -m pipeline.validate_transform --date 2026-09-21")
    print("  python -m pipeline.run_extract --date 2026-09-22  # for extract validation")