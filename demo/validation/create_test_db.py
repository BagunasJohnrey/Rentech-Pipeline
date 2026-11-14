#!/usr/bin/env python
"""
Create a dummy SQLite database with sample data for validation/transformation testing.
Mirrors the Supabase/PostgreSQL schema used by the pipeline.
"""
import sqlite3
import json
from datetime import datetime, date, timezone, timedelta
from pathlib import Path
import random

ROOT = Path(__file__).resolve().parents[2]
DB_PATH = ROOT / "data" / "test_rentech.db"

SCHEMA_SQL = """
-- Enable foreign keys
PRAGMA foreign_keys = ON;

-- profiles (customers)
CREATE TABLE IF NOT EXISTS profiles (
    id TEXT PRIMARY KEY,
    name TEXT,
    phone TEXT,
    address TEXT,
    preferences TEXT,  -- JSON array or comma-separated
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- inventory_items
CREATE TABLE IF NOT EXISTS inventory_items (
    id TEXT PRIMARY KEY,
    name TEXT,
    category TEXT,
    price REAL,
    status TEXT,
    on_sale BOOLEAN DEFAULT FALSE,
    discount_pct REAL DEFAULT 0.0,
    sale_price REAL,
    sale_ends_at TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- transactions
CREATE TABLE IF NOT EXISTS transactions (
    id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL REFERENCES profiles(id),
    item_id TEXT NOT NULL REFERENCES inventory_items(id),
    rental_date DATE,
    due_date DATE,
    return_date DATE,
    status TEXT,
    rental_fee REAL,
    downpayment REAL,
    total_paid REAL,
    balance REAL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- payments
CREATE TABLE IF NOT EXISTS payments (
    id TEXT PRIMARY KEY,
    transaction_id TEXT NOT NULL REFERENCES transactions(id),
    amount REAL,
    method TEXT,
    status TEXT,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- Indexes for performance
CREATE INDEX IF NOT EXISTS idx_transactions_customer ON transactions(customer_id);
CREATE INDEX IF NOT EXISTS idx_transactions_item ON transactions(item_id);
CREATE INDEX IF NOT EXISTS idx_transactions_rental_date ON transactions(rental_date);
CREATE INDEX IF NOT EXISTS idx_payments_transaction ON payments(transaction_id);
CREATE INDEX IF NOT EXISTS idx_payments_created ON payments(created_at);
"""

CATEGORIES = ["Gown", "Barong", "Suit", "Costume", "Filipiniana"]
STATUSES = ["Returned", "Active", "Overdue", "Reserved", "Cancelled"]
PAYMENT_STATUSES = ["confirmed", "completed", "pending", "failed", "refunded"]
PAYMENT_METHODS = ["cash", "gcash", "maya", "card", "bank_transfer"]
ITEM_STATUSES = ["Available", "Rented", "Maintenance", "Deleted"]


def get_connection():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_db():
    """Initialize database schema."""
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = get_connection()
    conn.executescript(SCHEMA_SQL)
    conn.commit()
    conn.close()
    print(f"Database initialized at {DB_PATH}")


def seed_profiles(conn, count=30):
    """Seed profile data."""
    cursor = conn.cursor()
    for i in range(1, count + 1):
        cursor.execute("""
            INSERT OR REPLACE INTO profiles (id, name, phone, address, preferences, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (
            f"cust-{i:03d}",
            f"Customer {i}",
            f"+63917000{i:04d}",
            random.choice(["Manila", "Cebu", "Davao", "Baguio", "Quezon City", "Makati"]) + ", Philippines",
            json.dumps(random.sample(CATEGORIES, k=random.randint(0, 3))),
            f"2026-07-{random.randint(1, 28):02d}T00:00:00+00:00",
            f"2026-07-{random.randint(1, 28):02d}T01:00:00+00:00",
        ))
    conn.commit()
    print(f"Seeded {count} profiles")


def seed_inventory_items(conn, count=25):
    """Seed inventory items."""
    cursor = conn.cursor()
    for i in range(1, count + 1):
        on_sale = random.random() < 0.3
        price = round(random.uniform(1000, 10000), 2)
        discount = round(random.uniform(5, 25), 1) if on_sale else 0.0
        sale_price = round(price * (1 - discount / 100), 2) if on_sale else None
        
        cursor.execute("""
            INSERT OR REPLACE INTO inventory_items 
            (id, name, category, price, status, on_sale, discount_pct, sale_price, sale_ends_at, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            f"item-{i:03d}",
            f"{random.choice(CATEGORIES)} #{i}",
            random.choice(CATEGORIES),
            price,
            random.choice(ITEM_STATUSES),
            on_sale,
            discount,
            sale_price,
            (datetime.now(timezone.utc) + timedelta(days=random.randint(30, 180))).isoformat() if on_sale else None,
            f"2026-07-{random.randint(1, 28):02d}T00:00:00+00:00",
            f"2026-07-{random.randint(1, 28):02d}T01:00:00+00:00",
        ))
    conn.commit()
    print(f"Seeded {count} inventory items")


def seed_transactions(conn, count=100):
    """Seed transaction data."""
    cursor = conn.cursor()
    
    # Get valid customer and item IDs
    customer_ids = [row[0] for row in cursor.execute("SELECT id FROM profiles").fetchall()]
    item_ids = [row[0] for row in cursor.execute("SELECT id FROM inventory_items").fetchall()]
    
    base_date = date(2026, 9, 15)
    
    # Disable FK temporarily for edge cases that intentionally violate them
    cursor.execute("PRAGMA foreign_keys = OFF")
    
    for i in range(1, count + 1):
        rental_date = base_date - timedelta(days=random.randint(0, 60))
        due_date = rental_date + timedelta(days=random.randint(1, 14))
        status = random.choice(STATUSES)
        
        return_date = None
        if status == "Returned":
            return_date = due_date + timedelta(days=random.randint(-3, 5))
        elif status in ["Active", "Overdue"]:
            return_date = None
        
        rental_fee = round(random.uniform(1000, 15000), 2)
        downpayment = round(rental_fee * random.uniform(0.3, 0.7), 2)
        total_paid = rental_fee if status == "Returned" else downpayment
        balance = max(rental_fee - total_paid, 0)
        
        cursor.execute("""
            INSERT OR REPLACE INTO transactions 
            (id, customer_id, item_id, rental_date, due_date, return_date, status, 
             rental_fee, downpayment, total_paid, balance, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            f"txn-{i:04d}",
            random.choice(customer_ids),
            random.choice(item_ids),
            rental_date.isoformat(),
            due_date.isoformat(),
            return_date.isoformat() if return_date else None,
            status,
            rental_fee,
            downpayment,
            total_paid,
            balance,
            datetime.combine(rental_date, datetime.min.time()).replace(tzinfo=timezone.utc).isoformat(),
            datetime.combine(rental_date, datetime.min.time()).replace(tzinfo=timezone.utc).isoformat(),
        ))
    
    # Add edge cases
    edge_cases = [
        # Cancelled transactions
        ("txn-cancel-001", "cust-001", "item-001", "2026-09-10", "2026-09-15", None, "Cancelled", 5000, 2500, 2500, 2500),
        ("txn-cancel-002", "cust-002", "item-002", "2026-09-12", "2026-09-17", None, "Void", 3000, 1500, 1500, 1500),
        # Future bookings
        ("txn-future-001", "cust-003", "item-003", "2026-09-25", "2026-09-28", None, "Reserved", 5000, 2500, 2500, 2500),
        ("txn-future-002", "cust-004", "item-004", "2026-10-01", "2026-10-05", None, "Reserved", 6000, 3000, 3000, 3000),
        # Negative fee (data quality issue)
        ("txn-negative-fee", "cust-001", "item-001", "2026-09-01", "2026-09-05", "2026-09-05", "Returned", -500, 0, 0, 0),
        # returnDate < rentalDate (C-11 quarantine)
        ("txn-bad-return-001", "cust-002", "item-002", "2026-09-10", "2026-09-15", "2026-09-09", "Returned", 3000, 1500, 3000, 0),
        # Duplicate natural key (C-12 quarantine)
        ("txn-dup-001", "cust-005", "item-005", "2026-09-05", "2026-09-10", "2026-09-10", "Returned", 2500, 1250, 2500, 0),
        ("txn-dup-002", "cust-005", "item-005", "2026-09-05", "2026-09-10", "2026-09-10", "Returned", 2500, 1250, 2500, 0),
        # Orphan item (not in inventory) - FK violation intentional
        ("txn-orphan-item", "cust-001", "item-999", "2026-09-01", "2026-09-05", "2026-09-05", "Returned", 1000, 500, 1000, 0),
        # Orphan customer (not in profiles) - FK violation intentional
        ("txn-orphan-cust", "cust-999", "item-001", "2026-09-01", "2026-09-05", "2026-09-05", "Returned", 1000, 500, 1000, 0),
    ]
    
    now = datetime.now(timezone.utc).isoformat()
    for case in edge_cases:
        cursor.execute("""
            INSERT OR REPLACE INTO transactions 
            (id, customer_id, item_id, rental_date, due_date, return_date, status, 
             rental_fee, downpayment, total_paid, balance, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (*case, now, now))
    
    # Re-enable FK
    cursor.execute("PRAGMA foreign_keys = ON")
    
    conn.commit()
    print(f"Seeded {count + len(edge_cases)} transactions")


def seed_payments(conn):
    """Seed payment data linked to transactions."""
    cursor = conn.cursor()
    
    # Get all transaction IDs
    txn_ids = [row[0] for row in cursor.execute("SELECT id FROM transactions").fetchall()]
    payment_id = 1
    
    for txn_id in txn_ids:
        # Get transaction details
        txn = cursor.execute("SELECT rental_fee, status FROM transactions WHERE id = ?", (txn_id,)).fetchone()
        if not txn:
            continue
        rental_fee, status = txn
        
        if status == "Returned":
            # Full payment - 2 payments
            cursor.execute("""
                INSERT OR REPLACE INTO payments (id, transaction_id, amount, method, status, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
            """, (
                f"pay-{payment_id:04d}", txn_id, round(rental_fee * 0.5, 2),
                random.choice(["cash", "gcash"]), "confirmed",
                (datetime.now(timezone.utc) - timedelta(days=random.randint(1, 30))).isoformat()
            ))
            payment_id += 1
            
            cursor.execute("""
                INSERT OR REPLACE INTO payments (id, transaction_id, amount, method, status, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
            """, (
                f"pay-{payment_id:04d}", txn_id, round(rental_fee * 0.5, 2),
                random.choice(["gcash", "maya", "card"]), "completed",
                (datetime.now(timezone.utc) - timedelta(days=random.randint(1, 30))).isoformat()
            ))
            payment_id += 1
            
        elif status in ["Cancelled", "Void"]:
            # Partial payment for cancelled
            cursor.execute("""
                INSERT OR REPLACE INTO payments (id, transaction_id, amount, method, status, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
            """, (
                f"pay-{payment_id:04d}", txn_id, round(rental_fee * 0.5, 2),
                "cash", "confirmed",
                (datetime.now(timezone.utc) - timedelta(days=random.randint(1, 30))).isoformat()
            ))
            payment_id += 1
            
        else:
            # Partial/downpayment only
            cursor.execute("""
                INSERT OR REPLACE INTO payments (id, transaction_id, amount, method, status, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
            """, (
                f"pay-{payment_id:04d}", txn_id, round(rental_fee * random.uniform(0.3, 0.5), 2),
                random.choice(PAYMENT_METHODS), "pending",
                (datetime.now(timezone.utc) - timedelta(days=random.randint(1, 30))).isoformat()
            ))
            payment_id += 1
    
    # Add edge case payments
    edge_payments = [
        # Payment for orphan transaction
        ("pay-orphan-txn", "txn-orphan-item", 500, "cash", "confirmed"),
        # Overpayment scenario
        ("pay-overpay-1", "txn-0001", 2000, "card", "completed"),
        ("pay-overpay-2", "txn-0001", 2000, "bank_transfer", "completed"),
        # Bad status
        ("pay-bad-status", "txn-0001", 100, "crypto", "weird_status"),
    ]
    
    now = datetime.now(timezone.utc).isoformat()
    for pay_id, txn_id, amount, method, status in edge_payments:
        cursor.execute("""
            INSERT OR REPLACE INTO payments (id, transaction_id, amount, method, status, created_at)
            VALUES (?, ?, ?, ?, ?, ?)
        """, (pay_id, txn_id, amount, method, status, now))
    
    conn.commit()
    print(f"Seeded {payment_id + len(edge_payments)} payments")


def create_extract_test_db():
    """Create a separate DB for extract validation (with null IDs)."""
    db_path = ROOT / "data" / "test_rentech_extract.db"
    db_path.parent.mkdir(parents=True, exist_ok=True)
    if db_path.exists():
        db_path.unlink()
    
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = OFF")  # Allow null FKs for test
    
    # Schema without NOT NULL on FK columns for testing
    schema = """
    PRAGMA foreign_keys = OFF;

    CREATE TABLE IF NOT EXISTS profiles (
        id TEXT PRIMARY KEY,
        name TEXT,
        phone TEXT,
        address TEXT,
        preferences TEXT,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS inventory_items (
        id TEXT PRIMARY KEY,
        name TEXT,
        category TEXT,
        price REAL,
        status TEXT,
        on_sale BOOLEAN DEFAULT FALSE,
        discount_pct REAL DEFAULT 0.0,
        sale_price REAL,
        sale_ends_at TIMESTAMP WITH TIME ZONE,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS transactions (
        id TEXT PRIMARY KEY,
        customer_id TEXT,  -- nullable for V4 test
        item_id TEXT,      -- nullable for V4 test
        rental_date DATE,
        due_date DATE,
        return_date DATE,
        status TEXT,
        rental_fee REAL,
        downpayment REAL,
        total_paid REAL,
        balance REAL,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS payments (
        id TEXT PRIMARY KEY,
        transaction_id TEXT,  -- nullable for V4 test
        amount REAL,
        method TEXT,
        status TEXT,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
    );
    """
    conn.executescript(schema)
    
    cursor = conn.cursor()
    
    # Profiles with null ID
    cursor.executemany("""
        INSERT INTO profiles (id, name, phone, address, preferences, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """, [
        ("cust-001", "Customer 1", "+639170000001", "Manila", "[]", "2026-09-01T00:00:00+00:00", "2026-09-01T01:00:00+00:00"),
        (None, "No ID Customer", "+639170000002", "Cebu", "[]", "2026-09-02T00:00:00+00:00", "2026-09-02T01:00:00+00:00"),
    ])
    
    # Items
    cursor.execute("""
        INSERT INTO inventory_items (id, name, category, price, status, on_sale, discount_pct, sale_price, sale_ends_at, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, ("item-001", "Item 1", "Gown", 1000, "Available", 0, 0, None, None, "2026-09-01T00:00:00+00:00", "2026-09-01T01:00:00+00:00"))
    
    # Transactions with null FKs
    cursor.executemany("""
        INSERT INTO transactions (id, customer_id, item_id, rental_date, due_date, return_date, status, rental_fee, downpayment, total_paid, balance, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, [
        ("txn-001", "cust-001", "item-001", "2026-09-10", "2026-09-15", "2026-09-15", "Returned", 1000, 500, 1000, 0, "2026-09-10T00:00:00+00:00", "2026-09-10T01:00:00+00:00"),
        ("txn-002", None, "item-001", "2026-09-11", "2026-09-16", "2026-09-16", "Returned", 2000, 1000, 2000, 0, "2026-09-11T00:00:00+00:00", "2026-09-11T01:00:00+00:00"),
        ("txn-003", "cust-001", None, "2026-09-12", "2026-09-17", "2026-09-17", "Returned", 3000, 1500, 3000, 0, "2026-09-12T00:00:00+00:00", "2026-09-12T01:00:00+00:00"),
    ])
    
    # Payments with null IDs
    cursor.executemany("""
        INSERT INTO payments (id, transaction_id, amount, method, status, created_at)
        VALUES (?, ?, ?, ?, ?, ?)
    """, [
        ("pay-001", "txn-001", 500, "cash", "confirmed", "2026-09-10T01:00:00+00:00"),
        ("pay-002", "txn-001", 500, "gcash", "completed", "2026-09-10T02:00:00+00:00"),
        (None, "txn-002", 1000, "card", "completed", "2026-09-11T01:00:00+00:00"),
        ("pay-004", None, 1000, "bank_transfer", "completed", "2026-09-11T02:00:00+00:00"),
    ])
    
    conn.commit()
    conn.close()
    print(f"Extract test database created at {db_path}")


def export_to_parquet(conn, output_dir):
    """Export SQLite tables to Parquet for pipeline testing."""
    import polars as pl
    
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    
    # Column mapping: snake_case (DB) -> camelCase (pipeline)
    column_maps = {
        "profiles": {
            "id": "id", "name": "name", "phone": "phone", "address": "address",
            "preferences": "preferences", "created_at": "createdAt", "updated_at": "updatedAt"
        },
        "inventory_items": {
            "id": "id", "name": "name", "category": "category", "price": "price",
            "status": "status", "on_sale": "onSale", "discount_pct": "discountPct",
            "sale_price": "salePrice", "sale_ends_at": "saleEndsAt",
            "created_at": "createdAt", "updated_at": "updatedAt"
        },
        "transactions": {
            "id": "id", "customer_id": "customerId", "item_id": "itemId",
            "rental_date": "rentalDate", "due_date": "dueDate", "return_date": "returnDate",
            "status": "status", "rental_fee": "rentalFee", "downpayment": "downpayment",
            "total_paid": "totalPaid", "balance": "balance",
            "created_at": "createdAt", "updated_at": "updatedAt"
        },
        "payments": {
            "id": "id", "transaction_id": "transactionId", "amount": "amount",
            "method": "method", "status": "status", "created_at": "createdAt"
        }
    }
    
    tables = ["profiles", "inventory_items", "transactions", "payments"]
    for table in tables:
        df = pl.read_database(f"SELECT * FROM {table}", conn)
        # Rename columns from snake_case to camelCase
        rename_map = column_maps[table]
        df = df.rename(rename_map)
        # Convert datetime columns
        for col in df.columns:
            if col.endswith("At") or col.endswith("at") or col.endswith("At"):
                try:
                    df = df.with_columns(pl.col(col).str.to_datetime(time_zone="UTC", strict=False))
                except Exception:
                    pass
        df.write_parquet(str(output_dir / f"{table}.parquet"), compression="zstd")
        print(f"Exported {table}: {df.height} rows")
    
    # Create _counts.json
    counts = {}
    for table in tables:
        count = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        counts[table] = count
    
    import json
    (output_dir / "_counts.json").write_text(json.dumps(counts, indent=2))
    print(f"Exported to {output_dir}")


def main():
    import sys
    
    action = sys.argv[1] if len(sys.argv) > 1 else "all"
    
    if action in ("all", "init"):
        init_db()
    
    if action in ("all", "seed"):
        conn = get_connection()
        seed_profiles(conn)
        seed_inventory_items(conn)
        seed_transactions(conn)
        seed_payments(conn)
        conn.close()
        print("Main database seeded!")
    
    if action in ("all", "extract-test"):
        create_extract_test_db()
    
    if action in ("all", "export"):
        conn = get_connection()
        export_to_parquet(conn, ROOT / "data" / "raw" / "dt=2026-09-30")
        conn.close()
    
    if action == "verify":
        conn = get_connection()
        for table in ["profiles", "inventory_items", "transactions", "payments"]:
            count = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            print(f"{table}: {count} rows")
        conn.close()


if __name__ == "__main__":
    main()