-- RenTech Stage 3: mart schema, tables, constraints, indexes, and reporting view.
-- Apply as the schema owner (rentech_admin) before the first load.
-- The loader writes only to mart and ctl; the public shop schema is never touched.

CREATE SCHEMA IF NOT EXISTS mart;

CREATE TABLE IF NOT EXISTS mart.dim_customer (
    customer_key BIGINT PRIMARY KEY,
    customer_id TEXT NOT NULL UNIQUE,
    name TEXT,
    name_valid BOOLEAN NOT NULL,
    phone TEXT,
    phone_valid BOOLEAN NOT NULL,
    has_phone BOOLEAN NOT NULL,
    address TEXT NOT NULL,
    address_valid BOOLEAN NOT NULL,
    preferences TEXT[],
    preference_count INTEGER NOT NULL CHECK (preference_count >= 0),
    potential_duplicate_customer BOOLEAN NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,
    load_batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS mart.dim_item (
    item_key BIGINT PRIMARY KEY,
    item_id TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    category TEXT NOT NULL CHECK (
        category IN ('Gown', 'Barong', 'Suit', 'Costume', 'Filipiniana', 'Other')
    ),
    source_category TEXT,
    price NUMERIC(12, 2) NOT NULL CHECK (price >= 0),
    effective_price NUMERIC(12, 2) NOT NULL CHECK (effective_price >= 0),
    on_sale BOOLEAN NOT NULL,
    discount_pct NUMERIC(5, 2) NOT NULL CHECK (
        discount_pct >= 0 AND discount_pct <= 100
    ),
    sale_price NUMERIC(12, 2) CHECK (sale_price >= 0),
    sale_ends_at DATE,
    status TEXT NOT NULL,
    is_deleted BOOLEAN NOT NULL,
    is_test_item BOOLEAN NOT NULL,
    sale_flag_inconsistent BOOLEAN NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,
    load_batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS mart.dim_date (
    date_key INTEGER PRIMARY KEY,
    date DATE NOT NULL UNIQUE,
    year SMALLINT NOT NULL,
    quarter SMALLINT NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    month SMALLINT NOT NULL CHECK (month BETWEEN 1 AND 12),
    month_name TEXT NOT NULL,
    day SMALLINT NOT NULL CHECK (day BETWEEN 1 AND 31),
    day_of_week SMALLINT NOT NULL CHECK (day_of_week BETWEEN 1 AND 7),
    day_name TEXT NOT NULL,
    week_of_year SMALLINT NOT NULL CHECK (week_of_year BETWEEN 1 AND 53),
    is_weekend BOOLEAN NOT NULL,
    is_holiday BOOLEAN NOT NULL DEFAULT FALSE,
    load_batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS mart.fact_sales (
    sales_key BIGINT PRIMARY KEY,
    transaction_id TEXT NOT NULL UNIQUE,
    customer_key BIGINT NOT NULL,
    customer_id TEXT,
    item_key BIGINT NOT NULL,
    item_id TEXT,
    rental_date_key INTEGER NOT NULL,
    rental_date DATE NOT NULL,
    due_date_key INTEGER NOT NULL,
    due_date DATE NOT NULL,
    return_date_key INTEGER,
    return_date DATE,
    is_returned BOOLEAN NOT NULL,
    status TEXT NOT NULL,
    rental_days INTEGER NOT NULL,
    actual_rental_days INTEGER,
    overdue_days INTEGER NOT NULL CHECK (overdue_days >= 0),
    is_overdue BOOLEAN NOT NULL,
    is_future_booking BOOLEAN NOT NULL,
    rental_fee NUMERIC(12, 2) NOT NULL CHECK (rental_fee >= 0),
    payment_total NUMERIC(12, 2) NOT NULL CHECK (payment_total >= 0),
    payment_count INTEGER NOT NULL CHECK (payment_count >= 0),
    balance_due NUMERIC(12, 2) NOT NULL CHECK (balance_due >= 0),
    overpayment_amount NUMERIC(12, 2) NOT NULL CHECK (overpayment_amount >= 0),
    source_balance NUMERIC(12, 2) NOT NULL,
    ledger_mismatch BOOLEAN NOT NULL,
    latest_payment_date DATE,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    load_batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT fact_sales_customer_fk FOREIGN KEY (customer_key)
        REFERENCES mart.dim_customer (customer_key),
    CONSTRAINT fact_sales_item_fk FOREIGN KEY (item_key)
        REFERENCES mart.dim_item (item_key),
    CONSTRAINT fact_sales_rental_date_fk FOREIGN KEY (rental_date_key)
        REFERENCES mart.dim_date (date_key),
    CONSTRAINT fact_sales_due_date_fk FOREIGN KEY (due_date_key)
        REFERENCES mart.dim_date (date_key),
    CONSTRAINT fact_sales_return_date_fk FOREIGN KEY (return_date_key)
        REFERENCES mart.dim_date (date_key),
    CONSTRAINT fact_sales_ledger_identity CHECK (
        abs(rental_fee - (payment_total + balance_due - overpayment_amount)) <= 0.01
    )
);

CREATE TABLE IF NOT EXISTS mart.agg_daily_category_sales (
    date_key INTEGER NOT NULL,
    category_key BIGINT NOT NULL,
    category TEXT NOT NULL,
    rental_count INTEGER NOT NULL CHECK (rental_count >= 0),
    returned_count INTEGER NOT NULL CHECK (returned_count >= 0),
    total_rental_fee NUMERIC(14, 2) NOT NULL CHECK (total_rental_fee >= 0),
    total_payment NUMERIC(14, 2) NOT NULL CHECK (total_payment >= 0),
    total_balance_due NUMERIC(14, 2) NOT NULL CHECK (total_balance_due >= 0),
    total_overpayment NUMERIC(14, 2) NOT NULL CHECK (total_overpayment >= 0),
    load_batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (date_key, category_key),
    CONSTRAINT agg_daily_category_sales_date_fk FOREIGN KEY (date_key)
        REFERENCES mart.dim_date (date_key)
);

CREATE TABLE IF NOT EXISTS mart.excluded_sales (
    exclusion_id BIGINT PRIMARY KEY,
    transaction_id TEXT NOT NULL,
    customer_id TEXT,
    item_id TEXT,
    rental_date DATE,
    rental_fee NUMERIC(12, 2) NOT NULL CHECK (rental_fee >= 0),
    exclusion_reason TEXT NOT NULL,
    rule_id TEXT NOT NULL,
    excluded_at TIMESTAMPTZ NOT NULL,
    transformation_run_id TEXT,
    load_batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS mart.excluded_payments (
    exclusion_id BIGINT PRIMARY KEY,
    payment_id TEXT NOT NULL,
    transaction_id TEXT NOT NULL,
    amount NUMERIC(12, 2) NOT NULL CHECK (amount >= 0),
    method TEXT,
    status TEXT,
    created_at TIMESTAMPTZ,
    exclusion_reason TEXT NOT NULL,
    rule_id TEXT NOT NULL,
    excluded_at TIMESTAMPTZ NOT NULL,
    transformation_run_id TEXT,
    load_batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_fact_sales_rental_date_key
    ON mart.fact_sales (rental_date_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_customer_key
    ON mart.fact_sales (customer_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_item_key
    ON mart.fact_sales (item_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_load_batch_id
    ON mart.fact_sales (load_batch_id);
CREATE INDEX IF NOT EXISTS idx_dim_date_date
    ON mart.dim_date (date);
CREATE INDEX IF NOT EXISTS idx_agg_daily_category_sales_date_key
    ON mart.agg_daily_category_sales (date_key);
CREATE INDEX IF NOT EXISTS idx_excluded_sales_transaction_id
    ON mart.excluded_sales (transaction_id);
CREATE INDEX IF NOT EXISTS idx_excluded_payments_transaction_id
    ON mart.excluded_payments (transaction_id);

CREATE OR REPLACE VIEW mart.v_daily_category_sales AS
SELECT
    a.date_key,
    d.date,
    a.category_key,
    a.category,
    a.rental_count,
    a.returned_count,
    a.total_rental_fee,
    a.total_payment,
    a.total_balance_due,
    a.total_overpayment
FROM mart.agg_daily_category_sales AS a
JOIN mart.dim_date AS d ON d.date_key = a.date_key;
