-- RenTech Stage 3: seed unknown dimension members required for FK safety.
-- Key 0 is used for late-arriving or missing customer/item references and
-- for a NULL return date key. The seed rows are idempotent and protected from
-- normal load deletion because the loader never deletes dimension rows.

INSERT INTO mart.dim_customer (
    customer_key, customer_id, name, name_valid, phone, phone_valid, has_phone,
    address, address_valid, preferences, preference_count,
    potential_duplicate_customer, created_at, updated_at, is_current,
    load_batch_id, loaded_at
)
VALUES (
    0, 'UNKNOWN', 'UNKNOWN', FALSE, NULL, FALSE, FALSE,
    'UNKNOWN', FALSE, NULL, 0,
    FALSE, '1970-01-01 00:00:00+00', '1970-01-01 00:00:00+00', TRUE,
    'SEED', now()
)
ON CONFLICT DO NOTHING;

INSERT INTO mart.dim_item (
    item_key, item_id, name, category, source_category, price, effective_price,
    on_sale, discount_pct, sale_price, sale_ends_at, status, is_deleted,
    is_test_item, sale_flag_inconsistent, created_at, updated_at, is_current,
    load_batch_id, loaded_at
)
VALUES (
    0, 'UNKNOWN', 'UNKNOWN', 'Other', NULL, 0, 0,
    FALSE, 0, NULL, NULL, 'UNKNOWN', FALSE,
    FALSE, FALSE, '1970-01-01 00:00:00+00', '1970-01-01 00:00:00+00', TRUE,
    'SEED', now()
)
ON CONFLICT DO NOTHING;

INSERT INTO mart.dim_date (
    date_key, date, year, quarter, month, month_name, day, day_of_week,
    day_name, week_of_year, is_weekend, is_holiday, load_batch_id, loaded_at
)
VALUES (
    0, DATE '1900-01-01', 1900, 1, 1, 'January', 1, 1,
    'Monday', 1, FALSE, FALSE, 'SEED', now()
)
ON CONFLICT DO NOTHING;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM mart.dim_customer WHERE customer_key = 0
    ) THEN
        RAISE EXCEPTION 'unknown customer member (0) is missing';
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM mart.dim_item WHERE item_key = 0
    ) THEN
        RAISE EXCEPTION 'unknown item member (0) is missing';
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM mart.dim_date WHERE date_key = 0
    ) THEN
        RAISE EXCEPTION 'unknown date member (0) is missing';
    END IF;
END
$$;
