BEGIN;

CREATE SCHEMA IF NOT EXISTS raw;


-- 1. Raw sales transactions

CREATE TABLE IF NOT EXISTS raw.sales (
    sale_line_id TEXT,
    order_id TEXT,
    sale_date TEXT,
    branch_id TEXT,
    product_id TEXT,
    quantity TEXT,
    unit_price TEXT,
    order_status TEXT,
    customer_id TEXT,
    customer_name TEXT,
    phone_number TEXT,
    email TEXT,

    _run_id TEXT NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _source TEXT NOT NULL,
    _processing_date DATE NOT NULL
);


-- 2. Raw branch reference data

CREATE TABLE IF NOT EXISTS raw.branches (
    branch_id TEXT,
    branch_name TEXT,
    city TEXT,

    _run_id TEXT NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _source TEXT NOT NULL,
    _processing_date DATE NOT NULL
);


-- 3. Raw product reference data

CREATE TABLE IF NOT EXISTS raw.products (
    product_id TEXT,
    product_name TEXT,
    category TEXT,

    _run_id TEXT NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _source TEXT NOT NULL,
    _processing_date DATE NOT NULL
);


-- 4. Ingestion audit table

CREATE TABLE IF NOT EXISTS raw.load_audit (
    audit_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id TEXT NOT NULL,
    processing_date DATE NOT NULL,
    source_name TEXT NOT NULL,
    source_count INTEGER,
    landing_count INTEGER,
    loaded_count INTEGER,
    status TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ,
    error_message TEXT
);


-- Indexes to support date-based loading and traceability

CREATE INDEX IF NOT EXISTS idx_raw_sales_processing_date
ON raw.sales (_processing_date);

CREATE INDEX IF NOT EXISTS idx_raw_sales_line_id
ON raw.sales (sale_line_id);

CREATE INDEX IF NOT EXISTS idx_raw_sales_run_id
ON raw.sales (_run_id);

CREATE INDEX IF NOT EXISTS idx_load_audit_run_id
ON raw.load_audit (run_id);

COMMIT;