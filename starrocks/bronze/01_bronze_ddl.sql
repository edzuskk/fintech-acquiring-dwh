-- FinTech Acquiring DWH - Bronze layer
-- Source: PostgreSQL 16+ schema in 01_pg_dwh_ddl.sql
-- All timestamps are stored as UTC DATETIME values.
-- Bronze tables use Primary Key models to apply CDC updates as upserts.

CREATE DATABASE IF NOT EXISTS fintech_raw;
USE fintech_raw;

-- 1. merchants
CREATE TABLE IF NOT EXISTS merchants (
    merchant_id INT NOT NULL,
    merchant_name VARCHAR(100) NOT NULL,
    mcc_code VARCHAR(10) NOT NULL,
    country_code VARCHAR(2) NOT NULL,
    risk_tier VARCHAR(15) NOT NULL,
    status VARCHAR(20) NOT NULL,
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL
)
PRIMARY KEY (merchant_id)
DISTRIBUTED BY HASH(merchant_id) BUCKETS 4
PROPERTIES (
    "replication_num" = "1"
);

-- 2. fees_rules_client
CREATE TABLE IF NOT EXISTS fees_rules_client (
    rule_id BIGINT NOT NULL,
    merchant_id INT NOT NULL,
    card_scheme VARCHAR(15) NOT NULL,
    card_region VARCHAR(10) NOT NULL,
    pricing_model VARCHAR(15) NOT NULL,
    mdr_percent DECIMAL(6,5) NOT NULL,
    fixed_tx_fee_eur DECIMAL(10,4) NOT NULL,
    refund_fee_eur DECIMAL(10,4) NOT NULL,
    chargeback_fee_eur DECIMAL(10,4) NOT NULL,
    fx_markup_percent DECIMAL(6,5) NOT NULL,
    rolling_reserve_percent DECIMAL(6,5) NOT NULL,
    rolling_reserve_hold_days SMALLINT NOT NULL,
    valid_from DATETIME NOT NULL,
    valid_to DATETIME NULL,
    updated_at DATETIME NOT NULL
)
PRIMARY KEY (rule_id)
DISTRIBUTED BY HASH(rule_id) BUCKETS 4
PROPERTIES (
    "replication_num" = "1"
);

-- 3. fx_rates_ecb
CREATE TABLE IF NOT EXISTS fx_rates_ecb (
    rate_date DATE NOT NULL,
    currency VARCHAR(3) NOT NULL,
    rate_to_eur DECIMAL(12,6) NOT NULL,
    source VARCHAR(20) NOT NULL,
    updated_at DATETIME NOT NULL
)
PRIMARY KEY (rate_date, currency)
DISTRIBUTED BY HASH(rate_date, currency) BUCKETS 4
PROPERTIES (
    "replication_num" = "1"
);

-- 4. payments
CREATE TABLE IF NOT EXISTS payments (
    payment_id BIGINT NOT NULL,
    merchant_id INT NOT NULL,
    order_ref VARCHAR(64) NOT NULL,
    tx_amount DECIMAL(18,2) NOT NULL,
    tx_currency VARCHAR(3) NOT NULL,
    status VARCHAR(20) NOT NULL,
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL
)
PRIMARY KEY (payment_id)
DISTRIBUTED BY HASH(payment_id) BUCKETS 16
PROPERTIES (
    "replication_num" = "1",
    "colocate_with" = "fintech_payment_cdc"
);

-- 5. gw_transactions
CREATE TABLE IF NOT EXISTS gw_transactions (
    gw_tx_id BIGINT NOT NULL,
    payment_id BIGINT NOT NULL,
    attempt_no SMALLINT NOT NULL,
    gateway_provider VARCHAR(30) NOT NULL,
    card_scheme VARCHAR(15) NOT NULL,
    card_region VARCHAR(10) NOT NULL,
    bin_country VARCHAR(2) NOT NULL,
    eci VARCHAR(4) NOT NULL,
    three_ds_status VARCHAR(4) NOT NULL,
    arn VARCHAR(32) NULL,
    auth_code VARCHAR(12) NULL,
    gw_status VARCHAR(20) NOT NULL,
    decline_code VARCHAR(32) NULL,
    risk_score SMALLINT NOT NULL,
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL
)
PRIMARY KEY (gw_tx_id, payment_id)
DISTRIBUTED BY HASH(payment_id) BUCKETS 16
PROPERTIES (
    "replication_num" = "1",
    "colocate_with" = "fintech_payment_cdc"
);

-- 6. mc_visa_settlement_files
CREATE TABLE IF NOT EXISTS mc_visa_settlement_files (
    file_id BIGINT NOT NULL,
    file_name VARCHAR(120) NOT NULL,
    card_scheme VARCHAR(15) NOT NULL,
    settlement_date DATE NOT NULL,
    settlement_currency VARCHAR(3) NOT NULL,
    batch_count INT NOT NULL,
    total_tx_count INT NOT NULL,
    total_purchase_eur DECIMAL(18,2) NOT NULL,
    total_refund_eur DECIMAL(18,2) NOT NULL,
    total_chargeback_eur DECIMAL(18,2) NOT NULL,
    total_interchange_eur DECIMAL(18,4) NOT NULL,
    total_scheme_fee_eur DECIMAL(18,4) NOT NULL,
    net_clearing_eur DECIMAL(18,4) NOT NULL,
    received_at DATETIME NOT NULL
)
PRIMARY KEY (file_id)
DISTRIBUTED BY HASH(file_id) BUCKETS 4
PROPERTIES (
    "replication_num" = "1"
);

-- 7. mc_visa_clearing_batches
CREATE TABLE IF NOT EXISTS mc_visa_clearing_batches (
    batch_id BIGINT NOT NULL,
    file_id BIGINT NOT NULL,
    batch_no SMALLINT NOT NULL,
    tx_type VARCHAR(15) NOT NULL,
    tx_currency VARCHAR(3) NOT NULL,
    card_region VARCHAR(10) NOT NULL,
    tx_count INT NOT NULL,
    total_tx_amount DECIMAL(18,2) NOT NULL,
    settlement_currency VARCHAR(3) NOT NULL,
    total_settlement_eur DECIMAL(18,2) NOT NULL,
    total_interchange_eur DECIMAL(18,4) NOT NULL,
    total_scheme_fee_eur DECIMAL(18,4) NOT NULL,
    created_at DATETIME NOT NULL
)
PRIMARY KEY (batch_id)
DISTRIBUTED BY HASH(batch_id) BUCKETS 4
PROPERTIES (
    "replication_num" = "1"
);

-- 8. processing_settlements
CREATE TABLE IF NOT EXISTS processing_settlements (
    proc_settlement_id BIGINT NOT NULL,
    payment_id BIGINT NOT NULL,
    gw_tx_id BIGINT NOT NULL,
    merchant_id INT NOT NULL,
    arn VARCHAR(32) NOT NULL,
    card_scheme VARCHAR(15) NOT NULL,
    card_region VARCHAR(10) NOT NULL,
    clearing_file_id BIGINT NULL,
    clearing_batch_id BIGINT NULL,
    tx_amount DECIMAL(18,2) NOT NULL,
    tx_currency VARCHAR(3) NOT NULL,
    fx_rate_to_eur DECIMAL(12,6) NOT NULL,
    settlement_currency VARCHAR(3) NOT NULL,
    settlement_amount_eur DECIMAL(18,2) NOT NULL,
    interchange_fee_eur DECIMAL(18,4) NOT NULL,
    scheme_fee_eur DECIMAL(18,4) NOT NULL,
    clearing_status VARCHAR(20) NOT NULL,
    captured_at DATETIME NOT NULL,
    cleared_at DATETIME NULL,
    updated_at DATETIME NOT NULL
)
PRIMARY KEY (proc_settlement_id, payment_id)
DISTRIBUTED BY HASH(payment_id) BUCKETS 16
PROPERTIES (
    "replication_num" = "1",
    "colocate_with" = "fintech_payment_cdc"
);

-- 9. refunds
CREATE TABLE IF NOT EXISTS refunds (
    refund_id BIGINT NOT NULL,
    payment_id BIGINT NOT NULL,
    proc_settlement_id BIGINT NOT NULL,
    merchant_id INT NOT NULL,
    clearing_file_id BIGINT NULL,
    clearing_batch_id BIGINT NULL,
    refund_amount DECIMAL(18,2) NOT NULL,
    refund_currency VARCHAR(3) NOT NULL,
    fx_rate_to_eur DECIMAL(12,6) NOT NULL,
    refund_amount_eur DECIMAL(18,2) NOT NULL,
    reason_code VARCHAR(32) NOT NULL,
    status VARCHAR(20) NOT NULL,
    created_at DATETIME NOT NULL,
    settled_at DATETIME NULL,
    updated_at DATETIME NOT NULL
)
PRIMARY KEY (refund_id)
DISTRIBUTED BY HASH(refund_id) BUCKETS 4
PROPERTIES (
    "replication_num" = "1"
);

-- 10. chargebacks
CREATE TABLE IF NOT EXISTS chargebacks (
    chargeback_id BIGINT NOT NULL,
    payment_id BIGINT NOT NULL,
    proc_settlement_id BIGINT NOT NULL,
    merchant_id INT NOT NULL,
    clearing_file_id BIGINT NULL,
    clearing_batch_id BIGINT NULL,
    arn VARCHAR(32) NOT NULL,
    cb_amount DECIMAL(18,2) NOT NULL,
    cb_currency VARCHAR(3) NOT NULL,
    fx_rate_to_eur DECIMAL(12,6) NOT NULL,
    cb_amount_eur DECIMAL(18,2) NOT NULL,
    reason_code VARCHAR(40) NOT NULL,
    cb_status VARCHAR(20) NOT NULL,
    received_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL
)
PRIMARY KEY (chargeback_id)
DISTRIBUTED BY HASH(chargeback_id) BUCKETS 4
PROPERTIES (
    "replication_num" = "1"
);



