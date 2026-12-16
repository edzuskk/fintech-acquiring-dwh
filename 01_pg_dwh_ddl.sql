-- ============================================================================
-- FinTech PSP / Acquiring DWH Avota Datubāzes Shēma (PostgreSQL 16+)
-- Patērētāji: Risk Department (Grafana) & Finance Department (Settlements EUR)
-- Priekšnosacījums: PostgreSQL konfigurācijā jābūt wal_level = logical
-- Pārbaude: SHOW wal_level;
-- ============================================================================

DROP PUBLICATION IF EXISTS fintech_dwh_cdc_pub;

DROP TABLE IF EXISTS chargebacks CASCADE;
DROP TABLE IF EXISTS refunds CASCADE;
DROP TABLE IF EXISTS processing_settlements CASCADE;
DROP TABLE IF EXISTS mc_visa_clearing_batches CASCADE;
DROP TABLE IF EXISTS mc_visa_settlement_files CASCADE;
DROP TABLE IF EXISTS gw_transactions CASCADE;
DROP TABLE IF EXISTS payments CASCADE;
DROP TABLE IF EXISTS fx_rates_ecb CASCADE;
DROP TABLE IF EXISTS fees_rules_client CASCADE;
DROP TABLE IF EXISTS merchants CASCADE;

-- ----------------------------------------------------------------------------
-- 1. Tirgotāju katalogs (merchants)
-- ----------------------------------------------------------------------------
CREATE TABLE merchants (
    merchant_id     INT PRIMARY KEY,
    merchant_name   VARCHAR(100) NOT NULL,
    mcc_code        VARCHAR(10) NOT NULL,
    country_code    VARCHAR(2) NOT NULL,
    risk_tier       VARCHAR(15) NOT NULL CHECK (risk_tier IN ('LOW', 'MEDIUM', 'HIGH')),
    status          VARCHAR(20) NOT NULL CHECK (status IN ('ACTIVE', 'UNDER_REVIEW', 'SUSPENDED')),
    created_at      TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL
);

-- ----------------------------------------------------------------------------
-- 2. Klientu tarifu un uzcenojumu līgumi (fees_rules_client) — SCD Type 2 vēsture
--    Atslēga: (merchant_id, card_scheme, card_region) + pus-atvērts periods [valid_from, valid_to).
-- ----------------------------------------------------------------------------
CREATE TABLE fees_rules_client (
    rule_id                    BIGINT PRIMARY KEY,
    merchant_id                INT NOT NULL REFERENCES merchants(merchant_id),
    card_scheme                VARCHAR(15) NOT NULL CHECK (card_scheme IN ('VISA', 'MASTERCARD')),
    card_region                VARCHAR(10) NOT NULL CHECK (card_region IN ('EEA', 'NON_EEA')),
    pricing_model              VARCHAR(15) NOT NULL CHECK (pricing_model IN ('IC_PLUS_PLUS', 'BLENDED')),
    mdr_percent                NUMERIC(6, 5) NOT NULL, -- Daļa (0.01450 = 1.45%)
    fixed_tx_fee_eur           NUMERIC(10, 4) NOT NULL,
    refund_fee_eur             NUMERIC(10, 4) NOT NULL,
    chargeback_fee_eur         NUMERIC(10, 4) NOT NULL,
    fx_markup_percent          NUMERIC(6, 5) NOT NULL, -- Papildu uzcenojums ne-EUR darījumiem
    rolling_reserve_percent    NUMERIC(6, 5) NOT NULL, -- Ieturamā rezerves daļa (0.05000 = 5.00%)
    rolling_reserve_hold_days  SMALLINT NOT NULL,      -- Turēšanas ilgums dienās (0, 14, 30 vai 45)
    valid_from                 TIMESTAMPTZ NOT NULL,
    valid_to                   TIMESTAMPTZ NULL,       -- NULL = šobrīd spēkā esošais tarifs
    updated_at                 TIMESTAMPTZ NOT NULL
);

-- ----------------------------------------------------------------------------
-- 3. ECB dienas valūtu kursi (fx_rates_ecb)
--    Publicēti darba dienās (P-Pk). Nedēļas nogales darījumiem DWH jāizmanto
--    pēdējais pieejamais ECB kurss (ASOF JOIN / <= rate_date).
-- ----------------------------------------------------------------------------
CREATE TABLE fx_rates_ecb (
    rate_date   DATE NOT NULL,
    currency    VARCHAR(3) NOT NULL,
    rate_to_eur NUMERIC(12, 6) NOT NULL, -- 1 vienība currency = rate_to_eur EUR
    source      VARCHAR(20) NOT NULL DEFAULT 'ECB',
    updated_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (rate_date, currency)
);

-- ----------------------------------------------------------------------------
-- 4. Maksājumu pamat-tabula (payments) — visi maksājumu pieprasījumi (~2M)
-- ----------------------------------------------------------------------------
CREATE TABLE payments (
    payment_id   BIGINT PRIMARY KEY,
    merchant_id  INT NOT NULL REFERENCES merchants(merchant_id),
    order_ref    VARCHAR(64) NOT NULL,
    tx_amount    NUMERIC(18, 2) NOT NULL,
    tx_currency  VARCHAR(3) NOT NULL,
    status       VARCHAR(20) NOT NULL CHECK (
                     status IN ('AUTHORIZED', 'CAPTURED', 'DECLINED', 'REJECTED', 'FAILED', 'EXPIRED')
                 ),
    created_at   TIMESTAMPTZ NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL
);

-- ----------------------------------------------------------------------------
-- 5. Maksājumu vārtejas mēģinājumi (gw_transactions) — 1:N pret payments
--    Plakani tehniskie un riska atribūti (bez smagā JSON polsterējuma).
-- ----------------------------------------------------------------------------
CREATE TABLE gw_transactions (
    gw_tx_id         BIGINT PRIMARY KEY,
    payment_id       BIGINT NOT NULL REFERENCES payments(payment_id),
    attempt_no       SMALLINT NOT NULL,
    gateway_provider VARCHAR(30) NOT NULL,
    card_scheme      VARCHAR(15) NOT NULL CHECK (card_scheme IN ('VISA', 'MASTERCARD')),
    card_region      VARCHAR(10) NOT NULL CHECK (card_region IN ('EEA', 'NON_EEA')),
    bin_country      VARCHAR(2) NOT NULL,
    eci              VARCHAR(4) NOT NULL,
    three_ds_status  VARCHAR(4) NOT NULL CHECK (three_ds_status IN ('Y', 'N', 'A', 'U')),
    arn              VARCHAR(32) NULL,
    auth_code        VARCHAR(12) NULL,
    gw_status        VARCHAR(20) NOT NULL CHECK (
                         gw_status IN ('AUTHORIZED', 'CAPTURED', 'DECLINED', 'REJECTED', 'FAILED', 'EXPIRED')
                     ),
    decline_code     VARCHAR(32) NULL,
    risk_score       SMALLINT NOT NULL CHECK (risk_score BETWEEN 0 AND 100),
    created_at       TIMESTAMPTZ NOT NULL,
    updated_at       TIMESTAMPTZ NOT NULL,
    CONSTRAINT uq_gw_payment_attempt UNIQUE (payment_id, attempt_no)
);

-- ----------------------------------------------------------------------------
-- 6. MC / Visa klīringa failu galvenes (mc_visa_settlement_files) — ~180 faili
--    Norēķinu valūta vienmēr ir EUR.
-- ----------------------------------------------------------------------------
CREATE TABLE mc_visa_settlement_files (
    file_id               BIGINT PRIMARY KEY,
    file_name             VARCHAR(120) NOT NULL UNIQUE,
    card_scheme           VARCHAR(15) NOT NULL CHECK (card_scheme IN ('VISA', 'MASTERCARD')),
    settlement_date       DATE NOT NULL,
    settlement_currency   VARCHAR(3) NOT NULL DEFAULT 'EUR' CHECK (settlement_currency = 'EUR'),
    batch_count           INT NOT NULL,
    total_tx_count        INT NOT NULL,
    total_purchase_eur    NUMERIC(18, 2) NOT NULL,
    total_refund_eur      NUMERIC(18, 2) NOT NULL,
    total_chargeback_eur  NUMERIC(18, 2) NOT NULL,
    total_interchange_eur NUMERIC(18, 4) NOT NULL,
    total_scheme_fee_eur  NUMERIC(18, 4) NOT NULL,
    net_clearing_eur      NUMERIC(18, 4) NOT NULL,
    received_at           TIMESTAMPTZ NOT NULL
);

-- ----------------------------------------------------------------------------
-- 7. MC / Visa klīringa failu kopsavilkuma paketes (mc_visa_clearing_batches)
--    1 fails satur kopsavilkuma paketes pa (tx_type, tx_currency, card_region).
-- ----------------------------------------------------------------------------
CREATE TABLE mc_visa_clearing_batches (
    batch_id              BIGINT PRIMARY KEY,
    file_id               BIGINT NOT NULL REFERENCES mc_visa_settlement_files(file_id),
    batch_no              SMALLINT NOT NULL,
    tx_type               VARCHAR(15) NOT NULL CHECK (tx_type IN ('PURCHASE', 'REFUND', 'CHARGEBACK')),
    tx_currency           VARCHAR(3) NOT NULL,
    card_region           VARCHAR(10) NOT NULL CHECK (card_region IN ('EEA', 'NON_EEA')),
    tx_count              INT NOT NULL,
    total_tx_amount       NUMERIC(18, 2) NOT NULL,
    settlement_currency   VARCHAR(3) NOT NULL DEFAULT 'EUR' CHECK (settlement_currency = 'EUR'),
    total_settlement_eur  NUMERIC(18, 2) NOT NULL,
    total_interchange_eur NUMERIC(18, 4) NOT NULL,
    total_scheme_fee_eur  NUMERIC(18, 4) NOT NULL,
    created_at            TIMESTAMPTZ NOT NULL,
    CONSTRAINT uq_mcb_file_batch UNIQUE (file_id, batch_no)
);

-- ----------------------------------------------------------------------------
-- 8. Procesora/akvairera darījumu norēķini (processing_settlements)
--    Tikai veiksmīgie (CAPTURED) maksājumi (~1.68M; bez DECLINED/REJECTED/FAILED/EXPIRED).
--    Satur shēmas/procesora konvertāciju uz EUR un IC/Scheme izmaksas.
--    Klienta MDR, fiksētās komisijas, FX uzcenojums un Rolling Reserve tiek aprēķināti StarRocks DWH!
--    Norēķinu diena šeit nav: tā ir mc_visa_settlement_files.settlement_date caur clearing_file_id.
--    cleared_at::date ar faila dienu var nesakrist.
--    fx_rate_to_eur ir jau ierakstītais shēmas kurss (ECB ar mazu troksni, nevis ECB × 1.002).
--    Finance slānis settlement_amount_eur no ECB nepārrēķina.
-- ----------------------------------------------------------------------------
CREATE TABLE processing_settlements (
    proc_settlement_id    BIGINT PRIMARY KEY,
    payment_id            BIGINT NOT NULL UNIQUE REFERENCES payments(payment_id),
    gw_tx_id              BIGINT NOT NULL UNIQUE REFERENCES gw_transactions(gw_tx_id),
    merchant_id           INT NOT NULL REFERENCES merchants(merchant_id),
    arn                   VARCHAR(32) NOT NULL UNIQUE,
    card_scheme           VARCHAR(15) NOT NULL CHECK (card_scheme IN ('VISA', 'MASTERCARD')),
    card_region           VARCHAR(10) NOT NULL CHECK (card_region IN ('EEA', 'NON_EEA')),
    clearing_file_id      BIGINT NULL REFERENCES mc_visa_settlement_files(file_id),
    clearing_batch_id     BIGINT NULL REFERENCES mc_visa_clearing_batches(batch_id),
    tx_amount             NUMERIC(18, 2) NOT NULL,
    tx_currency           VARCHAR(3) NOT NULL,
    fx_rate_to_eur        NUMERIC(12, 6) NOT NULL,
    settlement_currency   VARCHAR(3) NOT NULL DEFAULT 'EUR' CHECK (settlement_currency = 'EUR'),
    settlement_amount_eur NUMERIC(18, 2) NOT NULL,
    interchange_fee_eur   NUMERIC(18, 4) NOT NULL,
    scheme_fee_eur        NUMERIC(18, 4) NOT NULL,
    clearing_status       VARCHAR(20) NOT NULL CHECK (clearing_status IN ('PENDING_CLEARING', 'CLEARED')),
    captured_at           TIMESTAMPTZ NOT NULL,
    cleared_at            TIMESTAMPTZ NULL,
    updated_at            TIMESTAMPTZ NOT NULL
);

-- ----------------------------------------------------------------------------
-- 9. Atmaksas (refunds) — Finance atskaitījumiem un Risk Refund Ratio metrikām
--    Vienam payment_id ir visvairāk viena atmaksa. Ģenerators neliek vienam maksājumam
--    vienlaikus refund un chargeback. Dienas izmaksā atmaksa krīt settled_at UTC datumā;
--    PENDING (settled_at IS NULL) vēl nav izmaksā. refund_amount var būt daļējs.
-- ----------------------------------------------------------------------------
CREATE TABLE refunds (
    refund_id          BIGINT PRIMARY KEY,
    payment_id         BIGINT NOT NULL UNIQUE REFERENCES payments(payment_id),
    proc_settlement_id BIGINT NOT NULL UNIQUE REFERENCES processing_settlements(proc_settlement_id),
    merchant_id        INT NOT NULL REFERENCES merchants(merchant_id),
    clearing_file_id   BIGINT NULL REFERENCES mc_visa_settlement_files(file_id),
    clearing_batch_id  BIGINT NULL REFERENCES mc_visa_clearing_batches(batch_id),
    refund_amount      NUMERIC(18, 2) NOT NULL,
    refund_currency    VARCHAR(3) NOT NULL,
    fx_rate_to_eur     NUMERIC(12, 6) NOT NULL,
    refund_amount_eur  NUMERIC(18, 2) NOT NULL,
    reason_code        VARCHAR(32) NOT NULL,
    status             VARCHAR(20) NOT NULL CHECK (status IN ('PENDING', 'SETTLED')),
    created_at         TIMESTAMPTZ NOT NULL,
    settled_at         TIMESTAMPTZ NULL,
    updated_at         TIMESTAMPTZ NOT NULL
);

-- ----------------------------------------------------------------------------
-- 10. Disputi / Chargebacks (chargebacks) — Finance komisijām un Risk >0.9% alertiem
--    Vienam payment_id ir visvairāk viens chargeback.
--    Dienas izmaksā tas krīt received_at UTC datumā. Ratio saucējā ir CAPTURED maksājumi.
-- ----------------------------------------------------------------------------
CREATE TABLE chargebacks (
    chargeback_id      BIGINT PRIMARY KEY,
    payment_id         BIGINT NOT NULL UNIQUE REFERENCES payments(payment_id),
    proc_settlement_id BIGINT NOT NULL UNIQUE REFERENCES processing_settlements(proc_settlement_id),
    merchant_id        INT NOT NULL REFERENCES merchants(merchant_id),
    clearing_file_id   BIGINT NULL REFERENCES mc_visa_settlement_files(file_id),
    clearing_batch_id  BIGINT NULL REFERENCES mc_visa_clearing_batches(batch_id),
    arn                VARCHAR(32) NOT NULL,
    cb_amount          NUMERIC(18, 2) NOT NULL,
    cb_currency        VARCHAR(3) NOT NULL,
    fx_rate_to_eur     NUMERIC(12, 6) NOT NULL,
    cb_amount_eur      NUMERIC(18, 2) NOT NULL,
    reason_code        VARCHAR(40) NOT NULL,
    cb_status          VARCHAR(20) NOT NULL CHECK (cb_status IN ('OPEN', 'REPRESENTMENT', 'WON', 'LOST')),
    received_at        TIMESTAMPTZ NOT NULL,
    updated_at         TIMESTAMPTZ NOT NULL
);

-- ============================================================================
-- Operatīvie indeksi ātrai regulārā ģeneratora un Flink CDC darbībai
-- ============================================================================
CREATE INDEX idx_fees_rules_active
    ON fees_rules_client (merchant_id, card_scheme, card_region)
    WHERE valid_to IS NULL;

CREATE INDEX idx_payments_authorized_created
    ON payments (created_at)
    WHERE status = 'AUTHORIZED';

CREATE INDEX idx_gw_payment_id
    ON gw_transactions (payment_id);

CREATE INDEX idx_proc_pending_clearing
    ON processing_settlements (captured_at)
    WHERE clearing_status = 'PENDING_CLEARING';

CREATE INDEX idx_proc_cleared_recent
    ON processing_settlements (cleared_at DESC)
    WHERE clearing_status = 'CLEARED';

CREATE INDEX idx_refunds_pending
    ON refunds (created_at)
    WHERE status = 'PENDING';

CREATE INDEX idx_cb_open
    ON chargebacks (received_at)
    WHERE cb_status IN ('OPEN', 'REPRESENTMENT');

CREATE INDEX idx_mcb_file_id
    ON mc_visa_clearing_batches (file_id);

-- ============================================================================
-- Loģiskās replikācijas publikācija (Flink PostgreSQL CDC pgoutput konektoram)
-- ============================================================================
CREATE PUBLICATION fintech_dwh_cdc_pub FOR TABLE
    merchants,
    fees_rules_client,
    fx_rates_ecb,
    payments,
    gw_transactions,
    mc_visa_settlement_files,
    mc_visa_clearing_batches,
    processing_settlements,
    refunds,
    chargebacks;