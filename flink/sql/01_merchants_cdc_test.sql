SET 'table.local-time-zone' = 'UTC';
SET 'execution.checkpointing.interval' = '30s';

CREATE TABLE pg_merchants (
    merchant_id INT,
    merchant_name VARCHAR(100),
    mcc_code VARCHAR(10),
    country_code VARCHAR(2),
    risk_tier VARCHAR(15),
    status VARCHAR(20),
    created_at TIMESTAMP_LTZ(6),
    updated_at TIMESTAMP_LTZ(6),
    PRIMARY KEY (merchant_id) NOT ENFORCED
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'postgres',
    'port' = '5432',
    'username' = 'fintech',
    'password' = 'fintech_dev_password',
    'database-name' = 'fintech_source',
    'schema-name' = 'public',
    'table-name' = 'merchants',
    'slot.name' = 'flink_merchants',
    'decoding.plugin.name' = 'pgoutput',
    'changelog-mode' = 'upsert',
    'scan.incremental.snapshot.enabled' = 'true'
);

CREATE TABLE sr_merchants (
    merchant_id INT,
    merchant_name VARCHAR(100),
    mcc_code VARCHAR(10),
    country_code VARCHAR(2),
    risk_tier VARCHAR(15),
    status VARCHAR(20),
    created_at TIMESTAMP(6),
    updated_at TIMESTAMP(6),
    PRIMARY KEY (merchant_id) NOT ENFORCED
) WITH (
    'connector' = 'starrocks',
    'jdbc-url' = 'jdbc:mysql://starrocks-fe:9030',
    'load-url' = 'starrocks-fe:8030',
    'database-name' = 'fintech_raw',
    'table-name' = 'merchants',
    'username' = 'root',
    'password' = '',
    'sink.buffer-flush.max-bytes' = '67108864',
    'sink.buffer-flush.interval-ms' = '5000'
);

INSERT INTO sr_merchants
SELECT
    merchant_id,
    merchant_name,
    mcc_code,
    country_code,
    risk_tier,
    status,
    CAST(created_at AS TIMESTAMP(6)),
    CAST(updated_at AS TIMESTAMP(6))
FROM pg_merchants;
