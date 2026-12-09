
-- =========================================================
-- REAL EFRIS TEST CDC -> CLICKHOUSE
-- Separate from the original simulated Oracle POC
-- =========================================================

-- 1. Kafka consumer: reads the existing Debezium topic
-- Does not store the full JSON envelope in ClickHouse.

CREATE TABLE IF NOT EXISTS analytics.efrisdev_error_kafka_queue
(
    message String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:19092',
    kafka_topic_list =
        'efrisdev_cdc.EFRISTEMP.T_INVOICE_ERROR_LOG',
    kafka_group_name = 'clickhouse-efrisdev-error-v1',
    kafka_format = 'JSONAsString',
    kafka_num_consumers = 1;


-- 2. Materialized view: unwrap Debezium JSON and insert
--    only business columns plus essential CDC metadata.

CREATE MATERIALIZED VIEW IF NOT EXISTS
    analytics.efrisdev_error_kafka_to_raw_mv
TO analytics.raw_efrisdev_error_cdc
AS
WITH
    JSONExtractString(
        message, 'payload', 'op'
    ) AS operation_type,

    if(
        operation_type = 'd',
        JSONExtractRaw(message, 'payload', 'before'),
        JSONExtractRaw(message, 'payload', 'after')
    ) AS row_data

SELECT
    JSONExtractString(row_data, 'ID')
        AS id,

    JSONExtractString(row_data, 'TIN')
        AS tin,

    JSONExtractString(row_data, 'DEVICE_NO')
        AS device_no,

    JSONExtractString(row_data, 'SELLER_REFERENCE_NO')
        AS seller_reference_no,

    JSONExtractString(row_data, 'RETURN_CODE')
        AS return_code,

    JSONExtract(
        row_data, 'RETURN_MSG', 'Nullable(String)'
    ) AS return_msg,

    JSONExtract(
        row_data, 'GROSS_AMOUNT', 'Nullable(String)'
    ) AS gross_amount,

    JSONExtract(
        row_data, 'TAX_AMOUNT', 'Nullable(String)'
    ) AS tax_amount,

    JSONExtract(
        row_data, 'CURRENCY', 'Nullable(String)'
    ) AS currency,

    JSONExtract(
        row_data, 'ITEM_DESCRIPTION', 'Nullable(String)'
    ) AS item_description,

    JSONExtract(
        row_data, 'CREATE_USER_ID', 'Nullable(String)'
    ) AS create_user_id,

    JSONExtract(
        row_data, 'CREATE_DATE', 'Nullable(Int64)'
    ) AS create_date_ms,

    JSONExtract(
        row_data, 'UPDATE_USER_ID', 'Nullable(String)'
    ) AS update_user_id,

    JSONExtract(
        row_data, 'UPDATE_DATE', 'Nullable(Int64)'
    ) AS update_date_ms,

    operation_type AS operation,

    toUInt8(operation_type = 'd')
        AS is_deleted,

    JSONExtractString(
        message, 'payload', 'source', 'scn'
    ) AS source_scn,

    JSONExtractString(
        message, 'payload', 'source', 'commit_scn'
    ) AS source_commit_scn,

    JSONExtractString(
        message, 'payload', 'source', 'txId'
    ) AS source_tx_id,

    JSONExtract(
        message,
        'payload',
        'source',
        'commit_ts_ms',
        'Nullable(Int64)'
    ) AS source_commit_ts_ms,

    _topic AS kafka_topic,
    toUInt64(_partition) AS kafka_partition,
    toUInt64(_offset) AS kafka_offset,
    now64(3) AS ingested_at

FROM analytics.efrisdev_error_kafka_queue

WHERE operation_type IN ('c', 'u', 'd', 'r')
  AND row_data NOT IN ('', 'null');
