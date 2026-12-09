
CREATE TABLE IF NOT EXISTS analytics.raw_efrisdev_error_cdc
(
    -- EFRIS business fields
    id String,
    tin String,
    device_no String,
    seller_reference_no String,
    return_code String,
    return_msg Nullable(String),
    gross_amount Nullable(String),
    tax_amount Nullable(String),
    currency Nullable(String),
    item_description Nullable(String),
    create_user_id Nullable(String),
    create_date_ms Nullable(Int64),
    update_user_id Nullable(String),
    update_date_ms Nullable(Int64),

    -- CDC metadata
    operation LowCardinality(String),
    is_deleted UInt8,
    source_scn String,
    source_commit_scn String,
    source_tx_id String,
    source_commit_ts_ms Nullable(Int64),

    -- Kafka lineage
    kafka_topic LowCardinality(String),
    kafka_partition UInt64,
    kafka_offset UInt64,
    ingested_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (kafka_topic, kafka_partition, kafka_offset);
