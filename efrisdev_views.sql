CREATE OR REPLACE VIEW analytics.vw_efrisdev_error_analytics AS
SELECT
    r.id,
    r.tin,
    r.device_no,
    r.seller_reference_no,
    r.return_code,
    r.return_msg,

    toDecimal128OrNull(r.gross_amount, 8) AS gross_amount,
    toDecimal128OrNull(r.tax_amount, 8) AS tax_amount,

    r.currency AS currency_raw,

    multiIf(
        upper(trimBoth(ifNull(r.currency, ''))) IN
            ('UGX', 'UUGX', 'UGUGX', 'USH'), 'UGX',
        upper(trimBoth(ifNull(r.currency, ''))) = 'USD', 'USD',
        empty(trimBoth(ifNull(r.currency, ''))), 'UNKNOWN',
        upper(trimBoth(ifNull(r.currency, '')))
    ) AS currency_normalized,

    r.item_description,
    r.create_user_id,

    fromUnixTimestamp64Milli(
        r.create_date_ms, 'Africa/Kampala'
    ) AS event_time,

    toDate(event_time) AS event_date,
    toStartOfHour(event_time) AS event_hour,
    toStartOfMinute(event_time) AS event_minute,

    r.update_user_id,

    fromUnixTimestamp64Milli(
        r.update_date_ms, 'Africa/Kampala'
    ) AS update_time,

    r.operation,
    r.is_deleted,
    r.source_scn,
    r.source_commit_scn,
    r.source_tx_id,

    fromUnixTimestamp64Milli(
        r.source_commit_ts_ms, 'Africa/Kampala'
    ) AS source_commit_ts,

    r.kafka_topic,
    r.kafka_partition,
    r.kafka_offset,
    r.ingested_at,

    dateDiff(
        'millisecond',
        source_commit_ts,
        r.ingested_at
    ) AS cdc_latency_ms

FROM analytics.raw_efrisdev_error_cdc AS r

WHERE r.operation IN ('c', 'r')
  AND r.is_deleted = 0;
