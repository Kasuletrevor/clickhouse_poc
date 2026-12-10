-- EFRIS TEST: Oracle NUMBER(24,8) uses signed big-endian Kafka Connect Decimal bytes.
-- Keep raw values intact; do not change connector decimal mode without revising decoding.
-- Oracle CREATE_DATE/UPDATE_DATE encode Kampala wall time as UTC; correct only these fields.
-- Commit and ingestion timestamps remain untouched; clock skew requires separate remediation.
CREATE OR REPLACE VIEW analytics.vw_efrisdev_error_analytics AS
SELECT
    r.id,
    r.tin,
    r.device_no,
    r.seller_reference_no,
    r.return_code,
    r.return_msg,

    CAST(
        if(
            length(tryBase64Decode(ifNull(r.gross_amount, ''))) BETWEEN 1 AND 11,
            divideDecimal(
                toDecimal128(
                    reinterpretAsInt128(
                        reverse(
                            concat(
                                repeat(
                                    if(hex(substring(tryBase64Decode(ifNull(r.gross_amount, '')), 1, 1)) >= '80',
                                       unhex('FF'), unhex('00')),
                                    greatest(16 - toInt64(length(tryBase64Decode(ifNull(r.gross_amount, '')))), 0)
                                ),
                                tryBase64Decode(ifNull(r.gross_amount, ''))
                            )
                        )
                    ), 0
                ),
                toDecimal128(100000000, 0), 8
            ),
            NULL
        ),
        'Nullable(Decimal(38,8))'
    ) AS gross_amount,
    CAST(
        if(
            length(tryBase64Decode(ifNull(r.tax_amount, ''))) BETWEEN 1 AND 11,
            divideDecimal(
                toDecimal128(
                    reinterpretAsInt128(
                        reverse(
                            concat(
                                repeat(
                                    if(hex(substring(tryBase64Decode(ifNull(r.tax_amount, '')), 1, 1)) >= '80',
                                       unhex('FF'), unhex('00')),
                                    greatest(16 - toInt64(length(tryBase64Decode(ifNull(r.tax_amount, '')))), 0)
                                ),
                                tryBase64Decode(ifNull(r.tax_amount, ''))
                            )
                        )
                    ), 0
                ),
                toDecimal128(100000000, 0), 8
            ),
            NULL
        ),
        'Nullable(Decimal(38,8))'
    ) AS tax_amount,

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
        r.create_date_ms - 10800000, 'Africa/Kampala'
    ) AS event_time,

    toDate(event_time) AS event_date,
    toStartOfHour(event_time) AS event_hour,
    toStartOfMinute(event_time) AS event_minute,

    r.update_user_id,

    fromUnixTimestamp64Milli(
        r.update_date_ms - 10800000, 'Africa/Kampala'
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
