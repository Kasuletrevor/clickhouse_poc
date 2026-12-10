"""Read-only EFRIS Eye POC API. Keep behind an authenticated internal proxy."""
import asyncio
import json
import logging
import os
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import clickhouse_connect
import httpx
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import StreamingResponse

VIEW = "analytics.vw_efrisdev_error_analytics"
OUTCOME = "multiIf(trimBoth(return_code) = '00', 'success', empty(trimBoth(return_code)), 'unknown', 'failure')"
MASK = "if(length(tin) > 4, concat(repeat('*', length(tin)-4), right(tin,4)), '****')"
# Full identifiers are opt-in for the restricted SSH-tunnel POC only.
DETAILS = os.getenv("EYE_INTERNAL_DETAILS", "false").lower() == "true"
LOG = logging.getLogger("efris-eye")
DETAIL_COLUMNS = """,
    id, tin, device_no, item_description, return_msg, seller_reference_no,
    currency_raw, create_user_id, update_user_id, source_tx_id
""" if DETAILS else ""
ROWS = f"""SELECT kafka_topic, kafka_partition, kafka_offset,
  toString(event_time) AS event_time, {MASK} AS masked_tin,
  return_code, {OUTCOME} AS outcome, currency_normalized AS currency,
  toString(gross_amount) AS gross_amount, toString(tax_amount) AS tax_amount
  , toString(update_time) AS update_time, toString(source_commit_ts) AS source_commit_ts,
  toString(toTimeZone(ingested_at, 'Africa/Kampala')) AS ingested_at,
  operation, is_deleted, source_scn, source_commit_scn, cdc_latency_ms
  {DETAIL_COLUMNS}
  FROM {VIEW}"""

def query(sql, parameters=None):
    with clickhouse_connect.get_client(
        host=os.getenv("CH_HOST", "clickhouse"),
        port=int(os.getenv("CH_PORT", "8123")),
        username=os.getenv("CH_USER", "default"),
        password=os.getenv("CH_PASSWORD", ""),
        connect_timeout=5, send_receive_timeout=10,
        settings={"readonly": 1},
    ) as client:
        return list(client.query(sql, parameters=parameters).named_results())

def collect():
    metrics = query(f"""SELECT count() AS attempts,
        countIf({OUTCOME} = 'success') AS successes,
        countIf({OUTCOME} = 'failure') AS failures,
        countIf({OUTCOME} = 'unknown') AS unknown,
        uniqExact(tin) AS taxpayers,
        uniqExactIf(return_code, {OUTCOME} = 'failure') AS error_codes,
        toString(max(ingested_at)) AS last_ingested
        FROM {VIEW}""")[0]
    codes = query(f"""SELECT return_code, count() AS occurrences
        FROM {VIEW} WHERE {OUTCOME} = 'failure'
        GROUP BY return_code ORDER BY occurrences DESC LIMIT 10""")
    rows = query(ROWS + ' ORDER BY kafka_partition DESC, kafka_offset DESC LIMIT 100')
    error_catalog = query(f"""SELECT return_code, count() AS occurrences, uniqExact(tin) AS taxpayers,
        toString(max(event_time)) AS last_seen FROM {VIEW} WHERE {OUTCOME} = 'failure'
        GROUP BY return_code ORDER BY occurrences DESC, return_code""")
    health = {"clickhouse": "available", "connector": "unknown", "task": "unknown"}
    try:
        url = os.getenv("CONNECT_URL", "http://debezium:8083").rstrip("/")
        with httpx.Client(timeout=4, trust_env=False) as client:
            response = client.get(url + "/connectors/efris-test-cdc/status")
            response.raise_for_status()
            status = response.json()
        health["connector"] = status["connector"]["state"]
        tasks = status.get("tasks", [])
        health["task"] = "RUNNING" if tasks and all(t["state"] == "RUNNING" for t in tasks) else (
            "FAILED" if any(t["state"] == "FAILED" for t in tasks) else "unknown")
    except (httpx.HTTPError, KeyError, ValueError):
        pass
    return {"metrics": metrics, "codes": codes, "error_catalog": error_catalog, "transactions": rows, "health": health,
            "observed_at": datetime.now(timezone.utc).isoformat(),
            "stale": health["task"] != "RUNNING"}

async def poll(app):
    while True:
        try:
            snapshot = await asyncio.to_thread(collect)
            app.state.snapshot = snapshot
        except Exception:
            LOG.error("Snapshot collection failed")
            previous = app.state.snapshot
            app.state.snapshot = {**previous, "stale": True,
                "health": {**previous.get("health", {}), "clickhouse": "unavailable"},
                "observed_at": datetime.now(timezone.utc).isoformat()}
        app.state.sequence += 1
        await asyncio.sleep(5)

@asynccontextmanager
async def lifespan(app):
    app.state.snapshot = {"stale": True, "health": {"clickhouse": "unknown", "task": "unknown"}}
    app.state.sequence = 0
    app.state.options = {}
    app.state.options_sequence = -100
    app.state.query_slots = asyncio.Semaphore(4)
    app.state.options_lock = asyncio.Lock()
    app.state.feed = deque(maxlen=10000)
    app.state.feed_sequence = 0
    app.state.feed_ready = False
    app.state.feed_failed = True
    tasks = [asyncio.create_task(poll(app)), asyncio.create_task(poll_feed(app))]
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

app = FastAPI(title="EFRIS Eye", lifespan=lifespan)

@app.get("/health")
async def health():
    return {"status": "alive", "source": app.state.snapshot.get("health", {})}

@app.get("/api/v1/overview")
async def overview():
    return app.state.snapshot

@app.get("/api/v1/stream")
async def stream(request: Request):
    async def generate():
        last = -1
        while not await request.is_disconnected():
            sequence = app.state.sequence
            if sequence != last:
                # Full bounded snapshots intentionally simplify reconnect/catch-up.
                yield "event: snapshot\ndata: " + json.dumps(app.state.snapshot, default=str) + "\n\n"
                last = sequence
            else:
                yield ": heartbeat\n\n"
            await asyncio.sleep(2)
    return StreamingResponse(generate(), media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

def filtered_rows(filters, upper=None):
    clauses, params = date_clauses(filters)
    for key, column in {"tin": "tin", "device": "device_no", "code": "return_code",
                        "currency": "currency_normalized", "outcome": OUTCOME}.items():
        value = filters.get(key, "")
        if value and value != "all":
            if key in ("tin", "device") and not DETAILS:
                raise HTTPException(403, "Internal details disabled")
            clauses.append(f"({column}) = {{{key}:String}}")
            params[key] = value
    if filters.get("goods"):
        if not DETAILS:
            raise HTTPException(403, "Internal details disabled")
        clauses.append("positionCaseInsensitiveUTF8(ifNull(item_description, ''), {goods:String}) > 0")
        params["goods"] = filters["goods"]
    if upper is not None:
        clauses.append("kafka_partition = 0 AND kafka_offset <= {upper:UInt64}")
        params["upper"] = upper
    sql = ROWS + (" WHERE " + " AND ".join(clauses) if clauses else "")
    return query(sql + " ORDER BY kafka_partition DESC, kafka_offset DESC LIMIT 100", params)

def load_options():
    columns = {"codes": "return_code", "currencies": "currency_normalized"}
    if DETAILS:
        columns.update({"tins": "tin", "devices": "device_no"})
    return {key: [row["value"] for row in query(
        f"SELECT DISTINCT {column} AS value FROM {VIEW} WHERE notEmpty({column}) ORDER BY value LIMIT 5000"
    )] for key, column in columns.items()}

@app.get("/api/v1/filters")
async def filters():
    async with app.state.options_lock:
        if app.state.sequence - app.state.options_sequence >= 12:
            try:
                async with app.state.query_slots:
                    app.state.options = await asyncio.to_thread(load_options)
                app.state.options_sequence = app.state.sequence
            except Exception:
                LOG.error("Filter options refresh failed")
                if not app.state.options:
                    raise HTTPException(503, "Filter options unavailable")
        return {**app.state.options, "internal_details": DETAILS}

@app.get("/api/v1/live")
async def live(request: Request):
    filters = dict(request.query_params)
    allowed = {"tin", "device", "code", "currency", "outcome", "goods", "start", "end"}
    if any(k not in allowed or len(v) > 200 for k, v in filters.items()):
        raise HTTPException(422, "Invalid filter")
    date_clauses(filters)
    if not DETAILS and any(filters.get(k) for k in ("tin", "device", "goods")):
        raise HTTPException(403, "Internal details disabled")
    async def generate():
        last = None
        while not await request.is_disconnected():
            if not app.state.feed_ready or app.state.feed_failed:
                yield "event: unavailable\ndata: {}\n\n"
                await asyncio.sleep(2)
                continue
            # Reset on first connection, filter change, or bounded replay overrun.
            feed = app.state.feed
            if last is None or (feed and last < feed[0][0] - 1):
                boundary = app.state.feed_sequence
                upper = app.state.feed_offset
                try:
                    async with app.state.query_slots:
                        rows = [] if upper is None else await asyncio.to_thread(filtered_rows, filters, upper)
                    yield "event: records\ndata: " + json.dumps(rows, default=str) + "\n\n"
                    last = boundary
                except Exception:
                    LOG.error("Filtered initial collection failed")
                    yield "event: unavailable\ndata: {}\n\n"
            else:
                pending = [(seq, row) for seq, row in feed if seq > last]
                if pending:
                    last = pending[-1][0]
                    rows = [row for _, row in pending if matches(row, filters)]
                    if rows:
                        yield "event: delta\ndata: " + json.dumps(rows, default=str) + "\n\n"
                    else:
                        yield "event: ready\ndata: {}\n\n"
                else:
                    yield "event: ready\ndata: {}\n\n"
            await asyncio.sleep(2)
    return StreamingResponse(generate(), media_type="text/event-stream",
        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})


def matches(row, filters):
    if filters.get("start") or filters.get("end"):
        if not row.get("event_time"):
            return False
        event = datetime.fromisoformat(row["event_time"])
        if filters.get("start") and event < datetime.fromisoformat(filters["start"]):
            return False
        if filters.get("end") and event >= datetime.fromisoformat(filters["end"]):
            return False
    for key, column in {"tin": "tin", "device": "device_no", "code": "return_code",
                        "currency": "currency", "outcome": "outcome"}.items():
        value = filters.get(key, "")
        if value and value != "all" and row.get(column) != value:
            return False
    goods = filters.get("goods", "")
    return not goods or goods.lower() in (row.get("item_description") or "").lower()


async def poll_feed(app):
    """Shared single-partition collector; read batches in ascending offset order."""
    while True:
        try:
            if not app.state.feed_ready:
                partitions = await asyncio.to_thread(query,
                    f"SELECT DISTINCT kafka_partition FROM {VIEW}")
                if any(row["kafka_partition"] != 0 for row in partitions):
                    raise RuntimeError("Unsupported partition layout")
                latest = await asyncio.to_thread(query,
                    f"SELECT maxOrNull(kafka_offset) AS offset FROM {VIEW} WHERE kafka_partition = 0")
                app.state.feed_offset = latest[0]["offset"]
                # Empty source: use a separate initial query without an offset predicate.
                app.state.feed_ready = True
            offset = app.state.feed_offset
            sql = ROWS + " WHERE kafka_partition = 0"
            params = {}
            if offset is not None:
                sql += " AND kafka_offset > {offset:UInt64}"
                params["offset"] = offset
            rows = await asyncio.to_thread(query, sql + " ORDER BY kafka_offset ASC LIMIT 1000", params)
            for row in rows:
                if app.state.feed_offset is not None and row["kafka_offset"] <= app.state.feed_offset:
                    continue
                app.state.feed_offset = row["kafka_offset"]
                app.state.feed_sequence += 1
                app.state.feed.append((app.state.feed_sequence, row))
            app.state.feed_failed = False
            await asyncio.sleep(0.1 if len(rows) == 1000 else 2)
        except Exception:
            app.state.feed_failed = True
            LOG.error("Incremental feed collection failed")
            await asyncio.sleep(5)

def date_clauses(filters):
    """Absolute local EAT bounds, start inclusive and end exclusive."""
    clauses, params, bounds = [], {}, {}
    for key, op in (("start", ">="), ("end", "<")):
        value = filters.get(key)
        if not value:
            continue
        try:
            dt = datetime.fromisoformat(value)
            if dt.tzinfo is not None or len(value) < 16 or len(value) > 19 or dt.year < 1970 or dt.year > 2100:
                raise ValueError()
        except ValueError:
            raise HTTPException(422, "Use local EAT date and time")
        bounds[key] = dt
        params[key] = dt.strftime("%Y-%m-%d %H:%M:%S")
        clauses.append(f"event_time {op} toDateTime64({{{key}:String}}, 3, 'Africa/Kampala')")
    if "start" in bounds and "end" in bounds and bounds["start"] >= bounds["end"]:
        raise HTTPException(422, "End must be after start")
    return clauses, params


def taxpayer_data(tin, search, start, end):
    clauses, params = date_clauses({"start": start, "end": end})
    clauses.append("notEmpty(tin)")
    if tin:
        clauses.append("tin = {tin:String}")
        params["tin"] = tin
    elif search:
        clauses.append("position(tin, {search:String}) > 0")
        params["search"] = search
    where = " WHERE " + " AND ".join(clauses)
    source = " FROM " + VIEW + where
    failure = f"({OUTCOME}) = 'failure'"
    counts = f"count() AS attempts, countIf({failure}) AS failures, countIf(({OUTCOME}) = 'success') AS successes"
    if not tin:
        return {"directory": query(f"""SELECT tin, {counts},
            uniqExactIf(device_no, notEmpty(device_no)) AS devices,
            topKIf(1)(return_code, {failure}) AS dominant_errors,
            toString(maxOrNull(event_time)) AS last_seen
            {source} GROUP BY tin ORDER BY failures DESC, attempts DESC, tin LIMIT 500""", params)}
    summary = query(f"""SELECT {counts},
        uniqExactIf(device_no, notEmpty(device_no)) AS devices,
        uniqExactIf(return_code, {failure}) AS error_codes,
        uniqExactIf(seller_reference_no, notEmpty(seller_reference_no)) AS distinct_references,
        toString(maxOrNull(event_time)) AS last_seen {source}""", params)[0]
    repeated = query(f"""SELECT seller_reference_no, count() AS attempts,
        countIf({failure}) AS failures FROM {VIEW}{where}
        AND notEmpty(seller_reference_no) GROUP BY seller_reference_no
        HAVING attempts > 1 ORDER BY attempts DESC, seller_reference_no LIMIT 20""", params)
    repeated_count = query(f"""SELECT count() AS n FROM (
        SELECT seller_reference_no FROM {VIEW}{where} AND notEmpty(seller_reference_no)
        GROUP BY seller_reference_no HAVING count() > 1)""", params)[0]["n"]
    summary["repeated_references"] = repeated_count
    return {"summary": summary, "repeated": repeated,
        "activity": query(f"""SELECT toString(event_hour) AS period, {counts}
            {source} AND event_time IS NOT NULL GROUP BY event_hour ORDER BY event_hour DESC LIMIT 168""", params)[::-1],
        "errors": query(f"""SELECT return_code, count() AS occurrences
            {source} AND {failure} GROUP BY return_code ORDER BY occurrences DESC, return_code""", params),
        "devices": query(f"""SELECT device_no, {counts}, toString(maxOrNull(event_time)) AS last_seen
            {source} GROUP BY device_no ORDER BY failures DESC, attempts DESC LIMIT 100""", params),
        "goods": query(f"""SELECT item_description, count() AS occurrences
            {source} AND {failure} AND notEmpty(ifNull(item_description, ''))
            GROUP BY item_description ORDER BY occurrences DESC LIMIT 20""", params),
        "money": query(f"""SELECT currency_normalized AS currency, count() AS attempts,
            toString(sumOrNull(gross_amount)) AS attempted_gross,
            toString(sumOrNull(tax_amount)) AS attempted_tax,
            count(gross_amount) AS gross_available, count(tax_amount) AS tax_available
            {source} GROUP BY currency_normalized ORDER BY currency_normalized""", params)}


@app.get("/api/v1/taxpayers")
async def taxpayers(tin: str = "", search: str = "", start: str = "", end: str = ""):
    if not DETAILS:
        raise HTTPException(403, "Internal details disabled")
    if len(tin) > 200 or len(search) > 200:
        raise HTTPException(422, "Invalid taxpayer filter")
    date_clauses({"start": start, "end": end})
    try:
        async with app.state.query_slots:
            return await asyncio.to_thread(taxpayer_data, tin, search, start, end)
    except HTTPException:
        raise
    except Exception:
        LOG.error("Taxpayer analytics query failed")
        raise HTTPException(503, "Taxpayer analytics unavailable")
