"""Read-only EFRIS Eye POC API. Keep behind an authenticated internal proxy."""
import asyncio
import json
import logging
import os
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
DETAIL_COLUMNS = ", tin, device_no, item_description, return_msg, seller_reference_no" if DETAILS else ""
ROWS = f"""SELECT kafka_topic, kafka_partition, kafka_offset,
  toString(event_time) AS event_time, {MASK} AS masked_tin,
  return_code, {OUTCOME} AS outcome, currency_normalized AS currency,
  toString(gross_amount) AS gross_amount, toString(tax_amount) AS tax_amount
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
    return {"metrics": metrics, "codes": codes, "transactions": rows, "health": health,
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
    task = asyncio.create_task(poll(app))
    try:
        yield
    finally:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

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

def filtered_rows(filters):
    clauses, params = [], {}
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
    allowed = {"tin", "device", "code", "currency", "outcome", "goods"}
    if any(k not in allowed or len(v) > 200 for k, v in filters.items()):
        raise HTTPException(422, "Invalid filter")
    if not DETAILS and any(filters.get(k) for k in ("tin", "device", "goods")):
        raise HTTPException(403, "Internal details disabled")
    async def generate():
        last = -1
        while not await request.is_disconnected():
            sequence = app.state.sequence
            if sequence != last:
                try:
                    async with app.state.query_slots:
                        rows = await asyncio.to_thread(filtered_rows, filters)
                    yield "event: records\ndata: " + json.dumps(rows, default=str) + "\n\n"
                except Exception:
                    LOG.error("Filtered collection failed")
                    yield "event: unavailable\ndata: {}\n\n"
                last = sequence
            else:
                yield ": heartbeat\n\n"
            await asyncio.sleep(2)
    return StreamingResponse(generate(), media_type="text/event-stream",
        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})
