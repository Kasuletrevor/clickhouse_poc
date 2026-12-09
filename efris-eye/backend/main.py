"""Read-only EFRIS Eye POC API. Keep behind an authenticated internal proxy."""
import asyncio
import json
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
# Do not expose raw return messages: they can contain identifiers.
ROWS = f"""SELECT kafka_topic, kafka_partition, kafka_offset,
  toString(event_time) AS event_time, {MASK} AS masked_tin,
  return_code, {OUTCOME} AS outcome
  FROM {VIEW} ORDER BY kafka_partition DESC, kafka_offset DESC LIMIT 100"""

def query(sql):
    with clickhouse_connect.get_client(
        host=os.getenv("CH_HOST", "clickhouse"),
        port=int(os.getenv("CH_PORT", "8123")),
        username=os.getenv("CH_USER", "default"),
        password=os.getenv("CH_PASSWORD", ""),
        connect_timeout=5, send_receive_timeout=10,
        settings={"readonly": 1},
    ) as client:
        return list(client.query(sql).named_results())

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
    rows = query(ROWS)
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
