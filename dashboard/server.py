"""Last-Mile Pulse dispatch dashboard server.

Consumes the pipeline's output topics and streams every event to the browser
over a WebSocket. Also:
  - POST /api/reassign publishes an `assigned` order event back to Kafka
    (closing the loop: suggestion -> one click -> pipeline sees the change)
  - an ops "copilot" summary every COPILOT_INTERVAL_SEC (rule-based by
    default; polished by the Claude API if ANTHROPIC_API_KEY is set)

Run:  uvicorn server:app --port 8000   (from the dashboard/ directory)
"""

import asyncio
import json
import os
import threading
import time
from collections import deque
from pathlib import Path

from confluent_kafka import Consumer, Producer, KafkaError
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse

try:
    from dotenv import load_dotenv
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
except ImportError:
    pass

PREFIX = os.environ["TEAM_PREFIX"]
TOPICS = {
    f"{PREFIX}.gps-events": "gps",
    f"{PREFIX}.order-events": "order",
    f"{PREFIX}.alerts": "alert",
    f"{PREFIX}.analytics": "analytics",
}
ORDER_TOPIC = f"{PREFIX}.order-events"
GROUP_ID = os.getenv("CONSUMER_GROUP", f"{PREFIX}.dashboard")
COPILOT_INTERVAL_SEC = int(os.getenv("COPILOT_INTERVAL_SEC", "60"))
COPILOT_MODEL = os.getenv("COPILOT_MODEL", "claude-opus-5-5")
STATIC_DIR = Path(__file__).resolve().parent / "static"


def base_conf():
    conf = {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "security.protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL"),
        "reconnect.backoff.ms": 500,
        "reconnect.backoff.max.ms": 10000,
        "socket.keepalive.enable": True,
    }
    if conf["security.protocol"].upper().startswith("SASL"):
        conf["sasl.mechanism"] = os.getenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512")
        conf["sasl.username"] = os.environ["KAFKA_SASL_USERNAME"]
        conf["sasl.password"] = os.environ["KAFKA_SASL_PASSWORD"]
    return conf


app = FastAPI(title="Last-Mile Pulse")
clients: set[WebSocket] = set()
event_queue: asyncio.Queue = asyncio.Queue()
main_loop: asyncio.AbstractEventLoop | None = None

recent_alerts = deque(maxlen=40)
latest_analytics: dict[str, dict] = {}
producer = Producer(base_conf())


def consumer_thread():
    conf = base_conf()
    conf.update({"group.id": GROUP_ID, "auto.offset.reset": "latest",
                 "enable.auto.commit": True, "session.timeout.ms": 30000})
    consumer = Consumer(conf)
    consumer.subscribe(list(TOPICS))
    print(f"[dash] consuming {list(TOPICS)}")
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                print(f"[dash] consumer error: {msg.error()}")
            continue
        try:
            data = json.loads(msg.value())
        except (json.JSONDecodeError, TypeError):
            continue
        kind = TOPICS.get(msg.topic(), "unknown")
        if kind == "alert":
            recent_alerts.append(data)
        elif kind == "analytics" and data.get("type") == "zone_stats":
            latest_analytics[data.get("zone", "unknown")] = data
        elif kind == "analytics" and data.get("type") == "fleet_stats":
            latest_analytics["__fleet__"] = data
        if main_loop is not None:
            asyncio.run_coroutine_threadsafe(event_queue.put({"topic": kind, "data": data}), main_loop)


async def broadcaster():
    while True:
        item = await event_queue.get()
        text = json.dumps(item)
        dead = []
        for ws in clients:
            try:
                await ws.send_text(text)
            except Exception:
                dead.append(ws)
        for ws in dead:
            clients.discard(ws)


# ------------------------------------------------------------- copilot -----
def rule_based_summary():
    fleet = latest_analytics.get("__fleet__", {})
    lines = []
    if fleet.get("orders_tracked"):
        lines.append(f"Fleet: {fleet['orders_tracked']} active orders, "
                     f"{fleet.get('on_time_pct', '?')}% on time.")
    worst = None
    for zone, z in latest_analytics.items():
        if zone == "__fleet__" or not z.get("orders_tracked"):
            continue
        risky = (z.get("at_risk_orders") or 0) + (z.get("predicted_late_orders") or 0)
        if risky and (worst is None or risky > worst[1]):
            worst = (zone, risky, z)
    if worst:
        zone, risky, z = worst
        lines.append(f"{zone} is the hotspot: {risky} order(s) at risk, "
                     f"avg slack {z.get('avg_slack_sec')}s. "
                     f"Recommend quoting {z.get('recommended_promise_min')} min at checkout.")
    n_sugg = sum(1 for a in recent_alerts if a.get("type") == "reassign_suggestion")
    if n_sugg:
        lines.append(f"{n_sugg} reassignment suggestion(s) pending in the last window.")
    return " ".join(lines) or "All quiet: no active orders tracked yet."


def llm_summary(base_text):
    """Optional polish via the Claude API. Falls back to the rule-based text."""
    if not os.getenv("ANTHROPIC_API_KEY"):
        return base_text
    try:
        import anthropic
        client = anthropic.Anthropic()
        snapshot = json.dumps({"zones": {k: v for k, v in latest_analytics.items() if k != "__fleet__"},
                               "fleet": latest_analytics.get("__fleet__"),
                               "recent_alerts": list(recent_alerts)[-10:]}, default=str)
        response = client.beta.messages.create(
            model=COPILOT_MODEL,
            max_tokens=300,
            betas=["server-side-fallback-2026-07-01"],
            fallbacks="default",
            system=("You are the ops copilot for a last-mile delivery dispatch dashboard. "
                    "In 2-3 short sentences, tell the dispatch manager what matters right now "
                    "and the single most useful action. Plain text, no markdown."),
            messages=[{"role": "user", "content": f"Live pipeline snapshot:\n{snapshot}"}],
        )
        if response.stop_reason == "refusal":
            return base_text
        text = "".join(b.text for b in response.content if b.type == "text").strip()
        return text or base_text
    except Exception as e:
        print(f"[copilot] LLM unavailable, using rule-based summary: {e}")
        return base_text


async def copilot_loop():
    while True:
        await asyncio.sleep(COPILOT_INTERVAL_SEC)
        base = rule_based_summary()
        text = await asyncio.to_thread(llm_summary, base)
        await event_queue.put({"topic": "copilot", "data": {"text": text, "ts": int(time.time() * 1000)}})


# ------------------------------------------------------------- routes ------
@app.on_event("startup")
async def startup():
    global main_loop
    main_loop = asyncio.get_running_loop()
    threading.Thread(target=consumer_thread, daemon=True).start()
    asyncio.create_task(broadcaster())
    asyncio.create_task(copilot_loop())


@app.get("/")
async def index():
    return FileResponse(STATIC_DIR / "index.html")


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    try:
        while True:
            await ws.receive_text()  # keepalive pings from the client
    except WebSocketDisconnect:
        clients.discard(ws)


@app.post("/api/reassign")
async def reassign(payload: dict):
    order_id = payload.get("order_id")
    to_rider = payload.get("to_rider")
    if not order_id or not to_rider:
        return {"ok": False, "error": "order_id and to_rider required"}
    event = {"type": "assigned", "order_id": order_id, "rider_id": to_rider,
             "reassigned": True, "ts": int(time.time() * 1000)}
    producer.produce(ORDER_TOPIC, key=order_id.encode(), value=json.dumps(event).encode())
    producer.poll(0)
    print(f"[dash] reassigned {order_id} -> {to_rider}")
    return {"ok": True}
