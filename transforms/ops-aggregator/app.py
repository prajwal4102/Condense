"""Transform 4 - Ops aggregator.

Tumbling-window (WINDOW_SEC) statistics per zone over the ETA and alert
streams, plus a dynamic promise recommendation per zone: if a zone is running
behind, new checkout promises for that zone should be longer.

Input : TOPIC_ETA (per-order ETA events), TOPIC_ALERTS (state changes)
Output: OUTPUT_TOPIC (zone_stats + fleet_stats snapshots per window)
"""

import json
import os
import sys
import time
from collections import defaultdict

from confluent_kafka import Consumer, Producer, KafkaError

PREFIX = os.getenv("TEAM_PREFIX", "team")
TOPIC_ETA = os.getenv("TOPIC_ETA", f"{PREFIX}.eta")
TOPIC_ALERTS = os.getenv("TOPIC_ALERTS", f"{PREFIX}.alerts")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", f"{PREFIX}.analytics")
GROUP_ID = os.getenv("CONSUMER_GROUP", f"{PREFIX}.ops-aggregator")

WINDOW_SEC = int(os.getenv("WINDOW_SEC", "30"))
BASE_PROMISE_MIN = float(os.getenv("BASE_PROMISE_MIN", "10"))
TARGET_SLACK_SEC = 120  # aim to quote promises that leave ~2 min of slack
MAX_PROMISE_MIN = 30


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


def new_window():
    return {
        "order_slack": {},                       # order_id -> latest slack (s)
        "order_zone": {},                        # order_id -> zone
        "alerts": defaultdict(int),              # zone -> alert count
        "suggestions": defaultdict(int),         # zone -> suggestion count
    }


def recommend_promise_min(avg_slack):
    """More delay (negative slack) => longer promise, clamped to MAX."""
    extra_min = max(0.0, (TARGET_SLACK_SEC - avg_slack) / 60.0)
    return round(min(MAX_PROMISE_MIN, BASE_PROMISE_MIN + extra_min), 1)


def close_window(producer, win, start_ms, end_ms):
    zones = defaultdict(lambda: {"slacks": [], "alerts": 0, "suggestions": 0})
    for oid, slack in win["order_slack"].items():
        zone = win["order_zone"].get(oid) or "unknown"
        zones[zone]["slacks"].append(slack)
    for zone, n in win["alerts"].items():
        zones[zone or "unknown"]["alerts"] = n
    for zone, n in win["suggestions"].items():
        zones[zone or "unknown"]["suggestions"] = n

    all_slacks = []
    for zone, z in sorted(zones.items()):
        slacks = z["slacks"]
        all_slacks.extend(slacks)
        avg = (sum(slacks) / len(slacks)) if slacks else None
        snapshot = {
            "type": "zone_stats",
            "zone": zone,
            "window_start": start_ms,
            "window_end": end_ms,
            "orders_tracked": len(slacks),
            "avg_slack_sec": round(avg) if avg is not None else None,
            "min_slack_sec": min(slacks) if slacks else None,
            "at_risk_orders": sum(1 for s in slacks if 0 <= s < 180),
            "predicted_late_orders": sum(1 for s in slacks if s < 0),
            "alerts": z["alerts"],
            "reassign_suggestions": z["suggestions"],
            "recommended_promise_min": recommend_promise_min(avg) if avg is not None else BASE_PROMISE_MIN,
            "ts": end_ms,
        }
        producer.produce(OUTPUT_TOPIC, key=zone.encode(), value=json.dumps(snapshot).encode())

    fleet = {
        "type": "fleet_stats",
        "window_start": start_ms,
        "window_end": end_ms,
        "orders_tracked": len(all_slacks),
        "on_time_pct": round(100 * sum(1 for s in all_slacks if s >= 0) / len(all_slacks)) if all_slacks else None,
        "avg_slack_sec": round(sum(all_slacks) / len(all_slacks)) if all_slacks else None,
        "ts": end_ms,
    }
    producer.produce(OUTPUT_TOPIC, key=b"fleet", value=json.dumps(fleet).encode())
    producer.poll(0)
    print(f"[agg] window closed: {len(all_slacks)} orders, zones={list(zones)}")


def main():
    cconf = base_conf()
    cconf.update({"group.id": GROUP_ID, "auto.offset.reset": "latest",
                  "enable.auto.commit": True, "session.timeout.ms": 30000})
    consumer = Consumer(cconf)
    consumer.subscribe([TOPIC_ETA, TOPIC_ALERTS])
    producer = Producer(base_conf())
    print(f"[agg] in={TOPIC_ETA},{TOPIC_ALERTS} out={OUTPUT_TOPIC} window={WINDOW_SEC}s")

    win = new_window()
    win_start = time.time()

    while True:
        msg = consumer.poll(1.0)
        now = time.time()
        if now - win_start >= WINDOW_SEC:
            try:
                close_window(producer, win, int(win_start * 1000), int(now * 1000))
            except Exception as e:
                print(f"[agg] window error: {e}", file=sys.stderr)
            win = new_window()
            win_start = now
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                print(f"[agg] consumer error: {msg.error()}", file=sys.stderr)
            continue
        try:
            ev = json.loads(msg.value())
        except (json.JSONDecodeError, TypeError):
            continue
        if msg.topic() == TOPIC_ETA:
            oid = ev.get("order_id")
            if oid and ev.get("slack_seconds") is not None:
                win["order_slack"][oid] = ev["slack_seconds"]
                win["order_zone"][oid] = ev.get("zone")
        else:
            if ev.get("type") == "sla_state_change":
                win["alerts"][ev.get("zone")] += 1
            elif ev.get("type") == "reassign_suggestion":
                win["suggestions"][ev.get("zone")] += 1


if __name__ == "__main__":
    main()
