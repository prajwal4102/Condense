"""Transform 2 - Live ETA engine.

Consumes enriched rider events and emits a live ETA + slack for every active
order the rider is carrying or has queued.

  slack_seconds = promised_by - (now + travel_time)

Travel time uses a rolling average of the rider's recent speed (floored so a
momentary stop doesn't produce an infinite ETA). Orders not yet picked up get
the detour cost: current position -> store -> destination + handling time.

Input : INPUT_TOPIC  (enriched rider events)
Output: OUTPUT_TOPIC (per-order ETA events)
"""

import json
import math
import os
import sys
import time
from collections import defaultdict, deque

from confluent_kafka import Consumer, Producer, KafkaError

PREFIX = os.getenv("TEAM_PREFIX", "team")
INPUT_TOPIC = os.getenv("INPUT_TOPIC", f"{PREFIX}.enriched")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", f"{PREFIX}.eta")
GROUP_ID = os.getenv("CONSUMER_GROUP", f"{PREFIX}.eta-engine")

MIN_SPEED_KMH = 4.0      # floor so a stopped rider still gets a finite ETA
FALLBACK_SPEED_KMH = 18.0
HANDLING_SEC = 60        # store pickup handling time for queued orders
SPEED_WINDOW = 10        # rolling window of recent speed samples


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


def haversine_m(lat1, lon1, lat2, lon2):
    p1, l1, p2, l2 = map(math.radians, (lat1, lon1, lat2, lon2))
    h = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin((l2 - l1) / 2) ** 2
    return 6371000 * 2 * math.asin(math.sqrt(h))


def main():
    speeds = defaultdict(lambda: deque(maxlen=SPEED_WINDOW))

    cconf = base_conf()
    cconf.update({"group.id": GROUP_ID, "auto.offset.reset": "latest",
                  "enable.auto.commit": True, "session.timeout.ms": 30000})
    consumer = Consumer(cconf)
    consumer.subscribe([INPUT_TOPIC])
    producer = Producer(base_conf())
    print(f"[eta] in={INPUT_TOPIC} out={OUTPUT_TOPIC} group={GROUP_ID}")

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                print(f"[eta] consumer error: {msg.error()}", file=sys.stderr)
            continue
        try:
            ev = json.loads(msg.value())
        except (json.JSONDecodeError, TypeError):
            continue

        rider = ev.get("rider_id")
        lat, lng = ev.get("lat"), ev.get("lng")
        if rider is None or lat is None or lng is None:
            continue

        sp = ev.get("speed_kmh") or 0.0
        if sp > 0.5:
            speeds[rider].append(sp)
        samples = speeds[rider]
        avg_kmh = (sum(samples) / len(samples)) if samples else FALLBACK_SPEED_KMH
        avg_mps = max(avg_kmh, MIN_SPEED_KMH) / 3.6

        now = int(time.time() * 1000)
        for o in ev.get("orders", []):
            dest, store = o.get("dest"), o.get("store")
            if not dest or not o.get("promised_by"):
                continue
            if o.get("status") == "picked_up":
                dist = haversine_m(lat, lng, dest["lat"], dest["lng"])
                travel_sec = dist / avg_mps
            else:  # assigned, still needs store pickup: pos -> store -> dest
                d1 = haversine_m(lat, lng, store["lat"], store["lng"]) if store else 0.0
                d2 = haversine_m(store["lat"], store["lng"], dest["lat"], dest["lng"]) if store else \
                    haversine_m(lat, lng, dest["lat"], dest["lng"])
                dist = d1 + d2
                travel_sec = dist / avg_mps + HANDLING_SEC
            eta_ts = now + int(travel_sec * 1000)
            out = {
                "order_id": o["order_id"],
                "rider_id": rider,
                "zone": o.get("zone") or ev.get("zone"),
                "order_status": o.get("status"),
                "rider": {"lat": lat, "lng": lng},
                "dest": dest,
                "promised_by": o["promised_by"],
                "eta_ts": eta_ts,
                "slack_seconds": int((o["promised_by"] - eta_ts) / 1000),
                "distance_m": int(dist),
                "avg_speed_kmh": round(avg_kmh, 1),
                "ts": now,
            }
            try:
                producer.produce(OUTPUT_TOPIC, key=o["order_id"].encode(), value=json.dumps(out).encode())
            except BufferError:
                producer.poll(1)
                producer.produce(OUTPUT_TOPIC, key=o["order_id"].encode(), value=json.dumps(out).encode())
        producer.poll(0)


if __name__ == "__main__":
    main()
