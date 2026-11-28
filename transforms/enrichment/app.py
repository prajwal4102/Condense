"""Transform 1 - Enrichment.

Joins the live GPS stream with the order stream: every rider position event is
enriched with that rider's active orders (destination, promise time, status).

Input : TOPIC_GPS (rider positions), TOPIC_ORDERS (order lifecycle)
Output: OUTPUT_TOPIC (enriched rider events)

State is in-memory (hackathon scope): on restart it rebuilds from new events;
orders already in flight before the restart are picked up again as soon as
their next order/GPS events arrive.
"""

import json
import os
import sys
import time

from confluent_kafka import Consumer, Producer, KafkaError

PREFIX = os.getenv("TEAM_PREFIX", "team")
TOPIC_GPS = os.getenv("TOPIC_GPS", f"{PREFIX}.gps-events")
TOPIC_ORDERS = os.getenv("TOPIC_ORDERS", f"{PREFIX}.order-events")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", f"{PREFIX}.enriched")
GROUP_ID = os.getenv("CONSUMER_GROUP", f"{PREFIX}.enrichment")

ACTIVE_STATUSES = {"assigned", "picked_up"}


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


class Enricher:
    def __init__(self):
        self.orders = {}        # order_id -> order record
        self.rider_orders = {}  # rider_id -> set of order_ids

        cconf = base_conf()
        cconf.update({"group.id": GROUP_ID, "auto.offset.reset": "latest",
                      "enable.auto.commit": True, "session.timeout.ms": 30000})
        self.consumer = Consumer(cconf)
        self.consumer.subscribe([TOPIC_GPS, TOPIC_ORDERS])
        self.producer = Producer(base_conf())

    def on_order(self, ev):
        oid = ev.get("order_id")
        etype = ev.get("type")
        if not oid or not etype:
            return
        if etype == "delivered":
            rec = self.orders.pop(oid, None)
            if rec and rec.get("rider_id"):
                self.rider_orders.get(rec["rider_id"], set()).discard(oid)
            return
        rec = self.orders.setdefault(oid, {"order_id": oid})
        prev_rider = rec.get("rider_id")
        for field in ("zone", "dest", "store", "promised_by"):
            if ev.get(field) is not None:
                rec[field] = ev[field]
        if etype == "order_created":
            rec["status"] = "created"
        if etype == "assigned":
            rec["status"] = "assigned"
        elif etype == "picked_up":
            rec["status"] = "picked_up"
            rec["picked_up_ts"] = ev.get("ts")
        rider = ev.get("rider_id")
        if rider:
            if prev_rider and prev_rider != rider:
                self.rider_orders.get(prev_rider, set()).discard(oid)
            rec["rider_id"] = rider
            self.rider_orders.setdefault(rider, set()).add(oid)

    def on_gps(self, ev):
        rider = ev.get("rider_id")
        if not rider:
            return
        active = []
        for oid in sorted(self.rider_orders.get(rider, set())):
            rec = self.orders.get(oid)
            if rec and rec.get("status") in ACTIVE_STATUSES and rec.get("dest"):
                active.append({
                    "order_id": oid,
                    "zone": rec.get("zone"),
                    "dest": rec["dest"],
                    "store": rec.get("store"),
                    "promised_by": rec.get("promised_by"),
                    "status": rec["status"],
                })
        out = {
            "rider_id": rider,
            "lat": ev.get("lat"), "lng": ev.get("lng"),
            "speed_kmh": ev.get("speed_kmh"),
            "zone": ev.get("zone"),
            "rider_status": ev.get("status"),
            "active_count": len(active),
            "orders": active,
            "ts": ev.get("ts", int(time.time() * 1000)),
        }
        try:
            self.producer.produce(OUTPUT_TOPIC, key=rider.encode(), value=json.dumps(out).encode())
        except BufferError:
            self.producer.poll(1)
            self.producer.produce(OUTPUT_TOPIC, key=rider.encode(), value=json.dumps(out).encode())
        self.producer.poll(0)

    def run(self):
        print(f"[enrichment] in={TOPIC_GPS},{TOPIC_ORDERS} out={OUTPUT_TOPIC} group={GROUP_ID}")
        while True:
            msg = self.consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[enrichment] consumer error: {msg.error()}", file=sys.stderr)
                continue
            try:
                ev = json.loads(msg.value())
            except (json.JSONDecodeError, TypeError):
                continue
            try:
                if msg.topic() == TOPIC_ORDERS:
                    self.on_order(ev)
                else:
                    self.on_gps(ev)
            except Exception as e:
                print(f"[enrichment] processing error: {e}", file=sys.stderr)


if __name__ == "__main__":
    Enricher().run()
