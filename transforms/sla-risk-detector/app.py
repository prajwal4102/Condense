"""Transform 3 - SLA risk detector (the core of Last-Mile Pulse).

Runs a per-order state machine over the live ETA stream and emits an alert
only when an order's state CHANGES:

  ON_TIME -> AT_RISK (slack < AT_RISK_SEC) -> PREDICTED_LATE (slack < 0)
  -> BREACHED (promise time passed, not arrived)   ARRIVING (within geofence)

When an order degrades to AT_RISK / PREDICTED_LATE, it also looks up the
nearest idle rider (from the enriched stream) and emits a reassignment
suggestion - turning the alert into an action dispatch can take.

Input : TOPIC_ETA (per-order ETA events), TOPIC_ENRICHED (rider registry)
Output: OUTPUT_TOPIC (alerts: sla_state_change, reassign_suggestion)
"""

import json
import math
import os
import sys
import time

from confluent_kafka import Consumer, Producer, KafkaError

PREFIX = os.getenv("TEAM_PREFIX", "team")
TOPIC_ETA = os.getenv("TOPIC_ETA", f"{PREFIX}.eta")
TOPIC_ENRICHED = os.getenv("TOPIC_ENRICHED", f"{PREFIX}.enriched")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", f"{PREFIX}.alerts")
GROUP_ID = os.getenv("CONSUMER_GROUP", f"{PREFIX}.sla-risk")

AT_RISK_SEC = int(os.getenv("AT_RISK_SEC", "180"))       # slack below this => AT_RISK
ARRIVE_RADIUS_M = int(os.getenv("ARRIVE_RADIUS_M", "200"))
ORDER_TTL_SEC = 180                                       # purge silent orders

SEVERITY = {"ON_TIME": 0, "AT_RISK": 1, "PREDICTED_LATE": 2, "BREACHED": 3, "ARRIVING": 0}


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


class Detector:
    def __init__(self):
        self.order_state = {}   # order_id -> {"state", "last_seen", "arrived_emitted"}
        self.riders = {}        # rider_id -> {"lat","lng","active_count","zone","ts"}

        cconf = base_conf()
        cconf.update({"group.id": GROUP_ID, "auto.offset.reset": "latest",
                      "enable.auto.commit": True, "session.timeout.ms": 30000})
        self.consumer = Consumer(cconf)
        self.consumer.subscribe([TOPIC_ETA, TOPIC_ENRICHED])
        self.producer = Producer(base_conf())

    def emit(self, key, payload):
        try:
            self.producer.produce(OUTPUT_TOPIC, key=key.encode(), value=json.dumps(payload).encode())
        except BufferError:
            self.producer.poll(1)
            self.producer.produce(OUTPUT_TOPIC, key=key.encode(), value=json.dumps(payload).encode())
        self.producer.poll(0)

    def classify(self, ev, now):
        if ev.get("order_status") == "picked_up" and ev.get("distance_m", 1e9) <= ARRIVE_RADIUS_M:
            return "ARRIVING"
        if now > ev["promised_by"]:
            return "BREACHED"
        slack = ev.get("slack_seconds", 0)
        if slack < 0:
            return "PREDICTED_LATE"
        if slack < AT_RISK_SEC:
            return "AT_RISK"
        return "ON_TIME"

    def nearest_idle_rider(self, ev):
        dest = ev.get("dest") or {}
        best, best_d = None, None
        for rid, r in self.riders.items():
            if rid == ev.get("rider_id") or r.get("active_count", 1) != 0:
                continue
            if r.get("lat") is None:
                continue
            d = haversine_m(r["lat"], r["lng"], dest.get("lat", r["lat"]), dest.get("lng", r["lng"]))
            if best_d is None or d < best_d:
                best, best_d = rid, d
        return best, best_d

    def on_enriched(self, ev):
        rid = ev.get("rider_id")
        if rid:
            self.riders[rid] = {
                "lat": ev.get("lat"), "lng": ev.get("lng"),
                "active_count": ev.get("active_count", 0),
                "zone": ev.get("zone"), "ts": ev.get("ts"),
            }

    def on_eta(self, ev):
        oid = ev.get("order_id")
        if not oid or not ev.get("promised_by"):
            return
        now = int(time.time() * 1000)
        rec = self.order_state.setdefault(oid, {"state": "ON_TIME", "arrived_emitted": False})
        rec["last_seen"] = now
        new_state = self.classify(ev, now)
        prev = rec["state"]
        if new_state == prev:
            return
        if new_state == "ARRIVING" and rec["arrived_emitted"]:
            return
        rec["state"] = new_state
        if new_state == "ARRIVING":
            rec["arrived_emitted"] = True

        alert = {
            "type": "sla_state_change",
            "order_id": oid,
            "rider_id": ev.get("rider_id"),
            "zone": ev.get("zone"),
            "state": new_state,
            "prev_state": prev,
            "slack_seconds": ev.get("slack_seconds"),
            "eta_ts": ev.get("eta_ts"),
            "promised_by": ev["promised_by"],
            "distance_m": ev.get("distance_m"),
            "dest": ev.get("dest"),
            "ts": now,
        }
        self.emit(oid, alert)
        print(f"[sla] {oid}: {prev} -> {new_state} (slack={ev.get('slack_seconds')}s)")

        degraded = SEVERITY.get(new_state, 0) > SEVERITY.get(prev, 0)
        if degraded and new_state in ("AT_RISK", "PREDICTED_LATE"):
            rider, dist = self.nearest_idle_rider(ev)
            if rider is not None:
                self.emit(oid, {
                    "type": "reassign_suggestion",
                    "order_id": oid,
                    "zone": ev.get("zone"),
                    "from_rider": ev.get("rider_id"),
                    "suggested_rider": rider,
                    "suggested_rider_distance_m": int(dist) if dist is not None else None,
                    "order_status": ev.get("order_status"),
                    "slack_seconds": ev.get("slack_seconds"),
                    "ts": now,
                })
                print(f"[sla] suggest {oid}: {ev.get('rider_id')} -> {rider} ({int(dist or 0)} m away)")

    def purge(self):
        cutoff = int(time.time() * 1000) - ORDER_TTL_SEC * 1000
        stale = [oid for oid, r in self.order_state.items() if r.get("last_seen", 0) < cutoff]
        for oid in stale:
            del self.order_state[oid]

    def run(self):
        print(f"[sla] in={TOPIC_ETA},{TOPIC_ENRICHED} out={OUTPUT_TOPIC} group={GROUP_ID}")
        last_purge = time.time()
        while True:
            msg = self.consumer.poll(1.0)
            if time.time() - last_purge > 30:
                self.purge()
                last_purge = time.time()
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[sla] consumer error: {msg.error()}", file=sys.stderr)
                continue
            try:
                ev = json.loads(msg.value())
            except (json.JSONDecodeError, TypeError):
                continue
            try:
                if msg.topic() == TOPIC_ENRICHED:
                    self.on_enriched(ev)
                else:
                    self.on_eta(ev)
            except Exception as e:
                print(f"[sla] processing error: {e}", file=sys.stderr)


if __name__ == "__main__":
    Detector().run()
