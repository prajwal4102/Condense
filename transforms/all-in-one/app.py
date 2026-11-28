"""Last-Mile Pulse - ALL-IN-ONE TRANSFORM for Condense (single file).

One deployable block that performs the full processing chain:

  1. ENRICH   join live GPS with the order stream
  2. ETA      rolling-speed + haversine -> live ETA & slack per order
  3. SLA      per-order state machine (ON_TIME -> AT_RISK -> PREDICTED_LATE ->
              BREACHED, geofenced ARRIVING) + nearest-idle-rider reassignment
  4. ANALYTICS tumbling-window per-zone stats + dynamic promise recommendation

Input topics  : TOPIC_GPS (<prefix>.gps-events), TOPIC_ORDERS (<prefix>.order-events)
Output topics : TOPIC_ENRICHED (<prefix>.enriched)  - enriched rider events
                TOPIC_ETA      (<prefix>.eta)       - per-order ETA events
                TOPIC_ALERTS   (<prefix>.alerts)    - state changes + suggestions
                TOPIC_ANALYTICS(<prefix>.analytics) - zone_stats + fleet_stats

Prefer the four separate transforms (transforms/enrichment, eta-engine,
sla-risk-detector, ops-aggregator) for the richer pipeline canvas; this file is
the fast-deploy fallback with identical event schemas, so the dashboard works
with either.

Environment variables:
  KAFKA_BOOTSTRAP_SERVERS, KAFKA_SECURITY_PROTOCOL (SASL_SSL),
  KAFKA_SASL_MECHANISM (SCRAM-SHA-512), KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD
  TEAM_PREFIX                e.g. byte-runners
  TOPIC_* overrides          see above
  CONSUMER_GROUP             default <prefix>.all-in-one
  AT_RISK_SEC=180  ARRIVE_RADIUS_M=200  WINDOW_SEC=30
  BASE_PROMISE_MIN=10  MIN_SPEED_KMH=4  FALLBACK_SPEED_KMH=18  HANDLING_SEC=60
"""

import json
import math
import os
import sys
import time
from collections import defaultdict, deque

from confluent_kafka import Consumer, Producer, KafkaError

PREFIX = os.environ["TEAM_PREFIX"]
TOPIC_GPS = os.getenv("TOPIC_GPS", f"{PREFIX}.gps-events")
TOPIC_ORDERS = os.getenv("TOPIC_ORDERS", f"{PREFIX}.order-events")
TOPIC_ENRICHED = os.getenv("TOPIC_ENRICHED", f"{PREFIX}.enriched")
TOPIC_ETA = os.getenv("TOPIC_ETA", f"{PREFIX}.eta")
TOPIC_ALERTS = os.getenv("TOPIC_ALERTS", f"{PREFIX}.alerts")
TOPIC_ANALYTICS = os.getenv("TOPIC_ANALYTICS", f"{PREFIX}.analytics")
GROUP_ID = os.getenv("CONSUMER_GROUP", f"{PREFIX}.all-in-one")

AT_RISK_SEC = int(os.getenv("AT_RISK_SEC", "180"))
ARRIVE_RADIUS_M = int(os.getenv("ARRIVE_RADIUS_M", "200"))
WINDOW_SEC = int(os.getenv("WINDOW_SEC", "30"))
BASE_PROMISE_MIN = float(os.getenv("BASE_PROMISE_MIN", "10"))
MIN_SPEED_KMH = float(os.getenv("MIN_SPEED_KMH", "4"))
FALLBACK_SPEED_KMH = float(os.getenv("FALLBACK_SPEED_KMH", "18"))
HANDLING_SEC = int(os.getenv("HANDLING_SEC", "60"))

MAX_PROMISE_MIN = 30
TARGET_SLACK_SEC = 120
ORDER_TTL_SEC = 180
ACTIVE_STATUSES = {"assigned", "picked_up"}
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


class Pipeline:
    def __init__(self):
        # stage 1: enrichment state
        self.orders = {}                 # order_id -> order record
        self.rider_orders = defaultdict(set)
        # stage 2: eta state
        self.speeds = defaultdict(lambda: deque(maxlen=10))
        # stage 3: sla state
        self.order_state = {}            # order_id -> {"state", "last_seen", "arrived_emitted"}
        self.riders = {}                 # rider_id -> {"lat","lng","active_count"}
        # stage 4: window state
        self.win_slack = {}              # order_id -> latest slack
        self.win_zone = {}               # order_id -> zone
        self.win_alerts = defaultdict(int)
        self.win_suggestions = defaultdict(int)
        self.win_start = time.time()

        cconf = base_conf()
        cconf.update({"group.id": GROUP_ID, "auto.offset.reset": "latest",
                      "enable.auto.commit": True, "session.timeout.ms": 30000})
        self.consumer = Consumer(cconf)
        self.consumer.subscribe([TOPIC_GPS, TOPIC_ORDERS])
        self.producer = Producer(base_conf())

    def emit(self, topic, key, payload):
        try:
            self.producer.produce(topic, key=key.encode(), value=json.dumps(payload).encode())
        except BufferError:
            self.producer.poll(1)
            self.producer.produce(topic, key=key.encode(), value=json.dumps(payload).encode())
        self.producer.poll(0)

    # ---------------- stage 1: order bookkeeping ----------------------------
    def on_order(self, ev):
        oid, etype = ev.get("order_id"), ev.get("type")
        if not oid or not etype:
            return
        if etype == "delivered":
            rec = self.orders.pop(oid, None)
            if rec and rec.get("rider_id"):
                self.rider_orders[rec["rider_id"]].discard(oid)
            self.order_state.pop(oid, None)
            return
        rec = self.orders.setdefault(oid, {"order_id": oid, "status": "created"})
        prev_rider = rec.get("rider_id")
        for field in ("zone", "dest", "store", "promised_by"):
            if ev.get(field) is not None:
                rec[field] = ev[field]
        if etype == "assigned":
            rec["status"] = "assigned"
        elif etype == "picked_up":
            rec["status"] = "picked_up"
        rider = ev.get("rider_id")
        if rider:
            if prev_rider and prev_rider != rider:
                self.rider_orders[prev_rider].discard(oid)
            rec["rider_id"] = rider
            self.rider_orders[rider].add(oid)

    # ---------------- stages 1-3 per GPS event ------------------------------
    def on_gps(self, ev):
        rider = ev.get("rider_id")
        lat, lng = ev.get("lat"), ev.get("lng")
        if rider is None or lat is None or lng is None:
            return
        now = int(time.time() * 1000)

        active = []
        for oid in sorted(self.rider_orders.get(rider, set())):
            rec = self.orders.get(oid)
            if rec and rec.get("status") in ACTIVE_STATUSES and rec.get("dest") and rec.get("promised_by"):
                active.append(rec)

        # enriched event
        self.riders[rider] = {"lat": lat, "lng": lng, "active_count": len(active)}
        self.emit(TOPIC_ENRICHED, rider, {
            "rider_id": rider, "lat": lat, "lng": lng,
            "speed_kmh": ev.get("speed_kmh"), "zone": ev.get("zone"),
            "rider_status": ev.get("status"), "active_count": len(active),
            "orders": [{"order_id": o["order_id"], "zone": o.get("zone"), "dest": o["dest"],
                        "store": o.get("store"), "promised_by": o["promised_by"],
                        "status": o["status"]} for o in active],
            "ts": now,
        })

        # rolling speed
        sp = ev.get("speed_kmh") or 0.0
        if sp > 0.5:
            self.speeds[rider].append(sp)
        samples = self.speeds[rider]
        avg_kmh = (sum(samples) / len(samples)) if samples else FALLBACK_SPEED_KMH
        avg_mps = max(avg_kmh, MIN_SPEED_KMH) / 3.6

        for o in active:
            dest, store = o["dest"], o.get("store")
            if o["status"] == "picked_up":
                dist = haversine_m(lat, lng, dest["lat"], dest["lng"])
                travel_sec = dist / avg_mps
            else:
                d1 = haversine_m(lat, lng, store["lat"], store["lng"]) if store else 0.0
                d2 = haversine_m(store["lat"], store["lng"], dest["lat"], dest["lng"]) if store else \
                    haversine_m(lat, lng, dest["lat"], dest["lng"])
                dist = d1 + d2
                travel_sec = dist / avg_mps + HANDLING_SEC
            eta_ts = now + int(travel_sec * 1000)
            slack = int((o["promised_by"] - eta_ts) / 1000)
            eta_ev = {
                "order_id": o["order_id"], "rider_id": rider,
                "zone": o.get("zone") or ev.get("zone"), "order_status": o["status"],
                "rider": {"lat": lat, "lng": lng}, "dest": dest,
                "promised_by": o["promised_by"], "eta_ts": eta_ts,
                "slack_seconds": slack, "distance_m": int(dist),
                "avg_speed_kmh": round(avg_kmh, 1), "ts": now,
            }
            self.emit(TOPIC_ETA, o["order_id"], eta_ev)
            self.win_slack[o["order_id"]] = slack
            self.win_zone[o["order_id"]] = eta_ev["zone"]
            self.sla_check(eta_ev, now)

    # ---------------- stage 3: SLA state machine ----------------------------
    def classify(self, ev, now):
        if ev["order_status"] == "picked_up" and ev["distance_m"] <= ARRIVE_RADIUS_M:
            return "ARRIVING"
        if now > ev["promised_by"]:
            return "BREACHED"
        if ev["slack_seconds"] < 0:
            return "PREDICTED_LATE"
        if ev["slack_seconds"] < AT_RISK_SEC:
            return "AT_RISK"
        return "ON_TIME"

    def sla_check(self, ev, now):
        oid = ev["order_id"]
        rec = self.order_state.setdefault(oid, {"state": "ON_TIME", "arrived_emitted": False})
        rec["last_seen"] = now
        new_state = self.classify(ev, now)
        prev = rec["state"]
        if new_state == prev or (new_state == "ARRIVING" and rec["arrived_emitted"]):
            return
        rec["state"] = new_state
        if new_state == "ARRIVING":
            rec["arrived_emitted"] = True
        self.emit(TOPIC_ALERTS, oid, {
            "type": "sla_state_change", "order_id": oid, "rider_id": ev["rider_id"],
            "zone": ev["zone"], "state": new_state, "prev_state": prev,
            "slack_seconds": ev["slack_seconds"], "eta_ts": ev["eta_ts"],
            "promised_by": ev["promised_by"], "distance_m": ev["distance_m"],
            "dest": ev["dest"], "ts": now,
        })
        self.win_alerts[ev["zone"]] += 1
        print(f"[sla] {oid}: {prev} -> {new_state} (slack={ev['slack_seconds']}s)")

        if SEVERITY[new_state] > SEVERITY.get(prev, 0) and new_state in ("AT_RISK", "PREDICTED_LATE"):
            best, best_d = None, None
            for rid, r in self.riders.items():
                if rid == ev["rider_id"] or r.get("active_count", 1) != 0 or r.get("lat") is None:
                    continue
                d = haversine_m(r["lat"], r["lng"], ev["dest"]["lat"], ev["dest"]["lng"])
                if best_d is None or d < best_d:
                    best, best_d = rid, d
            if best is not None:
                self.emit(TOPIC_ALERTS, oid, {
                    "type": "reassign_suggestion", "order_id": oid, "zone": ev["zone"],
                    "from_rider": ev["rider_id"], "suggested_rider": best,
                    "suggested_rider_distance_m": int(best_d),
                    "order_status": ev["order_status"],
                    "slack_seconds": ev["slack_seconds"], "ts": now,
                })
                self.win_suggestions[ev["zone"]] += 1
                print(f"[sla] suggest {oid}: {ev['rider_id']} -> {best} ({int(best_d)} m)")

    # ---------------- stage 4: window close ---------------------------------
    def close_window(self, start_ms, end_ms):
        zones = defaultdict(lambda: {"slacks": [], "alerts": 0, "suggestions": 0})
        for oid, slack in self.win_slack.items():
            zones[self.win_zone.get(oid) or "unknown"]["slacks"].append(slack)
        for zone, n in self.win_alerts.items():
            zones[zone or "unknown"]["alerts"] = n
        for zone, n in self.win_suggestions.items():
            zones[zone or "unknown"]["suggestions"] = n

        all_slacks = []
        for zone, z in sorted(zones.items()):
            slacks = z["slacks"]
            all_slacks.extend(slacks)
            avg = (sum(slacks) / len(slacks)) if slacks else None
            rec_promise = BASE_PROMISE_MIN if avg is None else \
                round(min(MAX_PROMISE_MIN, BASE_PROMISE_MIN + max(0.0, (TARGET_SLACK_SEC - avg) / 60.0)), 1)
            self.emit(TOPIC_ANALYTICS, zone, {
                "type": "zone_stats", "zone": zone,
                "window_start": start_ms, "window_end": end_ms,
                "orders_tracked": len(slacks),
                "avg_slack_sec": round(avg) if avg is not None else None,
                "min_slack_sec": min(slacks) if slacks else None,
                "at_risk_orders": sum(1 for s in slacks if 0 <= s < AT_RISK_SEC),
                "predicted_late_orders": sum(1 for s in slacks if s < 0),
                "alerts": z["alerts"], "reassign_suggestions": z["suggestions"],
                "recommended_promise_min": rec_promise, "ts": end_ms,
            })
        self.emit(TOPIC_ANALYTICS, "fleet", {
            "type": "fleet_stats", "window_start": start_ms, "window_end": end_ms,
            "orders_tracked": len(all_slacks),
            "on_time_pct": round(100 * sum(1 for s in all_slacks if s >= 0) / len(all_slacks)) if all_slacks else None,
            "avg_slack_sec": round(sum(all_slacks) / len(all_slacks)) if all_slacks else None,
            "ts": end_ms,
        })
        self.win_slack, self.win_zone = {}, {}
        self.win_alerts, self.win_suggestions = defaultdict(int), defaultdict(int)
        print(f"[agg] window closed: {len(all_slacks)} orders, zones={[z for z in zones]}")

    def purge(self):
        cutoff = int(time.time() * 1000) - ORDER_TTL_SEC * 1000
        for oid in [o for o, r in self.order_state.items() if r.get("last_seen", 0) < cutoff]:
            del self.order_state[oid]

    # ---------------- main loop ---------------------------------------------
    def run(self):
        print(f"[all-in-one] in={TOPIC_GPS},{TOPIC_ORDERS}")
        print(f"[all-in-one] out={TOPIC_ENRICHED},{TOPIC_ETA},{TOPIC_ALERTS},{TOPIC_ANALYTICS}")
        last_purge = time.time()
        while True:
            msg = self.consumer.poll(1.0)
            now = time.time()
            if now - self.win_start >= WINDOW_SEC:
                try:
                    self.close_window(int(self.win_start * 1000), int(now * 1000))
                except Exception as e:
                    print(f"[agg] window error: {e}", file=sys.stderr)
                self.win_start = now
            if now - last_purge > 30:
                self.purge()
                last_purge = now
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[all-in-one] consumer error: {msg.error()}", file=sys.stderr)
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
                print(f"[all-in-one] processing error: {e}", file=sys.stderr)


if __name__ == "__main__":
    Pipeline().run()
