"""Last-Mile Pulse - fleet INPUT CONNECTOR for Condense (single file).

Publishes ALL raw data the pipeline analyzes, continuously, one tick every
TICK_SEC (default 2) seconds:

  <TEAM_PREFIX>.gps-events    one position event per rider per tick
                              {rider_id, lat, lng, speed_kmh, zone, status, ts}
  <TEAM_PREFIX>.order-events  order lifecycle events as they happen
                              {type: order_created|assigned|picked_up|delivered,
                               order_id, rider_id, zone, store, dest, promised_by, ts}

The simulation is deterministic-by-seed and self-consistent: riders start at
their zone's dark store, get orders assigned (round-robin by load), pick up at
the store, drive to the destination, deliver, return. Queue build-up produces
organic SLA pressure.

Built-in repeatable demo: every DEMO_SLOW_EVERY_SEC seconds, DEMO_RIDER slows
to SLOW_SPEED_KMH for DEMO_SLOW_DURATION_SEC, then recovers - so AT_RISK ->
PREDICTED_LATE alerts fire on a predictable cycle without manual input.
Additionally, SLOW_RIDERS (comma-separated rider ids) forces riders slow
permanently.

Environment variables (all optional except the Kafka ones and TEAM_PREFIX):
  KAFKA_BOOTSTRAP_SERVERS, KAFKA_SECURITY_PROTOCOL (SASL_SSL),
  KAFKA_SASL_MECHANISM (SCRAM-SHA-512), KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD
  TEAM_PREFIX                   e.g. byte-runners
  TOPIC_GPS / TOPIC_ORDERS      override derived topic names
  NUM_RIDERS=6  ORDER_INTERVAL_SEC=12  PROMISE_MINUTES=10  TICK_SEC=2
  BASE_SPEED_KMH=24  SLOW_SPEED_KMH=6  RANDOM_SEED=42
  DEMO_RIDER=rider-1  DEMO_SLOW_EVERY_SEC=300  DEMO_SLOW_DURATION_SEC=150
  SLOW_RIDERS=            (comma-separated, always slow)

All data is synthetic. No real vehicles, people, or infrastructure.
"""

import json
import math
import os
import random
import signal
import sys
import time
import uuid

from confluent_kafka import Producer

# ---------------------------------------------------------------- config ---
PREFIX = os.environ["TEAM_PREFIX"]
TOPIC_GPS = os.getenv("TOPIC_GPS", f"{PREFIX}.gps-events")
TOPIC_ORDERS = os.getenv("TOPIC_ORDERS", f"{PREFIX}.order-events")
NUM_RIDERS = int(os.getenv("NUM_RIDERS", "6"))
ORDER_INTERVAL_SEC = float(os.getenv("ORDER_INTERVAL_SEC", "12"))
PROMISE_MINUTES = float(os.getenv("PROMISE_MINUTES", "10"))
TICK_SEC = float(os.getenv("TICK_SEC", "2"))
BASE_SPEED_KMH = float(os.getenv("BASE_SPEED_KMH", "24"))
SLOW_SPEED_KMH = float(os.getenv("SLOW_SPEED_KMH", "6"))
RANDOM_SEED = int(os.getenv("RANDOM_SEED", "42"))

DEMO_RIDER = os.getenv("DEMO_RIDER", "rider-1")
DEMO_SLOW_EVERY_SEC = float(os.getenv("DEMO_SLOW_EVERY_SEC", "300"))
DEMO_SLOW_DURATION_SEC = float(os.getenv("DEMO_SLOW_DURATION_SEC", "150"))
ALWAYS_SLOW = {r.strip() for r in os.getenv("SLOW_RIDERS", "").split(",") if r.strip()}

DELIVER_RADIUS_M = 40.0

ZONES = {
    "zone-a": {"name": "MG Road", "store": (12.9716, 77.5946)},
    "zone-b": {"name": "Koramangala", "store": (12.9352, 77.6245)},
    "zone-c": {"name": "Indiranagar", "store": (12.9784, 77.6408)},
}

random.seed(RANDOM_SEED)


def kafka_conf():
    conf = {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "security.protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL"),
        "reconnect.backoff.ms": 500,
        "reconnect.backoff.max.ms": 10000,
        "socket.keepalive.enable": True,
        "message.send.max.retries": 10,
        "retry.backoff.ms": 500,
    }
    if conf["security.protocol"].upper().startswith("SASL"):
        conf["sasl.mechanism"] = os.getenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512")
        conf["sasl.username"] = os.environ["KAFKA_SASL_USERNAME"]
        conf["sasl.password"] = os.environ["KAFKA_SASL_PASSWORD"]
    return conf


# ---------------------------------------------------------------- helpers --
def haversine_m(a, b):
    lat1, lon1, lat2, lon2 = map(math.radians, (a[0], a[1], b[0], b[1]))
    dlat, dlon = lat2 - lat1, lon2 - lon1
    h = math.sin(dlat / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
    return 6371000 * 2 * math.asin(math.sqrt(h))


def move_toward(pos, dest, meters):
    dist = haversine_m(pos, dest)
    if dist <= meters or dist == 0:
        return dest
    f = meters / dist
    return (pos[0] + (dest[0] - pos[0]) * f, pos[1] + (dest[1] - pos[1]) * f)


def random_dest(store):
    r_m = random.uniform(800, 2200)
    bearing = random.uniform(0, 2 * math.pi)
    dlat = (r_m * math.cos(bearing)) / 111320.0
    dlng = (r_m * math.sin(bearing)) / (111320.0 * math.cos(math.radians(store[0])))
    return (store[0] + dlat, store[1] + dlng)


def now_ms():
    return int(time.time() * 1000)


def iso(ts_ms):
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(ts_ms / 1000)) + f".{ts_ms % 1000:03d}Z"


# ---------------------------------------------------------------- model ----
class Rider:
    def __init__(self, rid, zone):
        self.id = rid
        self.zone = zone
        self.store = ZONES[zone]["store"]
        self.pos = self.store
        self.queue = []
        self.current = None
        self.state = "AT_STORE"  # AT_STORE | DELIVERING | RETURNING
        self.speed = 0.0

    @property
    def load(self):
        return len(self.queue) + (1 if self.current else 0)


class Simulator:
    def __init__(self):
        self.producer = Producer(kafka_conf())
        zones = list(ZONES)
        self.riders = [Rider(f"rider-{i + 1}", zones[i % len(zones)]) for i in range(NUM_RIDERS)]
        self.order_seq = 0
        self.start_time = time.time()
        self.running = True

    # ---- demo slowdown cycle -----------------------------------------------
    def is_slow(self, rider_id):
        if rider_id in ALWAYS_SLOW:
            return True
        if rider_id == DEMO_RIDER and DEMO_SLOW_EVERY_SEC > 0:
            phase = (time.time() - self.start_time) % DEMO_SLOW_EVERY_SEC
            return phase < DEMO_SLOW_DURATION_SEC
        return False

    # ---- emit --------------------------------------------------------------
    def _cb(self, err, msg):
        if err is not None:
            print(f"[kafka] delivery failed: {err}", file=sys.stderr)

    def emit(self, topic, key, payload):
        try:
            self.producer.produce(topic, key=key.encode(), value=json.dumps(payload).encode(), callback=self._cb)
        except BufferError:
            self.producer.poll(1)
            self.producer.produce(topic, key=key.encode(), value=json.dumps(payload).encode(), callback=self._cb)
        self.producer.poll(0)

    def emit_order(self, order, etype, rider_id=None):
        ts = now_ms()
        self.emit(TOPIC_ORDERS, order["order_id"], {
            "type": etype,
            "order_id": order["order_id"],
            "rider_id": rider_id or order.get("rider_id"),
            "zone": order["zone"],
            "store": {"lat": order["store"][0], "lng": order["store"][1]},
            "dest": {"lat": order["dest"][0], "lng": order["dest"][1]},
            "promised_by": order["promised_by"],
            "ts": ts, "ts_iso": iso(ts),
        })
        print(f"[order] {etype:<10} {order['order_id']} rider={rider_id or order.get('rider_id')} zone={order['zone']}")

    def emit_gps(self, rider):
        ts = now_ms()
        self.emit(TOPIC_GPS, rider.id, {
            "rider_id": rider.id,
            "lat": round(rider.pos[0], 6),
            "lng": round(rider.pos[1], 6),
            "speed_kmh": round(rider.speed, 1),
            "zone": rider.zone,
            "status": rider.state,
            "ts": ts, "ts_iso": iso(ts),
        })

    # ---- orders -------------------------------------------------------------
    def create_order(self):
        self.order_seq += 1
        zone = random.choice(list(ZONES))
        store = ZONES[zone]["store"]
        order = {
            "order_id": f"ord-{self.order_seq:04d}-{uuid.uuid4().hex[:4]}",
            "zone": zone,
            "store": store,
            "dest": random_dest(store),
            "promised_by": now_ms() + int(PROMISE_MINUTES * 60 * 1000),
        }
        self.emit_order(order, "order_created")
        candidates = [r for r in self.riders if r.zone == zone] or self.riders
        rider = min(candidates, key=lambda r: r.load)
        order["rider_id"] = rider.id
        rider.queue.append(order)
        self.emit_order(order, "assigned", rider.id)

    # ---- movement -----------------------------------------------------------
    def tick(self, dt):
        for r in self.riders:
            base = SLOW_SPEED_KMH if self.is_slow(r.id) else BASE_SPEED_KMH
            r.speed = max(2.0, random.gauss(base, base * 0.12))
            step_m = r.speed / 3.6 * dt

            if r.state == "AT_STORE":
                r.speed = 0.0
                if r.queue:
                    r.current = r.queue.pop(0)
                    r.state = "DELIVERING"
                    self.emit_order(r.current, "picked_up", r.id)

            elif r.state == "DELIVERING" and r.current:
                r.pos = move_toward(r.pos, r.current["dest"], step_m)
                if haversine_m(r.pos, r.current["dest"]) <= DELIVER_RADIUS_M:
                    self.emit_order(r.current, "delivered", r.id)
                    r.current = None
                    r.state = "RETURNING"

            elif r.state == "RETURNING":
                r.pos = move_toward(r.pos, r.store, step_m)
                if haversine_m(r.pos, r.store) <= DELIVER_RADIUS_M:
                    r.pos = r.store
                    r.state = "AT_STORE"

            self.emit_gps(r)

    # ---- main loop ----------------------------------------------------------
    def run(self):
        print(f"[connector] {NUM_RIDERS} riders, order every {ORDER_INTERVAL_SEC}s, "
              f"promise {PROMISE_MINUTES} min, tick {TICK_SEC}s")
        print(f"[connector] producing to {TOPIC_GPS} and {TOPIC_ORDERS}")
        print(f"[connector] demo: {DEMO_RIDER} slows for {DEMO_SLOW_DURATION_SEC:.0f}s "
              f"every {DEMO_SLOW_EVERY_SEC:.0f}s")
        last_order = 0.0
        while self.running:
            t0 = time.time()
            if t0 - last_order >= ORDER_INTERVAL_SEC:
                try:
                    self.create_order()
                except Exception as e:
                    print(f"[connector] order error: {e}", file=sys.stderr)
                last_order = t0
            try:
                self.tick(TICK_SEC)
            except Exception as e:
                print(f"[connector] tick error: {e}", file=sys.stderr)
            self.producer.poll(0)
            time.sleep(max(0.0, TICK_SEC - (time.time() - t0)))
        print("[connector] flushing...")
        self.producer.flush(10)


def main():
    sim = Simulator()

    def stop(*_):
        sim.running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    sim.run()


if __name__ == "__main__":
    main()
