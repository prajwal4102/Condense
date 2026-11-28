"""Last-Mile Pulse - alert OUTPUT CONNECTOR for Condense (single file).

Consumes the pipeline's alert stream and routes selected events OUT of the
pipeline to an HTTP webhook - the "routing" end of the chain. Point it at a
Discord/Slack incoming webhook (set FORMAT accordingly) or any HTTP endpoint.

Input topic : TOPIC_ALERTS (<prefix>.alerts)
Output      : HTTP POST per alert to WEBHOOK_URL (stdlib urllib, retry with
              backoff). With no WEBHOOK_URL set, alerts are logged to stdout,
              so the block still runs and shows routing on the canvas.

Environment variables:
  KAFKA_BOOTSTRAP_SERVERS, KAFKA_SECURITY_PROTOCOL (SASL_SSL),
  KAFKA_SASL_MECHANISM (SCRAM-SHA-512), KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD
  TEAM_PREFIX                     e.g. byte-runners
  TOPIC_ALERTS                    override input topic
  CONSUMER_GROUP                  default <prefix>.alert-webhook
  WEBHOOK_URL                     where alerts are POSTed (empty = stdout only)
  FORMAT                          json | discord | slack   (default json)
                                  discord -> {"content": "<text>"}
                                  slack   -> {"text": "<text>"}
  SEND_STATES                     comma-separated sla states to forward
                                  (default AT_RISK,PREDICTED_LATE,BREACHED)
  SEND_SUGGESTIONS                true|false - forward reassign suggestions
                                  (default true)
  MAX_PER_MINUTE                  rate limit to protect the sink (default 30)

All data is synthetic hackathon data.
"""

import json
import os
import sys
import time
import urllib.error
import urllib.request
from collections import deque

from confluent_kafka import Consumer, KafkaError

PREFIX = os.environ["TEAM_PREFIX"]
TOPIC_ALERTS = os.getenv("TOPIC_ALERTS", f"{PREFIX}.alerts")
GROUP_ID = os.getenv("CONSUMER_GROUP", f"{PREFIX}.alert-webhook")
WEBHOOK_URL = os.getenv("WEBHOOK_URL", "").strip()
FORMAT = os.getenv("FORMAT", "json").lower()
SEND_STATES = {s.strip().upper() for s in
               os.getenv("SEND_STATES", "AT_RISK,PREDICTED_LATE,BREACHED").split(",") if s.strip()}
SEND_SUGGESTIONS = os.getenv("SEND_SUGGESTIONS", "true").lower() in ("1", "true", "yes")
MAX_PER_MINUTE = int(os.getenv("MAX_PER_MINUTE", "30"))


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


def wants(ev):
    if ev.get("type") == "sla_state_change":
        return ev.get("state", "").upper() in SEND_STATES
    if ev.get("type") == "reassign_suggestion":
        return SEND_SUGGESTIONS
    return False


def human_text(ev):
    if ev.get("type") == "sla_state_change":
        mins = None
        if ev.get("promised_by"):
            mins = round((ev["promised_by"] - ev.get("ts", 0)) / 60000)
        when = (f"{mins} min to promise" if mins is not None and mins >= 0
                else f"{abs(mins)} min past promise" if mins is not None else "")
        return (f"[{ev.get('state')}] order {ev.get('order_id')} "
                f"(rider {ev.get('rider_id')}, {ev.get('zone')}) - "
                f"slack {ev.get('slack_seconds')}s, {when}")
    return (f"[SUGGESTION] order {ev.get('order_id')}: reassign "
            f"{ev.get('from_rider')} -> {ev.get('suggested_rider')} "
            f"({ev.get('suggested_rider_distance_m')} m away)")


def payload_for(ev):
    if FORMAT == "discord":
        return {"content": human_text(ev)}
    if FORMAT == "slack":
        return {"text": human_text(ev)}
    return {"source": "last-mile-pulse", "alert": ev, "text": human_text(ev)}


def post(url, payload, attempts=3):
    body = json.dumps(payload).encode()
    for i in range(attempts):
        try:
            req = urllib.request.Request(url, data=body,
                                         headers={"Content-Type": "application/json",
                                                  "User-Agent": "last-mile-pulse-connector"})
            with urllib.request.urlopen(req, timeout=10) as resp:
                if 200 <= resp.status < 300 or resp.status == 204:
                    return True
                print(f"[webhook] HTTP {resp.status}", file=sys.stderr)
        except (urllib.error.URLError, OSError, ValueError) as e:
            print(f"[webhook] attempt {i + 1}/{attempts} failed: {e}", file=sys.stderr)
        time.sleep(1 + i * 2)
    return False


def main():
    sent_times = deque()
    cconf = base_conf()
    cconf.update({"group.id": GROUP_ID, "auto.offset.reset": "latest",
                  "enable.auto.commit": True, "session.timeout.ms": 30000})
    consumer = Consumer(cconf)
    consumer.subscribe([TOPIC_ALERTS])
    sink = WEBHOOK_URL or "stdout"
    print(f"[out] in={TOPIC_ALERTS} sink={sink} format={FORMAT} "
          f"states={sorted(SEND_STATES)} suggestions={SEND_SUGGESTIONS}")

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                print(f"[out] consumer error: {msg.error()}", file=sys.stderr)
            continue
        try:
            ev = json.loads(msg.value())
        except (json.JSONDecodeError, TypeError):
            continue
        if not wants(ev):
            continue

        now = time.time()
        while sent_times and now - sent_times[0] > 60:
            sent_times.popleft()
        if len(sent_times) >= MAX_PER_MINUTE:
            print(f"[out] rate limit ({MAX_PER_MINUTE}/min) - dropped {ev.get('order_id')}")
            continue

        text = human_text(ev)
        if not WEBHOOK_URL:
            print(f"[out] {text}")
            sent_times.append(now)
            continue
        if post(WEBHOOK_URL, payload_for(ev)):
            sent_times.append(now)
            print(f"[out] sent: {text}")
        else:
            print(f"[out] giving up on {ev.get('order_id')} (sink unreachable)", file=sys.stderr)


if __name__ == "__main__":
    main()
