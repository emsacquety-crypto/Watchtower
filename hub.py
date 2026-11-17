"""
Watchtower hub / ingestion service.

Subscribes to every node's telemetry topic and writes each reading into InfluxDB.

Important detail for edge work: we timestamp each InfluxDB point with the
reading's OWN `ts` field, not the time it arrived. So when a node flushes data
it buffered while offline, those points land at their correct historical time
and the gap in your charts fills back in. That is what "no data lost during
outages" should look like.

Where YOUR team plugs in real work: this is the natural home for fleet-level
rollups, drift detection, and threshold alerts (your Week 6 items).
"""

import json
import os
import time

import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS

MQTT_HOST = os.environ.get("MQTT_HOST", "localhost")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))
INFLUX_URL = os.environ.get("INFLUX_URL", "http://localhost:8086")
INFLUX_TOKEN = os.environ.get("INFLUX_TOKEN", "watchtower-dev-token")
INFLUX_ORG = os.environ.get("INFLUX_ORG", "watchtower")
INFLUX_BUCKET = os.environ.get("INFLUX_BUCKET", "telemetry")

influx = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
write_api = influx.write_api(write_options=SYNCHRONOUS)

NUMERIC_FIELDS = [
    "cpu_pct", "mem_pct", "temp_c", "power_w",
    "confidence", "true_accuracy", "input_mean", "latency_ms",
    "confidence_accuracy_gap", "input_mean_shift", "model_health_warning",
]
def calculate_model_health(r):
    """
    Calculate model health
    confidence_accuracy_gap: Difference between model confidence and simulated true accuracy
    input_mean_shift: Difference between current input mean and the baseline of 0.5
    model_health_warning:
        1 = warning condition detected
        0 = no warning condition detected
    """
    confidence = r.get("confidence")
    accuracy = r.get("true_accuracy")
    input_mean = r.get("input_mean")
    # Compare confidence against simulated true accuracy
    if confidence is not None and accuracy is not None:
        r["confidence_accuracy_gap"] = round(
            float(confidence) - float(accuracy), 4)
    # Compare input mean against the simulator baseline
    if input_mean is not None:
        r["input_mean_shift"] = round(
            float(input_mean) - 0.5, 4)
    # Check for model-health warning conditions
    warning = False
    gap = r.get("confidence_accuracy_gap")
    drift = r.get("input_mean_shift")
    if gap is not None and gap >= 0.10:
        warning = True
    if drift is not None and abs(drift) >= 0.10:
        warning = True
    r["model_health_warning"] = 1 if warning else 0
    return r

def on_connect(client, userdata, flags, reason_code, properties=None):
    print("[hub] connected to broker; subscribing to watchtower/telemetry/#", flush=True)
    client.subscribe("watchtower/telemetry/#")


def on_message(client, userdata, msg):
    try:
        r = json.loads(msg.payload.decode())

        if not isinstance(r, dict):
            print("[hub] skipping payload: expected a JSON object", flush=True)
            return

        if not r.get("node_id"):
            print("[hub] skipping payload: missing node_id", flush=True)
            return

        r = calculate_model_health(r)

        point = Point("telemetry").tag("node_id", str(r["node_id"]))

        for field in NUMERIC_FIELDS:
            if field in r and r[field] is not None:
                point = point.field(field, float(r[field]))

        ts = r.get("ts")
        if ts is not None:
            point = point.time(int(float(ts) * 1e9))

        # Store the individual telemetry reading first.
        write_api.write(bucket=INFLUX_BUCKET, record=point)

        # Update this node's latest reading after successful storage.
        latest_readings[str(r["node_id"])] = r

        # Recalculate and store fleet-wide metrics.
        calculate_fleet_rollup()

        print(
            f"[hub] stored reading from {r.get('node_id')} "
            f"| confidence={r.get('confidence')} "
            f"| accuracy={r.get('true_accuracy')} "
            f"| gap={r.get('confidence_accuracy_gap')} "
            f"| drift={r.get('input_mean_shift')} "
            f"| warning={r.get('model_health_warning')}",
            flush=True,
        )

        if r.get("model_health_warning") == 1:
            print(
                f"[hub] WARNING: model health issue detected on "
                f"{r.get('node_id')}",
                flush=True,
            )

    except (ValueError, TypeError, KeyError) as exc:
        print(f"[hub] invalid telemetry reading: {exc}", flush=True)

    except Exception as exc:
        print(f"[hub] message processing or InfluxDB write failed: {exc}", flush=True)


client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="watchtower-hub")
client.on_connect = on_connect
client.on_message = on_message

while True:
    try:
        client.connect(MQTT_HOST, MQTT_PORT, keepalive=30)
        break
    except Exception as exc:
        print(f"[hub] broker not ready ({exc}); retrying...", flush=True)
        time.sleep(2)

client.loop_forever()
