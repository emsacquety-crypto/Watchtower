"""
Watchtower hub / ingestion service.

Subscribes to every node's telemetry topic and writes each reading into InfluxDB.

It calculates model-health indicators and fleet-wide rollups while
preserving the original timestamp supplied by each simulated agent.
"""

import json
import os
import time
import threading

import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS

MQTT_HOST = os.environ.get("MQTT_HOST", "localhost")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))
INFLUX_URL = os.environ.get("INFLUX_URL", "http://localhost:8086")
INFLUX_TOKEN = os.environ.get("INFLUX_TOKEN", "watchtower-dev-token")
INFLUX_ORG = os.environ.get("INFLUX_ORG", "watchtower")
INFLUX_BUCKET = os.environ.get("INFLUX_BUCKET", "telemetry")

# A node is offline if the hub receives no telemetry within this period.
OFFLINE_AFTER_SECONDS = int(os.environ.get("OFFLINE_AFTER_SECONDS", "10"))

# Generate a temperature warning at or above this value (Celsius).
TEMPERATURE_LIMIT_C = float(os.environ.get("TEMPERATURE_LIMIT_C", "75"))

influx = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
write_api = influx.write_api(write_options=SYNCHRONOUS)

# Latest successfully stored reading from each node.
latest_readings = {}
latest_readings_lock = threading.Lock()
active_temperature_alerts = set()

NUMERIC_FIELDS = [
    "cpu_pct", "mem_pct", "temp_c", "power_w",
    "confidence", "true_accuracy", "input_mean", "latency_ms",
    "confidence_accuracy_gap", "input_mean_shift",
    "model_health_warning", "temperature_warning",
]


def calculate_model_health(r):
    """
    Calculate model-health indicators.

    The 0.5 baseline and 0.10 thresholds are demonstration values.
    """
    confidence = r.get("confidence")
    accuracy = r.get("true_accuracy")
    input_mean = r.get("input_mean")

    if confidence is not None and accuracy is not None:
        r["confidence_accuracy_gap"] = round(
            float(confidence) - float(accuracy), 4
        )

    if input_mean is not None:
        r["input_mean_shift"] = round(float(input_mean) - 0.5, 4)

    warning = False
    gap = r.get("confidence_accuracy_gap")
    drift = r.get("input_mean_shift")

    if gap is not None and gap >= 0.10:
        warning = True

    if drift is not None and abs(drift) >= 0.10:
        warning = True

    r["model_health_warning"] = 1 if warning else 0

    # Flag temperatures at or above the configured limit.
    temperature = r.get("temp_c")
    r["temperature_warning"] = (
        1 if temperature is not None
        and float(temperature) >= TEMPERATURE_LIMIT_C
        else 0
    )
    return r


def calculate_fleet_rollup():
    """
    Calculate fleet-wide metrics from the latest reading of each node.
    Store them as a separate InfluxDB measurement.
    """
    with latest_readings_lock:
        readings = list(latest_readings.values())

    if not readings:
        return

    def average(field):
        values = [
            float(r[field])
            for r in readings
            if r.get(field) is not None
        ]
        return sum(values) / len(values) if values else None

    warning_count = sum(
        1 for r in readings
        if (
            r.get("model_health_warning") == 1
            or r.get("temperature_warning") == 1
        )
    )

    point = Point("fleet_rollup")
    point = point.field("node_count", len(readings))
    point = point.field("warning_node_count", warning_count)

    fleet_fields = {
        "avg_confidence": average("confidence"),
        "avg_true_accuracy": average("true_accuracy"),
        "avg_cpu_pct": average("cpu_pct"),
        "avg_mem_pct": average("mem_pct"),
        "avg_input_mean_shift": average("input_mean_shift"),
        "avg_latency_ms": average("latency_ms"),
    }

    for field, value in fleet_fields.items():
        if value is not None:
            point = point.field(field, float(value))

    point = point.time(time.time_ns())

    write_api.write(bucket=INFLUX_BUCKET, record=point)

    print(
        f"[hub] fleet rollup: nodes={len(readings)} "
        f"warnings={warning_count} "
        f"avg_confidence={fleet_fields['avg_confidence']} "
        f"avg_accuracy={fleet_fields['avg_true_accuracy']}",
        flush=True,
    )


# ---------------------------------------------------------
# NODE STATUS
# ---------------------------------------------------------

def determine_node_status(reading, now=None):
    """
    Return healthy, degraded, or offline for a node's latest reading.

    A node is degraded when either model-health or temperature warning
    is active. Offline takes priority when telemetry has gone stale.
    """
    if reading is None:
        return "offline"

    if now is None:
        now = time.time()

    last_seen = reading.get("last_seen")
    if last_seen is None or now - last_seen > OFFLINE_AFTER_SECONDS:
        return "offline"

    if (
        reading.get("model_health_warning", 0) == 1
        or reading.get("temperature_warning", 0) == 1
    ):
        return "degraded"

    return "healthy"


def write_node_status(node_id, status, reading=None):
    """
    Store the current node status in a separate InfluxDB measurement.

    The status point uses hub receipt time, not the agent's original
    telemetry timestamp, so buffered historical readings do not make
    an offline node appear to have been online in the past.
    """
    point = (
        Point("node_status")
        .tag("node_id", str(node_id))
        .field("status", status)
        .time(time.time_ns())
    )

    if reading is not None:
        point = point.field(
            "model_health_warning",
            int(reading.get("model_health_warning", 0))
        )
        point = point.field(
            "temperature_warning",
            int(reading.get("temperature_warning", 0))
        )

        if reading.get("temp_c") is not None:
            point = point.field("temp_c", float(reading["temp_c"]))

    write_api.write(bucket=INFLUX_BUCKET, record=point)


def monitor_offline_nodes():
    """
    Periodically detect nodes that stop sending MQTT telemetry.

    This does not interfere with the agent's local buffer. When messages
    resume, on_message() updates the node's status again.
    """
    while True:
        now = time.time()
        newly_offline = []

        with latest_readings_lock:
            for node_id, reading in latest_readings.items():
                current_status = determine_node_status(reading, now)
                previous_status = reading.get("node_status")

                if current_status == "offline" and previous_status != "offline":
                    reading["node_status"] = "offline"
                    newly_offline.append((node_id, dict(reading)))

        for node_id, reading in newly_offline:
            try:
                write_node_status(node_id, "offline", reading)
                print(
                    f"[hub] NODE OFFLINE: {node_id} "
                    f"(no telemetry for more than {OFFLINE_AFTER_SECONDS}s)",
                    flush=True
                )
            except Exception as exc:
                print(
                    f"[hub] failed to store offline status for {node_id}: {exc}",
                    flush=True
                )

        time.sleep(2)


# ---------------------------------------------------------
# MQTT CONNECTION AND TELEMETRY INGESTION
# ---------------------------------------------------------

def on_connect(client, userdata, flags, reason_code, properties=None):
    print(
        "[hub] connected to broker; subscribing to watchtower/telemetry/#",
        flush=True,
    )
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
        node_id = str(r["node_id"])

        # Preserve the agent's original timestamp for telemetry history.
        point = Point("telemetry").tag("node_id", node_id)

        for field in NUMERIC_FIELDS:
            if field in r and r[field] is not None:
                point = point.field(field, float(r[field]))

        ts = r.get("ts")
        if ts is not None:
            point = point.time(int(float(ts) * 1e9))

        # Store the individual telemetry reading first.
        write_api.write(bucket=INFLUX_BUCKET, record=point)

        # Use actual hub receipt time for online/offline detection.
        received_at = time.time()

        with latest_readings_lock:
            previous = latest_readings.get(node_id)
            previous_status = (
                previous.get("node_status") if previous else None
            )

            latest_entry = {
                **r,
                "last_seen": received_at,
            }
            current_status = determine_node_status(
                latest_entry, received_at
            )
            latest_entry["node_status"] = current_status
            latest_readings[node_id] = latest_entry

            temperature_is_high = r.get("temperature_warning", 0) == 1
            temperature_was_high = node_id in active_temperature_alerts

            if temperature_is_high:
                active_temperature_alerts.add(node_id)
            else:
                active_temperature_alerts.discard(node_id)

        # Write node_status as a separate InfluxDB measurement.
        write_node_status(node_id, current_status, r)

        # Recalculate and store the existing fleet-wide metrics.
        calculate_fleet_rollup()

        print(
            f"[hub] stored reading from {node_id} "
            f"| confidence={r.get('confidence')} "
            f"| accuracy={r.get('true_accuracy')} "
            f"| gap={r.get('confidence_accuracy_gap')} "
            f"| drift={r.get('input_mean_shift')} "
            f"| temperature={r.get('temp_c')}C "
            f"| status={current_status}",
            flush=True,
        )

        if r.get("model_health_warning") == 1:
            print(
                f"[hub] WARNING: model health issue detected on {node_id}",
                flush=True,
            )

        if temperature_is_high and not temperature_was_high:
            print(
                f"[hub] TEMPERATURE ALERT: {node_id} reached "
                f"{r.get('temp_c')}C "
                f"(limit: {TEMPERATURE_LIMIT_C}C)",
                flush=True,
            )
        elif not temperature_is_high and temperature_was_high:
            print(
                f"[hub] TEMPERATURE RECOVERED: {node_id} is below "
                f"{TEMPERATURE_LIMIT_C}C",
                flush=True,
            )

        if previous_status == "offline":
            print(
                f"[hub] NODE ONLINE AGAIN: {node_id} "
                f"(status: {current_status})",
                flush=True,
            )

    except (ValueError, TypeError, KeyError) as exc:
        print(f"[hub] invalid telemetry reading: {exc}", flush=True)

    except Exception as exc:
        print(f"[hub] message processing or InfluxDB write failed: {exc}", flush=True)


# ---------------------------------------------------------
# START MQTT CLIENT AND OFFLINE MONITOR
# ---------------------------------------------------------

client = mqtt.Client(
    mqtt.CallbackAPIVersion.VERSION2,
    client_id="watchtower-hub",
)
client.on_connect = on_connect
client.on_message = on_message

while True:
    try:
        client.connect(MQTT_HOST, MQTT_PORT, keepalive=30)
        break
    except Exception as exc:
        print(f"[hub] broker not ready ({exc}); retrying...", flush=True)
        time.sleep(2)

# Monitor nodes independently so offline status is written even when no
# MQTT messages arrive. The existing MQTT connection remains unchanged.
offline_monitor = threading.Thread(
    target=monitor_offline_nodes,
    daemon=True,
)
offline_monitor.start()

client.loop_forever()