"""
Watchtower simulated edge agent.

What it does every PUBLISH_INTERVAL seconds:
  1. Builds one telemetry reading (device metrics + AI-model metrics).
  2. If the broker is reachable -> flush any buffered readings, then send this one.
  3. If the broker is NOT reachable -> append the reading to a local buffer file.
     When the link comes back, the buffer is drained oldest-first.

This local "store-and-forward" is the behaviour you must prove for edge devices
that lose connectivity. Cut a node's network with chaos.sh and watch it buffer,
then restore it and watch the buffer flush.

Where YOUR team plugs in real work: replace make_reading() with real device
signals (from jetson-stats / tegrastats) and real model outputs (confidence,
latency, input statistics) from your actual model.
"""

import json
import os
import socket
import time
from pathlib import Path

import paho.mqtt.client as mqtt

NODE_ID = os.environ.get("NODE_ID", socket.gethostname())
MQTT_HOST = os.environ.get("MQTT_HOST", "localhost")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))
INTERVAL = float(os.environ.get("PUBLISH_INTERVAL", "2"))
TOPIC = f"watchtower/telemetry/{NODE_ID}"

# Buffer lives inside THIS container only, so each node has its own queue.
BUFFER_FILE = Path("/data/buffer.ndjson")
BUFFER_FILE.parent.mkdir(parents=True, exist_ok=True)

connected = False


def on_connect(client, userdata, flags, reason_code, properties=None):
    global connected
    connected = True
    print(f"[{NODE_ID}] connected to broker", flush=True)


def on_disconnect(client, userdata, *args):
    global connected
    connected = False
    print(f"[{NODE_ID}] DISCONNECTED (buffering locally)", flush=True)


client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=NODE_ID)
client.on_connect = on_connect
client.on_disconnect = on_disconnect
client.reconnect_delay_set(min_delay=1, max_delay=5)


def make_reading(step):
    """Return one synthetic telemetry reading as a dict.

    We use the standard library `random` so there are no extra dependencies.
    A slow INPUT DRIFT is injected after step 60: the input distribution shifts,
    the model's *true* accuracy falls, but reported *confidence* stays high.
    That growing gap between confidence and accuracy is exactly the kind of
    silent degradation your trust dashboard is meant to surface.
    """
    import random

    drift = max(0, step - 60) * 0.01

    return {
        "node_id": NODE_ID,
        "ts": time.time(),
        # ---- device-level telemetry ----
        "cpu_pct": round(random.uniform(20, 60), 1),
        "mem_pct": round(random.uniform(30, 70), 1),
        "temp_c": round(random.uniform(45, 65), 1),
        "power_w": round(random.uniform(5, 15), 2),
        # ---- model-level telemetry ----
        "confidence": round(min(0.99, 0.90 + random.uniform(-0.05, 0.05)), 3),
        "true_accuracy": round(max(0.40, 0.95 - drift), 3),
        "input_mean": round(0.5 + drift + random.uniform(-0.02, 0.02), 3),
        "latency_ms": round(random.uniform(20, 80) + drift * 200, 1),
    }


def buffer_reading(reading):
    with BUFFER_FILE.open("a") as f:
        f.write(json.dumps(reading) + "\n")


def flush_buffer():
    """Send everything queued while offline, oldest first."""
    if not BUFFER_FILE.exists():
        return
    lines = [ln for ln in BUFFER_FILE.read_text().splitlines() if ln.strip()]
    if not lines:
        return
    print(f"[{NODE_ID}] reconnected: flushing {len(lines)} buffered readings", flush=True)
    remaining = []
    for i, line in enumerate(lines):
        if not connected:                 # link dropped again mid-flush
            remaining = lines[i:]
            break
        client.publish(TOPIC, line, qos=0)
    BUFFER_FILE.write_text(("\n".join(remaining) + "\n") if remaining else "")


def main():
    print(f"[{NODE_ID}] starting -> topic {TOPIC}, every {INTERVAL}s", flush=True)

    # Wait for the broker to come up on first launch.
    while True:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=10)
            break
        except Exception as exc:
            print(f"[{NODE_ID}] broker not ready ({exc}); retrying...", flush=True)
            time.sleep(2)

    client.loop_start()   # runs networking + auto-reconnect in the background

    step = 0
    while True:
        reading = make_reading(step)
        payload = json.dumps(reading)

        if connected:
            flush_buffer()
            client.publish(TOPIC, payload, qos=0)
            print(
                f"[{NODE_ID}] sent   step={step:>4}  "
                f"conf={reading['confidence']}  acc={reading['true_accuracy']}",
                flush=True,
            )
        else:
            buffer_reading(reading)
            print(f"[{NODE_ID}] buffered (offline)  step={step}", flush=True)

        step += 1
        time.sleep(INTERVAL)


if __name__ == "__main__":
    main()
