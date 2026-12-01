"""Synthetic-only fridge readings demo; stdlib only. Assumed 2-8 C alert range."""
import argparse
import json
import time
import uuid
from datetime import datetime, timezone
from urllib.request import Request, urlopen
from urllib.error import HTTPError

p = argparse.ArgumentParser()
p.add_argument("--count", type=int, default=20)
p.add_argument("--seed", type=int, default=1)
p.add_argument("--url", default="http://127.0.0.1:8000")
p.add_argument("--replay", action="store_true")
a = p.parse_args()
if not 1 <= a.count <= 500:
    p.error("--count must be 1 through 500")

# Fixed timestamp per seed ensures a reproducible identical payload for retries.
when = "2026-12-01T12:00:00+00:00"
readings = []
for i in range(a.count):
    temp = 11.4 if i == 0 else (-1.2 if i == 1 else 4.5 + (i % 3) * 0.4)
    readings.append({
        "reading_id": "SYN-SR-" + str(uuid.uuid5(uuid.NAMESPACE_URL, f"sensor-demo:{a.seed}:{i}")),
        "sensor_id": f"SYN-SENSOR-{i+1:04d}",
        "facility_id": f"SYN-F{i+1:04d}",
        "ts": when,
        "temp_c": temp,
    })
key = f"SYN-SENSOR-BATCH-{a.seed}-{a.count}"
base = a.url.rstrip("/")

def get(path):
    with urlopen(base + path, timeout=30) as response:
        return json.load(response)

def submit():
    request = Request(base + "/sensors/batches", data=json.dumps({"readings": readings}).encode(),
                      headers={"Content-Type": "application/json", "Idempotency-Key": key}, method="POST")
    try:
        with urlopen(request, timeout=30) as response:
            print("POST /sensors/batches", response.status, json.load(response))
    except HTTPError as error:
        print("POST /sensors/batches", error.code, error.read().decode())
        raise SystemExit(1)

submit()
if a.replay:
    submit()
for _ in range(45):
    status = get("/sensors/batches/" + key)
    print("Sensor batch:", status)
    if status["status"] == "COMPLETED":
        break
    time.sleep(1)
else:
    raise SystemExit("Timed out waiting for sensor batch")
print("Sensor statistics:", get("/sensors/stats"))
print("Mock alerts:", get("/sensors/alerts"))
print("Dashboard:", base + "/sensors/dashboard")
