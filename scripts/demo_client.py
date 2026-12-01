"""Standard-library demonstration client. Re-run with the same seed for idempotency."""
import argparse
import json
import time
import uuid
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

parser = argparse.ArgumentParser()
parser.add_argument("--count", type=int, default=20)
parser.add_argument("--seed", type=int, default=42)
parser.add_argument("--url", default="http://127.0.0.1:8000")
parser.add_argument("--repeat", action="store_true", help="Upload same batch twice")
parser.add_argument("--invalid", action="store_true", help="Include one invalid dose for reject store")
args = parser.parse_args()
if not 1 <= args.count <= 500:
    parser.error("--count must be 1..500")

vaccines = ["BCG", "OPV", "PENTA", "MEASLES", "HPV"]
districts = ["Mukono", "Kampala", "Wakiso", "Jinja", "Gulu"]
records = []
for i in range(args.count):
    uid = uuid.uuid5(uuid.NAMESPACE_URL, f"nidh:{args.seed}:{i}")
    records.append({
        "record_id": f"SYN-REC-{uid}",
        "child_id": f"SYN-CHILD-{args.seed}-{i}",
        "facility_id": f"SYN-FAC-{(i % 12) + 1}",
        "district": districts[i % len(districts)],
        "vaccine_code": vaccines[i % len(vaccines)],
        "dose_no": 0 if args.invalid and i == 0 else 1,
        "administered_at": "2026-12-01T12:00:00+00:00",
    })
key = f"SYN-BATCH-{args.seed}-{'invalid-' if args.invalid else ''}{args.count}"
url = args.url.rstrip("/")


def request_json(method, path, data=None, headers=None):
    req = Request(url + path,
                  data=None if data is None else json.dumps(data).encode(),
                  headers={"Content-Type": "application/json", **(headers or {})}, method=method)
    try:
        with urlopen(req, timeout=30) as resp:
            return resp.status, json.load(resp)
    except HTTPError as exc:
        return exc.code, exc.read().decode()


for _ in range(2 if args.repeat else 1):
    status, payload = request_json("POST", "/batches", {"records": records}, {"Idempotency-Key": key})
    print(f"POST /batches HTTP {status}: {payload}")
    if status != 202:
        raise SystemExit(1)

for _ in range(60):
    status, body = request_json("GET", "/batches/" + key)
    if status != 200:
        print("Status failed:", body)
        break
    print(f"Batch {key}: {body['status']} | {body['accounted_records']}/{body['expected_records']} | {body['outcomes']}")
    if body["status"] == "COMPLETED":
        break
    time.sleep(1)
print("Dashboard:", url + "/dashboard")
print("Metrics:", url + "/metrics")
