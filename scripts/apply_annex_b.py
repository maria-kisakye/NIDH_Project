"""One-time non-destructive patch for the NIDH starter. Requires schema migration first.

Designed for exact app/nidh/api.py and app/nidh/worker.py signatures from the NIDH
starter. Refuses to overwrite if project has diverged. Always backs up first.
"""
from pathlib import Path
import shutil
import sys
from datetime import datetime, timezone

root = Path(__file__).resolve().parent.parent
api = root / 'app' / 'nidh' / 'api.py'
worker = root / 'app' / 'nidh' / 'worker.py'
if not (api.is_file() and worker.is_file()):
    sys.exit('ERROR: run this script from inside the original NIDH_Project/scripts folder.')

api_text = api.read_text(encoding='utf-8')
worker_text = worker.read_text(encoding='utf-8')

# Safe insertion inside active Pydantic vaccination model; never touch nested copies.
needle = '    administered_at: str\n'
addition = ('    administered_at: str\n'
            '    batch_no: str | None = None\n'
            '    device_id: str | None = None\n'
            '    device_ts: str | None = None\n'
            '    padding: str | None = None\n')
if '    batch_no: str | None = None' not in api_text:
    if api_text.count(needle) != 1:
        sys.exit('ERROR: API source has unexpected model layout. No files changed.')
    api_text = api_text.replace(needle, addition, 1)
if 'item.model_dump(mode="json", exclude_none=True)' not in api_text:
    old = 'item.model_dump(mode="json")'
    if api_text.count(old) != 1:
        sys.exit('ERROR: API batch serialisation has changed. No files changed.')
    api_text = api_text.replace(old, 'item.model_dump(mode="json", exclude_none=True)', 1)

old_vax = 'VALID_VACCINES = {"BCG", "OPV", "PENTA", "MEASLES", "HPV"}'
new_vax = 'VALID_VACCINES = {"BCG", "OPV", "PENTA", "PCV", "ROTA", "IPV", "MCV"}'
if old_vax in worker_text:
    worker_text = worker_text.replace(old_vax, new_vax, 1)
elif new_vax not in worker_text:
    sys.exit('ERROR: Worker vaccine code set is unexpected. No files changed.')
old_dose = 'record["dose_no"] > 5:'
new_dose = 'record["dose_no"] > 3:'
if old_dose in worker_text:
    worker_text = worker_text.replace(old_dose, new_dose, 1)
elif new_dose not in worker_text:
    sys.exit('ERROR: Worker dose validation changed. No files changed.')
worker_text = worker_text.replace('"dose_no outside 1..5"', '"dose_no outside 1..3"')

old_insert = '''            "INSERT INTO vaccinations(record_id,child_id,facility_id,district,vaccine_code,dose_no,administered_at,payload_sha) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING record_id",
            (record_id, record["child_id"], record["facility_id"], record["district"],
             record["vaccine_code"], record["dose_no"], record["administered_at"], sha),'''
new_insert = '''            "INSERT INTO vaccinations(record_id,child_id,facility_id,district,vaccine_code,dose_no,administered_at,payload_sha,"
            "batch_no,device_id,device_ts,payload_bytes) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING record_id",
            (record_id, record["child_id"], record["facility_id"], record["district"],
             record["vaccine_code"], record["dose_no"], record["administered_at"], sha,
             record.get("batch_no"), record.get("device_id"), record.get("device_ts"),
             len(json.dumps(record, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))),'''
if old_insert in worker_text:
    worker_text = worker_text.replace(old_insert, new_insert, 1)
elif 'batch_no,device_id,device_ts,payload_bytes)' not in worker_text:
    sys.exit('ERROR: Worker INSERT statement has changed. No files changed.')

# Validate syntax without importing FastAPI or Pika on the host.
for name, content in [('api',api_text),('worker',worker_text)]:
    compile(content, str(root / 'app' / 'nidh' / (name+'.py')), 'exec')

backup_dir = root / 'artifacts' / ('annexb_backup_' + datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S'))
backup_dir.mkdir(parents=True,exist_ok=False)
shutil.copy2(api,backup_dir/'api.py')
shutil.copy2(worker,backup_dir/'worker.py')
api.write_text(api_text,encoding='utf-8')
worker.write_text(worker_text,encoding='utf-8')
print('OK: patched active app/nidh/api.py and app/nidh/worker.py')
print('Originals backed up in:', backup_dir)
print('EXISTING sensor router preserved. No volumes, records or queues touched.')
