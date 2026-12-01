"""NIDH local-prototype read roles, audit and request metrics.

Two enforced read roles on /coverage: national analyst (all districts), district
officer (only NIDH_DISTRICT_ID). Public dashboard remains a synthetic public
aggregate; no personal record is served. Mock API keys are read from .env.

Monitoring is per-API-process and measures HTTP requests, not queue-to-DB
end-to-end latency or record throughput. The latter needs experiment clients.
"""
from __future__ import annotations

import base64
import hmac
import json
import logging
import math
import os
import threading
import time
import uuid
from collections import deque
from urllib.parse import parse_qsl, urlencode, quote
from urllib.request import Request as UrlRequest, urlopen

from fastapi import Request
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool

log = logging.getLogger('nidh.m3_control')
_LOCK = threading.Lock()
_SAMPLES = deque(maxlen=20000)  # local-process, bounded memory
_WINDOW_SEC = 60


def _audit_write(role: str, path: str, district: str | None,
                 allowed: bool, status_code: int) -> None:
    # DB connection imported lazily so module can be unit-tested without DB.
    from .common import db_connect
    audit_id = 'SYN-AUDIT-' + str(uuid.uuid4())
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                'INSERT INTO read_access_audit '
                '(audit_id,actor_role,requested_path,effective_district,allowed,status_code) '
                'VALUES (%s,%s,%s,%s,%s,%s)',
                (audit_id, role, path, district, allowed, status_code),
            )


def _identify_role(provided: str) -> str | None:
    analyst = os.getenv('NIDH_NATIONAL_KEY', '')
    district = os.getenv('NIDH_DISTRICT_KEY', '')
    if not analyst or not district or len(analyst) < 16 or len(district) < 16:
        return 'UNCONFIGURED'
    if not provided:
        return None
    if hmac.compare_digest(provided, analyst):
        return 'national_analyst'
    if hmac.compare_digest(provided, district):
        return 'district_officer'
    return None


def _percentile(values: list[float], percentile: float) -> float | None:
    if not values:
        return None
    seq = sorted(values)
    index = max(0, min(len(seq) - 1, math.ceil(percentile * len(seq)) - 1))
    return round(seq[index], 2)


def _queue_depths() -> dict:
    username = os.getenv('RABBIT_USER', '')
    password = os.getenv('RABBIT_PASS', '')
    if not username or not password:
        return {'error': 'RabbitMQ credentials not configured'}
    auth = base64.b64encode((username + ':' + password).encode()).decode()
    result = {}
    for queue in ('vaccination.p0', 'vaccination.p1', 'vaccination.p2', 'sensor.telemetry'):
        try:
            url = 'http://rabbit1:15672/api/queues/%2F/' + quote(queue, safe='')
            req = UrlRequest(url, headers={'Authorization': 'Basic ' + auth})
            with urlopen(req, timeout=2) as response:
                payload = json.load(response)
            result[queue] = {
                'ready_messages': int(payload.get('messages_ready') or 0),
                'unacknowledged_messages': int(payload.get('messages_unacknowledged') or 0),
            }
        except Exception:
            result[queue] = {'error': 'broker metrics unavailable'}
    return result


def _metrics_snapshot() -> dict:
    now = time.monotonic()
    with _LOCK:
        recent = [s for s in _SAMPLES if now - s[0] <= _WINDOW_SEC]
    durations = [s[1] for s in recent]
    errors = sum(1 for s in recent if s[2] >= 400)
    ingestion_count = sum(1 for s in recent if s[3] in ('/batches', '/sensors/batches') and s[4] == 'POST')
    return {
        'window_seconds': _WINDOW_SEC,
        'measured_http_request_count': len(recent),
        'measured_http_request_rate_per_second': round(len(recent) / _WINDOW_SEC, 3),
        'measured_http_ingestion_request_count': ingestion_count,
        'http_4xx_5xx_count': errors,
        'http_error_rate_percent': round(100 * errors / len(recent), 2) if recent else 0,
        'measured_http_latency_ms': {
            'p50': _percentile(durations, 0.50),
            'p95': _percentile(durations, 0.95),
            'p99': _percentile(durations, 0.99),
        },
        'queue_lag_proxy': _queue_depths(),
        'measurement_notes': (
            'Per-API-instance 60-second window. Throughput is HTTP requests/s, not records/s. '
            'Queue ready/unacked is a depth proxy, not message age. '
            'Use the Annex A load generator for official record/s, client p95, resource use and dashboard freshness.'
        ),
    }


def install_m3_control(app) -> None:
    """Register additional endpoint and middleware onto the existing FastAPI app."""
    app.add_api_route('/system/observability', _metrics_snapshot, methods=['GET'], tags=['Monitoring'])

    @app.middleware('http')
    async def read_roles_audit_and_http_metrics(request: Request, call_next):
        start = time.perf_counter()
        path = request.url.path
        status = 500
        response = None
        try:
            if path == '/coverage' and request.method == 'GET':
                supplied_key = request.headers.get('X-NIDH-Key', '')
                role = _identify_role(supplied_key)
                district = os.getenv('NIDH_DISTRICT_ID', 'SYN-D001')
                requested = request.query_params.get('district')
                effective = requested
                if role == 'UNCONFIGURED':
                    status = 503
                    response = JSONResponse({'detail': 'Read role keys are not configured'}, status_code=status)
                elif role is None:
                    status = 401
                    response = JSONResponse({'detail': 'Valid read role key required'}, status_code=status)
                elif role == 'district_officer' and requested and requested != district:
                    status = 403
                    response = JSONResponse({'detail': 'District officer may only read their assigned district'}, status_code=status)
                else:
                    if role == 'district_officer':
                        # Force a district filter regardless of other query arguments.
                        query = [(k, v) for k, v in parse_qsl(request.scope.get('query_string', b'').decode(), keep_blank_values=True) if k != 'district']
                        query.append(('district', district))
                        request.scope['query_string'] = urlencode(query).encode()
                        effective = district
                    response = await call_next(request)
                    status = response.status_code

                # Never store the key; only role and successful/failed result.
                try:
                    await run_in_threadpool(
                        _audit_write, role or 'unauthenticated', path, effective,
                        status < 400, status,
                    )
                except Exception:
                    log.exception('Read audit unavailable; denying sensitive API response')
                    status = 503
                    response = JSONResponse({'detail': 'Read audit unavailable'}, status_code=status)
            else:
                response = await call_next(request)
                status = response.status_code
            return response
        finally:
            duration_ms = (time.perf_counter() - start) * 1000
            if path != '/system/observability':
                with _LOCK:
                    _SAMPLES.append((time.monotonic(), duration_ms, status, path, request.method))
            if response is not None:
                response.headers['X-NIDH-API-Elapsed-ms'] = f'{duration_ms:.2f}'
