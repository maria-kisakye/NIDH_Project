"""NIDH E3 read-only synthetic facility aggregate (no individual child records).

Uses the existing NIDH national-role key and audit mechanism.  This route adds
only a read endpoint and makes no schema or storage changes.
"""
import re
from fastapi import APIRouter, Header, HTTPException
from .common import db_connect
from .m3_control import _identify_role, _audit_write

router = APIRouter(tags=['Synthetic facility reads'])


@router.get('/facilities/{facility_id}/summary')
def facility_summary(facility_id: str, x_nidh_key: str = Header(default='', alias='X-NIDH-Key')):
    if not re.fullmatch(r'SYN-F\d{4}', facility_id):
        raise HTTPException(422, 'Synthetic facility ID format is SYN-F0001')
    role = _identify_role(x_nidh_key)
    if role != 'national_analyst':
        code = 503 if role == 'UNCONFIGURED' else 403 if role == 'district_officer' else 401
        try:
            _audit_write(role or 'unauthenticated', f'/facilities/{facility_id}/summary', None, False, code)
        except Exception as exc:
            raise HTTPException(503, 'Read audit unavailable') from exc
        raise HTTPException(code, 'National analyst role required for synthetic facility summary')
    try:
        from .e3_read_optimization import cached_facility_snapshot
        count, latest = cached_facility_snapshot(facility_id)
        _audit_write('national_analyst', f'/facilities/{facility_id}/summary', None, True, 200)
        return {'facility_id': facility_id, 'vaccination_count': int(count),
                'latest_recorded_at': latest.isoformat() if latest else None,
                'synthetic_only': True}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(503, 'Facility summary database query or audit unavailable') from exc
