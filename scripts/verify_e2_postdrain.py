"""Read-only independent E2 post-drain Annex C verification.

Runs from NIDH_Project/scripts. No imports from the live app. Imports read-only
helpers from run_m4_e1.py; only writes new postdrain files in evidence/m4/e2.
Does not change original result.json, database, queues, code, or Docker services.
"""
from __future__ import annotations
import argparse
import collections
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

import run_m4_e1 as e1

ROOT = Path(__file__).resolve().parent.parent
E2 = ROOT / "evidence" / "m4" / "e2"

def ids(path: Path) -> set[str]:
    if not path.exists():
        raise FileNotFoundError(f"Required Annex C log missing: {path}")
    result = set()
    with path.open(encoding="utf-8") as handle:
        for index, line in enumerate(handle, 1):
            if not line.strip():
                continue
            item = json.loads(line)
            identifier = item.get('record_id')
            if not isinstance(identifier, str):
                raise ValueError(f"Missing record_id in {path.name} line {index}")
            result.add(identifier)
    return result

def verify(folder: Path) -> dict:
    old = json.loads((folder / 'result.json').read_text(encoding='utf-8'))
    run_id = old['run_id']
    if folder.name != run_id or not run_id.startswith('SYN-M4-E2-'):
        raise ValueError(f"Unexpected run folder {folder}")
    vp = run_id + '-V-'
    sp = run_id + '-S-'
    vdb = e1.db_batch_count(vp)
    sdb = e1.db_sensor_count(sp)

    vsent, vack = ids(folder / 'vax_sent.jsonl'), ids(folder / 'vax_ack.jsonl')
    ssent, sack = ids(folder / 'sensor_sent.jsonl'), ids(folder / 'sensor_ack.jsonl')
    vstored = e1.stored_ids(vp)
    sstored = e1.sensor_stored_ids(sp)
    vout = e1.outcome_counts('batch_outcomes', vp)
    sout = e1.outcome_counts('sensor_batch_outcomes', sp)
    logical_dups = e1.logical_duplicates(vp)

    def samples(x):
        return sorted(x)[:10]
    v_lost, v_phantom = vack - vstored, vstored - vsent
    s_lost, s_phantom = sack - sstored, sstored - ssent
    unexpected_acks = (vack-vsent) | (sack-ssent)
    v_target = int(old['vaccination']['target_records'])
    s_target = int(old['sensor']['target_records'])
    failures = []
    if vdb[0] != vdb[1]: failures.append('Some vaccination batches are not COMPLETED')
    if sdb[0] != sdb[1]: failures.append('Some sensor batches are not COMPLETED')
    if vdb[2] != vdb[3]: failures.append('Vaccination expected/outcome rows differ')
    if sdb[2] != sdb[3]: failures.append('Sensor expected/outcome rows differ')
    if len(vsent)!=v_target or len(vack)!=v_target or len(vstored)!=v_target: failures.append('Vaccination sent/ack/stored count differs from experiment target')
    if len(ssent)!=s_target or len(sack)!=s_target or len(sstored)!=s_target: failures.append('Sensor sent/ack/stored count differs from experiment target')
    if v_lost or v_phantom or s_lost or s_phantom or unexpected_acks: failures.append('Annex C sent/ack/stored sets do not match')
    if logical_dups: failures.append('Logical vaccination duplicates exist')
    if vout.get('stored')!=v_target: failures.append('Vaccination stored outcome count differs from target')
    if sout.get('stored')!=s_target: failures.append('Sensor stored outcome count differs from target')
    report = {
        'experiment':'E2 independent read-only post-drain reconciliation',
        'run_id':run_id,'stage':old.get('e2_stage'),
        'verified_utc':datetime.now(timezone.utc).isoformat(),
        'original_integrity_pass_at_checkpoint':old.get('integrity_pass'),
        'original_queue_drain_seconds':old.get('queue_drain_seconds'),
        'original_missing_acknowledged_vax_count':old.get('annex_c_reconciliation',{}).get('lost_acknowledged_count'),
        'vaccinations':{
            'target':v_target,'batches_total':vdb[0],'batches_completed':vdb[1],
            'expected_outcome_rows':vdb[2],'actual_outcome_rows':vdb[3],
            'unique_sent_ids':len(vsent),'unique_acknowledged_ids':len(vack),
            'unique_stored_ids':len(vstored),'outcomes':vout,
            'lost_acknowledged_count':len(v_lost),'phantom_count':len(v_phantom),
            'logical_duplicate_count':len(logical_dups),'sample_missing_ids':samples(v_lost),
            'sample_phantom_ids':samples(v_phantom),
        },
        'sensors':{
            'target':s_target,'batches_total':sdb[0],'batches_completed':sdb[1],
            'expected_outcome_rows':sdb[2],'actual_outcome_rows':sdb[3],
            'unique_sent_ids':len(ssent),'unique_acknowledged_ids':len(sack),
            'unique_stored_ids':len(sstored),'outcomes':sout,
            'lost_acknowledged_count':len(s_lost),'phantom_count':len(s_phantom),
        },
        'unexpected_acknowledged_ids_count':len(unexpected_acks),
        'failures':failures, 'postdrain_integrity_pass':not failures,
        'interpretation_note':'Post-drain PASS indicates eventual storage, not that processing kept pace with the 5-minute stress window. Keep original result.json unchanged.'
    }
    target = folder / 'postdrain_verification.json'
    e1.write_json(target, report)
    print(f"{report['stage'].upper()}: original={report['original_integrity_pass_at_checkpoint']} => postdrain={report['postdrain_integrity_pass']}")
    print(f"  Vaccinations: {len(vstored)}/{v_target} stored; batches={vdb[1]}/{vdb[0]} completed; lost={len(v_lost)} phantom={len(v_phantom)} logical_duplicates={len(logical_dups)}")
    print(f"  Sensors: {len(sstored)}/{s_target} stored; batches={sdb[1]}/{sdb[0]} completed; lost={len(s_lost)}")
    print('  Report:', target)
    if failures: print('  ISSUES:', ' | '.join(failures))
    return report

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--stage', choices=('stress2','stress3','both'), default='both')
    args = parser.parse_args()
    selected = ['stress2','stress3'] if args.stage=='both' else [args.stage]
    results=[]
    for stage in selected:
        matches = sorted(E2.glob('SYN-M4-E2-'+stage.upper()+'-*/result.json'))
        if len(matches) != 1:
            raise RuntimeError(f'Expected exactly one {stage} saved result, found {len(matches)}; inspect evidence/m4/e2 before running')
        results.append(verify(matches[0].parent))
    print('POST-DRAIN RECONCILIATION SUMMARY:', 'PASS' if all(r['postdrain_integrity_pass'] for r in results) else 'UNRESOLVED - investigate missing rows')
    return 0 if all(r['postdrain_integrity_pass'] for r in results) else 2

if __name__=='__main__':
    try: sys.exit(main())
    except Exception as exc:
        print(f'ERROR: {type(exc).__name__}: {exc}',file=sys.stderr)
        sys.exit(1)
