"""Independent checks of the delivered CSV/JSON evidence and SQL reference files."""
import argparse
import csv
import hashlib
import json
import math
import sqlite3
import statistics
import tempfile
from pathlib import Path
from export_core import build_source
from measure_replicas import reference

def require_close(actual, expected):
    if not math.isclose(float(actual),expected,rel_tol=1e-9,abs_tol=1e-6):
        raise ValueError((actual,expected))

def verify(folder):
    def read(name):
        with (folder/name).open(encoding='utf-8') as source:
            return list(csv.DictReader(source))
    jobs=read('replicas_jobs.csv')
    trials=read('replicas_trials.csv')
    env=json.loads((folder/'replicas_environment.json').read_text(encoding='utf-8'))
    cases=json.loads((folder/'publication.json').read_text(encoding='utf-8'))
    assert len(jobs)==144 and len({r['job_id'] for r in jobs})==144
    assert {(int(r['repeat']),int(r['workers'])) for r in trials}=={(i,w) for i in range(1,7) for w in (1,2,4)}
    assert len(trials)==18
    with tempfile.TemporaryDirectory() as temp:
        src=Path(temp)/'ref.sqlite'
        build_source(src,env['records'])
        for spec in env['reference']:
            blob=reference(src,spec['lo'],spec['hi'])
            assert hashlib.sha256(blob).hexdigest()==spec['sha256'] and len(blob)==spec['bytes']
        sample=reference(src,2,7)
        assert sample==Path(__file__).with_name('example_2_7.csv').read_bytes()
    for tr in trials:
        w=int(tr['workers'])
        rep=int(tr['repeat'])
        assert env['orders'][rep-1][int(tr['order'])-1]==w
        batch=sorted([r for r in jobs if r['workers']==tr['workers'] and r['repeat']==tr['repeat']],key=lambda r:int(r['position']))
        assert [int(r['position']) for r in batch]==list(range(1,9))
        start=min(int(r['start_ns']) for r in batch)
        end=max(int(r['end_ns']) for r in batch)
        span=(end-start)/1e9
        require_close(tr['span_s'],span)
        require_close(tr['rate'],8/span)
        overlap=max(sum(float(a['claim_epoch'])<=float(b['claim_epoch'])<float(a['finish_epoch']) for a in batch) for b in batch)
        assert int(tr['max_overlap'])==overlap==w
        for row,ref in zip(batch,env['reference']):
            assert (int(row['from_id']),int(row['to_id']),int(row['rows']))==(ref['lo'],ref['hi'],ref['hi']-ref['lo']+1)
            assert row['sha256']==ref['sha256'] and int(row['bytes'])==ref['bytes']
            require_close(row['queue_ms'],(float(row['claim_epoch'])-float(row['submit_epoch']))*1000)
            require_close(row['service_ms'],(float(row['finish_epoch'])-float(row['claim_epoch']))*1000)
            require_close(row['total_ms'],(int(row['end_ns'])-int(row['start_ns']))/1e6)
        for key in ['queue_ms','total_ms']:
            require_close(tr[key],statistics.median(float(r[key]) for r in batch))
        require_close(tr['second_ms'],float(batch[1]['total_ms']))
        for size,key in [(500,'short_ms'),(120000,'long_ms')]:
            require_close(tr[key],statistics.median(float(r['total_ms']) for r in batch if int(r['rows'])==size))
    assert [c['case'] for c in cases]==['A','B']
    for case in cases:
        events=case['events']
        assert all(e['status']['job_id']==case['job_id'] for e in events)
        for e in events:
            for file in e['files']:
                assert file['bytes']==len(sample) and file['sha256']==hashlib.sha256(sample).hexdigest()
        assert events[-1]['status']['sha256']==hashlib.sha256(sample).hexdigest()
    a,b=cases
    assert [e['file_http'] for e in a['events']]==[409,409,409,200]
    assert [r['outcome'] for r in a['events'][-1]['history']]==['expired','succeeded'] and a['stale_complete_http']==409
    assert [e['file_http'] for e in b['events']]==[409,200,200] and b['worker_observed']==['RemoteDisconnected','200']
    assert b['events'][-1]['files']==b['events'][-2]['files'] and b['events'][-1]['history']==b['events'][-2]['history']
    print('Verified 144 jobs, 18 series, 8 reference selections and two publication faults.')

if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('folder',type=Path)
    verify(ap.parse_args().folder)
