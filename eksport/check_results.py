"""Recompute the main comparisons in chapter 3 from the supplied data."""
import csv
import hashlib
import json
from pathlib import Path
from statistics import median, mean

base = Path(__file__).resolve().parent
proof = base / 'evidence'

def read_csv(path):
    with path.open(encoding='utf-8', newline='') as f:
        return list(csv.DictReader(f))

def read_json(path):
    return json.loads(path.read_text(encoding='utf-8'))

def med(rows, name):
    return median(float(r[name]) for r in rows)

def check():
    actual = proof / 'browser_example' / 'measurements.csv'
    rows = read_csv(actual)
    assert [int(r['record_id']) for r in rows] == list(range(2, 8))
    assert actual.read_bytes() == (base / 'example_2_7.csv').read_bytes()
    assert hashlib.sha256(actual.read_bytes()).hexdigest() == read_json(
        actual.parent / 'browser_trace.json')['sha256']
    by_station = {s: mean(int(r['value_milli']) for r in rows
                           if r['station'] == s and r['value_milli'])
                  for s in ('S1', 'S2', 'S3')}
    assert by_station == {'S1': 20004, 'S2': 20003.5, 'S3': 20004.5}
    print('3.3.1', by_station)
    audit = read_json(proof / 'replication' / 'contract.json')
    assert (audit['intervals'], audit['empty_intervals'],
            audit['verified_files'], len(audit['rejected_changes'])) == (300, 38, 1200, 5)
    print('3.3.1', audit['verified_files'], 'files')
    retry = read_json(proof / 'retry' / 'retry.json')['runs']
    assert len(retry) == 18
    for case in ('retry','reload','changed'):
        for client in ('original','revised'):
            trials = [r for r in retry if r['case']==case and r['client']==client]
            assert sorted(r['repeat'] for r in trials)==[1,2,3]
            same = case=='retry' or (case=='reload' and client=='revised')
            for r in trials:
                assert r['jobs']==r['attempts']==(1 if same else 2)
                assert r['same_key']==r['same_job']==same
                assert r['size']==(261 if case=='changed' else 244)
            print('D.6', case, client, 'jobs:', trials[0]['jobs'])
    from decimal import Decimal, ROUND_HALF_UP
    scale = read_csv(proof / 'scale_runs.csv')
    for count in (250000, 500000, 1000000):
        subset = [r for r in scale if int(r['records']) == count]
        assert len({(r['bytes'],r['sha256']) for r in subset}) == 1
        for mode in ('all','batch'):
            part = [r for r in subset if r['mode'] == mode]
            assert len(part) == 5
            peak = median(Decimal(r['peak_MiB']) for r in part)
            print('Table 3.8',count,mode, 'MiB:',
                  peak.quantize(Decimal('0.01'),rounding=ROUND_HALF_UP),
                  'seconds:',round(med(part,'seconds'),3), 'bytes:', part[0]['bytes'])
    dispatch = read_csv(proof / 'dispatch_runs.csv')
    assert len(dispatch)==156
    for n in (1,4,8):
        diffs = []
        for j in range(1,7):
            times = []
            for mode in ('poll','signal'):
                group = [r for r in dispatch if int(r['clients']) == n
                         and int(r['repeat'])==j and r['dispatch']==mode]
                assert len(group)==n
                times.append(med(group,'total_ms'))
            diffs.append(times[0]-times[1])
        print('Fig. 3.8', n, 'clients, paired differences (ms):',
              [round(q,2) for q in diffs], 'median:', round(median(diffs),2))
    series = read_csv(proof / 'replicas_trials.csv')
    assert len(series)==18
    for n in (1,2,4):
        rows = [r for r in series if int(r['workers']) == n]
        assert len(rows)==6
        print('Table 3.12', n, 'workers, files/s:', round(med(rows, 'rate'),2))
    solo = read_csv(proof / 'replicas_jobs.csv')
    ds = []
    for j in range(1,7):
        group = sorted((r for r in solo if int(r['workers'])==1 and
                        int(r['repeat'])==j), key=lambda r:int(r['position']))
        assert len(group)==8
        ds.append([1000*(float(c['claim_epoch'])-max(float(c['submit_epoch']),
                   float(p['finish_epoch']))) for p,c in zip(group,group[1:])])
    scores = []
    for i, current in enumerate(ds):
        train = ds[:i]+ds[i+1:]
        common = median(x for row in train for x in row)
        for k, delay in enumerate(current):
            specific = median(row[k] for row in train)
            scores.append((i+1, k+2, delay, abs(delay-common),abs(delay-specific)))
    assert len(scores)==42
    for col in (2,3,4):
        worst = max(scores, key=lambda x:x[col])
        print('Table 3.13', 'mean:', round(mean(x[col] for x in scores),3),
              'max:',round(worst[col],3),'block:',worst[0],'position:',worst[1])

if __name__ == '__main__':
    check()

