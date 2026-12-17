"""Paired, balanced comparison of short and long HTTP polling on one local node."""
import argparse
import csv
import json
import os
import platform
import random
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from unittest.mock import patch

import worker
from demo import settings, start_manager, stop
from export_core import build_source
from measure_queue import collect_burst, init_observer, reference


def instrument(url, root, mode):
    request = worker.request
    export = worker.export_file
    def counted(address, token, data=None, key=None):
        status, reply = request(address, token, data, key)
        if address.endswith('/claim'):
            with (root / 'claim_log.csv').open('a', newline='') as stream:
                csv.writer(stream).writerow((time.perf_counter_ns(), status))
        return status, reply
    def timed(source, dest, *args, **kwargs):
        start = time.perf_counter_ns()
        n = export(source, dest, *args, **kwargs)
        elapsed = (time.perf_counter_ns()-start)/1e6
        with (root/'formation.csv').open('a', newline='') as stream:
            csv.writer(stream).writerow((dest.name.split('.')[0], elapsed))
        return n
    with patch.object(worker, 'request', counted), patch.object(worker, 'export_file', timed):
        worker.run(url, root, batch=1024, dispatch=mode)


def start_worker(root, url, env, mode):
    return subprocess.Popen([sys.executable, str(Path(__file__).resolve()), '--worker',
                             url, str(root), mode], env=env)


def write_rows(path, rows):
    with path.open('w', encoding='utf-8', newline='') as out:
        writer = csv.DictWriter(out, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def experiment(out):
    out.mkdir(exist_ok=True,parents=True)
    rng = random.Random(31711)
    rows, idle = [], []
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)
        build_source(root/'v1.sqlite', 57000)
        refs=[reference(root/'v1.sqlite', i) for i in range(8)]
        env,_,_=settings()
        tokens=[os.urandom(18).hex() for _ in refs]
        env['EXPORT_CLIENTS']=json.dumps({t:f'client-{i}' for i,t in enumerate(tokens)})
        mgr,url=start_manager(root,env)
        proc=None
        try:
            init_observer(root/'jobs.sqlite')
            for rep in range(7):
                modes=['poll','signal'] if rep%2 else ['signal','poll']
                sizes=[1,4,8]
                rng.shuffle(sizes)
                pauses={n:rng.uniform(.25,.45) for n in sizes}
                for mode in modes:
                    proc=start_worker(root,url,env,mode)
                    time.sleep(.25)
                    for n in sizes:
                        time.sleep(pauses[n])
                        # Distinct keys for each mode, even with the same owner and range.
                        burst=collect_burst(root,url,tokens,refs,n,f'{rep}-{mode}')
                        for row in burst:
                            row.update(repeat=rep,dispatch=mode)
                            if rep:
                                rows.append(row)
                    stop(proc)
                    proc=None
                    # Drain the old worker's in-flight long poll before the next mode.
                    # An abandoned HTTP response can otherwise reserve a lease.
                    time.sleep(1.15)
            for mode in ('poll','signal'):
                proc=start_worker(root,url,env,mode)
                time.sleep(1.25)
                begin=time.perf_counter_ns()
                time.sleep(5)
                end=time.perf_counter_ns()
                with (root/'claim_log.csv').open() as stream:
                    counts=[int(status) for ts,status in csv.reader(stream) if begin<=int(ts)<end]
                if not counts or any(code!=204 for code in counts):
                    raise AssertionError((mode,counts))
                idle.append(dict(dispatch=mode,seconds=(end-begin)/1e9,empty_replies=len(counts)))
                stop(proc)
                proc=None
        finally:
            stop(proc)
            stop(mgr)
    write_rows(out/'dispatch_runs.csv', rows)
    write_rows(out/'dispatch_idle.csv', idle)
    (out/'dispatch_environment.json').write_text(json.dumps(dict(python=platform.python_version(),
        sqlite=sqlite3.sqlite_version, platform=platform.platform(), cpu=platform.machine(),
        repeats=6, seed=31711, poll_pause_ms=200, signal_wait_ms=1000, batch_rows=1024,
        rows_per_job=50000),indent=2))
    for mode in ('poll','signal'):
        for n in (1,4,8):
            selected=[r for r in rows if r['dispatch']==mode and r['clients']==n]
            print(mode,n,len(selected),*(round(statistics.median(r[k] for r in selected),2)
                  for k in ('queue_ms','csv_ms','total_ms')))
    print(idle)


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    g=parser.add_mutually_exclusive_group(required=True)
    g.add_argument('--output', type=Path)
    g.add_argument('--worker',nargs=3)
    args=parser.parse_args()
    if args.worker:
        url,path,mode=args.worker
        instrument(url,Path(path),mode)
    else:
        experiment(args.output)
