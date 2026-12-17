"""Measure finite bursts of HTTP clients served by the real single worker."""
from contextlib import closing
import argparse
import csv
import hashlib
import io
import json
import platform
import random
import secrets
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

import worker
from demo import HERE, settings, start_manager, stop
from export_core import build_source, open_source

SIZES = (1, 2, 4, 8)
RECORDS = 50_000
REPEATS = 5


def bounds(client):
    first = 1000 * client + 1
    return first, first + RECORDS - 1


def reference(source, client):
    """Independent SQL cursor and CSV writer; no calls to the production exporter."""
    first, last = bounds(client)
    text = io.StringIO(newline='')
    with closing(open_source(source)) as db, db:
        rows = db.execute('SELECT record_id, station, elapsed_s, value_milli, note '
                          'FROM signals WHERE record_id BETWEEN ? AND ? ORDER BY record_id',
                          (first, last))
        writer = csv.writer(text, lineterminator='\r\n')
        writer.writerow([item[0] for item in rows.description])
        writer.writerows(rows)
    data = text.getvalue().encode('utf-8')
    return len(data), hashlib.sha256(data).hexdigest()


def observed_worker(url, root):
    real_export = worker.export_file
    def timed_export(source, dest, *args, **kwargs):
        start = time.perf_counter_ns()
        count = real_export(source, dest, *args, **kwargs)
        elapsed = (time.perf_counter_ns() - start) / 1e6
        with (root / 'formation.csv').open('a', newline='') as out:
            csv.writer(out).writerow([dest.name.split('.')[0], elapsed])
        return count
    with patch.object(worker, 'export_file', timed_export):
        worker.run(url, root, batch=1024)


def init_observer(dbpath):
    with closing(sqlite3.connect(dbpath)) as db, db:
        db.executescript("""
          CREATE TABLE bench_submitted(job TEXT PRIMARY KEY, created REAL NOT NULL);
          CREATE TRIGGER bench_insert AFTER INSERT ON jobs BEGIN
            INSERT INTO bench_submitted VALUES (NEW.id,
                     (julianday('now') - 2440587.5) * 86400.0);
          END;
        """)


def measure_client(url, token, barrier, client, key, expected):
    lo, hi = bounds(client)
    barrier.wait(timeout=30)
    start = time.perf_counter_ns()
    status, job = worker.request(url + '/exports', token,
                                dict(version='v1', from_id=lo, to_id=hi, format='csv'), key)
    registered = time.perf_counter_ns()
    if status != 202:
        raise RuntimeError((status, job))
    while job['state'] in ('queued', 'running'):
        if time.perf_counter_ns() - start > 90_000_000_000:
            raise TimeoutError(job['job_id'])
        time.sleep(.01)
        status, job = worker.request(url + job['status_url'], token)
        if status != 200:
            raise RuntimeError((status, job))
    if job['state'] != 'succeeded' or job['attempt_number'] != 1:
        raise RuntimeError(job)
    ready = time.perf_counter_ns()
    status, content = worker.request(url + job['file_url'], token)
    end = time.perf_counter_ns()
    sha = hashlib.sha256(content).hexdigest()
    if (status != 200 or job['rows'] != RECORDS or (len(content), sha) != expected
            or sha != job['sha256'] or job['bytes'] != len(content)):
        raise ValueError('Downloaded CSV differs from its SQL reference')
    return dict(client=client+1, from_id=lo, to_id=hi, job_id=job['job_id'],
                register_ms=(registered-start)/1e6, total_ms=(end-start)/1e6,
                download_ms=(end-ready)/1e6, client_start_ns=start, client_end_ns=end,
                rows=job['rows'], bytes=len(content), sha256=sha)


def collect_burst(root, url, tokens, refs, size, repeat):
    barrier = threading.Barrier(size)
    with ThreadPoolExecutor(max_workers=size) as pool:
        tasks = [pool.submit(measure_client, url, tokens[i], barrier, i,
                             f'b{size}-r{repeat}', refs[i]) for i in range(size)]
        values = [task.result() for task in tasks]
    with (root / 'formation.csv').open() as stream:
        formation = dict(csv.reader(stream))
    if len({r['job_id'] for r in values}) != size:
        raise AssertionError('Different owners must have distinct jobs.')
    with closing(sqlite3.connect(root / 'jobs.sqlite')) as db, db:
        for r in values:
            seq, submitted, start, end, tries = db.execute("""
                SELECT jobs.rowid, b.created, a.started, a.ended, jobs.tries
                FROM jobs JOIN bench_submitted b ON b.job=jobs.id
                JOIN attempts a ON a.job=jobs.id WHERE jobs.id=?
                """, (r['job_id'],)).fetchone()
            if tries != 1:
                raise AssertionError('Unexpected repeat')
            r.update(registry_seq=seq, submit_epoch=submitted, claim_epoch=start,
                     finish_epoch=end, queue_ms=1000*(start-submitted),
                     service_ms=1000*(end-start), csv_ms=float(formation[r['job_id']]))
    values.sort(key=lambda r:r['registry_seq'])
    for i, r in enumerate(values):
        if i and r['claim_epoch'] < values[i-1]['finish_epoch']:
            raise AssertionError('Overlapping execution or order mismatch')
        # The SQLite registration observation has millisecond resolution.
        if r['queue_ms'] < -1.1 or r['csv_ms'] > r['service_ms'] + 1.1:
            raise AssertionError('Inconsistent timestamps')
        r.update(rank=i+1, clients=size, repeat=repeat)
    return values


def run_measurements(target):
    rng=random.Random(4607)
    with tempfile.TemporaryDirectory(prefix='queue-measure-') as tmp:
        root=Path(tmp)
        source=root/'v1.sqlite'
        build_source(source, 57_000)
        refs=[reference(source,i) for i in range(max(SIZES))]
        tokens=[secrets.token_urlsafe(24) for _ in refs]
        env,_,_=settings()
        env['EXPORT_CLIENTS']=json.dumps({t:f'reader-{i+1}' for i,t in enumerate(tokens)})
        mgr,url=start_manager(root,env)
        proc=None
        try:
            init_observer(root/'jobs.sqlite')
            proc=subprocess.Popen([sys.executable, str(Path(__file__).resolve()),
                                   '--worker', url, str(root)], env=env)
            rows=[]
            for repeat in range(REPEATS+1):
                sizes=list(SIZES)
                rng.shuffle(sizes)
                for size in sizes:
                    time.sleep(rng.uniform(.02,.22))
                    burst=collect_burst(root,url,tokens,refs,size,repeat)
                    if repeat:
                        rows.extend(burst)
            fields=('clients repeat rank client from_id to_id job_id registry_seq submit_epoch '
                    'claim_epoch finish_epoch client_start_ns client_end_ns register_ms queue_ms '
                    'csv_ms service_ms download_ms total_ms rows bytes sha256').split()
            with target.open('w',newline='',encoding='utf-8') as stream:
                writer=csv.DictWriter(stream,fieldnames=fields)
                writer.writeheader()
                for row in rows:
                    writer.writerow({k:round(v,3) if k.endswith('_ms') else v for k,v in row.items()})
            print(f'{len(rows)} verified downloads; Python {platform.python_version()}; '
                  f'SQLite {sqlite3.sqlite_version}; {platform.system()} {platform.machine()}')
            for size in SIZES:
                g=[r for r in rows if r['clients']==size]
                for name in ('register_ms','queue_ms','csv_ms','total_ms'):
                    print(size,name,round(statistics.median(r[name] for r in g),2))
        finally:
            stop(proc)
            stop(mgr)


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    group=parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--output',type=Path)
    group.add_argument('--worker',nargs=2,metavar=('URL','ROOT'),help=argparse.SUPPRESS)
    args=parser.parse_args()
    if args.worker:
        observed_worker(args.worker[0],Path(args.worker[1]))
    else:
        run_measurements(args.output)
