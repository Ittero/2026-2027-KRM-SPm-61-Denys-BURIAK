"""Measure the same ordered burst under one, two and four real worker processes."""
from contextlib import closing
import argparse
import csv
import hashlib
import io
import itertools
import json
import os
import platform
import random
import shutil
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch
import worker
from demo import settings, start_manager, stop
from export_core import build_source
from measure_queue import init_observer

HERE = Path(__file__).resolve().parent
SIZES = [120000,500,120000,500,120000,500,120000,500]
BOUNDS = [(1000*i+1,1000*i+n) for i,n in enumerate(SIZES)]
def reference(source, lo, hi):
    with closing(sqlite3.connect(source)) as db, db:
        cur=db.execute('SELECT record_id,station,elapsed_s,value_milli,note FROM signals WHERE record_id BETWEEN ? AND ? ORDER BY record_id',(lo,hi))
        out=io.StringIO(newline='')
        writer=csv.writer(out,lineterminator='\r\n')
        writer.writerow([d[0] for d in cur.description])
        writer.writerows(cur)
        return out.getvalue().encode('utf-8')

def observed_worker(root, url):
    call=worker.request
    marker=root/f'worker-{os.getpid()}.ready'
    def observe(address, token, data=None, key=None):
        if address.endswith('/internal/claim') and not marker.exists():
            marker.touch()
        return call(address,token,data,key)
    with patch.object(worker,'request',observe):
        worker.run(url,root,batch=1024,dispatch='signal')

def receive(url,owner,jid,expected,start,rows):
    end_by = time.monotonic()+50
    while time.monotonic()<end_by:
        status,job=worker.request(url+'/exports/'+jid,owner)
        assert status==200
        if job['state']=='succeeded':
            break
        assert job['state'] in ('running','queued')
        time.sleep(.02)
    else:
        raise TimeoutError(jid)
    status,data=worker.request(url+job['file_url'],owner)
    end=time.perf_counter_ns()
    sha=hashlib.sha256(data).hexdigest()
    assert status==200 and data==expected and sha==job['sha256']
    assert job['rows']==rows and job['bytes']==len(data) and job['attempt_number']==1
    return dict(job_id=jid,rows=rows,bytes=len(data),sha256=sha,start_ns=start,end_ns=end,total_ms=(end-start)/1e6)

def trial(source, refs, workers, rep, order):
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)
        shutil.copyfile(source,root/'v1.sqlite')
        env,owner,_=settings()
        mgr,url=start_manager(root,env)
        procs=[]
        try:
            init_observer(root/'jobs.sqlite')
            for _ in range(workers):
                procs.append(subprocess.Popen([sys.executable,__file__,'--worker',str(root),url],env=env))
            deadline=time.monotonic()+10
            while len(list(root.glob('*.ready')))<workers:
                if time.monotonic()>deadline:
                    raise TimeoutError('Worker startup')
                time.sleep(.01)
            time.sleep(.08)
            futures=[]
            with ThreadPoolExecutor(max_workers=len(BOUNDS)) as clients:
                for pos,((lo,hi),ref) in enumerate(zip(BOUNDS,refs),1):
                    start=time.perf_counter_ns()
                    status,job=worker.request(url+'/exports',owner,dict(version='v1',format='csv',from_id=lo,to_id=hi),f'slot-{pos}')
                    assert status==202
                    futures.append(clients.submit(receive,url,owner,job['job_id'],ref,start,hi-lo+1))
                results=[f.result() for f in futures]
            with closing(sqlite3.connect(root/'jobs.sqlite')) as db, db:
                for pos,r in enumerate(results,1):
                    rank,submitted,claim,finish,tries,count=db.execute(
                        'SELECT j.rowid,b.created,a.started,a.ended,j.tries,(SELECT COUNT(*) FROM attempts WHERE job=j.id) '
                        'FROM jobs j JOIN bench_submitted b ON b.job=j.id JOIN attempts a ON a.job=j.id WHERE j.id=?',(r['job_id'],)).fetchone()
                    assert rank==pos and tries==count==1
                    q=(claim-submitted)*1000
                    assert q>=-1.1
                    r.update(repeat=rep,order=order,workers=workers,position=pos,from_id=BOUNDS[pos-1][0],to_id=BOUNDS[pos-1][1],
                             submit_epoch=submitted,claim_epoch=claim,finish_epoch=finish,queue_ms=q,service_ms=(finish-claim)*1000)
            span=(max(r['end_ns'] for r in results)-min(r['start_ns'] for r in results))/1e9
            concurrency=max(sum(r['claim_epoch']<=s['claim_epoch']<r['finish_epoch'] for r in results) for s in results)
            assert concurrency<=workers and len({r['job_id'] for r in results})==len(results)
            med=lambda vals:statistics.median(vals)
            summary=dict(repeat=rep,order=order,workers=workers,span_s=span,rate=len(results)/span,
                         queue_ms=med(r['queue_ms'] for r in results),total_ms=med(r['total_ms'] for r in results),
                         short_ms=med(r['total_ms'] for r in results if r['rows']==500),
                         long_ms=med(r['total_ms'] for r in results if r['rows']>500),
                         second_ms=results[1]['total_ms'],max_overlap=concurrency)
            return results,summary
        finally:
            for proc in procs:
                stop(proc)
            stop(mgr)

def write_csv(path,rows):
    with path.open('w',newline='',encoding='utf-8') as stream:
        writer=csv.DictWriter(stream,fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)

def run(output):
    orders=list(itertools.permutations([1,2,4]))
    random.Random(3017).shuffle(orders)
    with tempfile.TemporaryDirectory() as tmp:
        source=Path(tmp)/'source.sqlite'
        build_source(source,130000)
        refs=[reference(source,*pair) for pair in BOUNDS]
        rows=[]
        sums=[]
        for rep, order in enumerate([(1,2,4),*orders]):
            for i,workers in enumerate(order,1):
                r,s=trial(source,refs,workers,rep,i)
                if rep:
                    rows.extend(r)
                    sums.append(s)
                print(rep,workers,round(s['rate'],2),flush=True)
        output.mkdir(parents=True,exist_ok=True)
        write_csv(output/'replicas_jobs.csv',rows)
        write_csv(output/'replicas_trials.csv',sums)
        meta=dict(python=platform.python_version(),sqlite=sqlite3.sqlite_version,platform=platform.platform(),
                  cpu_affinity=sorted(os.sched_getaffinity(0)) if hasattr(os,'sched_getaffinity') else None,
                  batch=1024,dispatch='signal',poll_interval_ms=20,records=130000,orders=orders,seed=3017,
                  reference=[{'position':i,'lo':p[0],'hi':p[1],'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()} for i,(p,b) in enumerate(zip(BOUNDS,refs),1)])
        (output/'replicas_environment.json').write_text(json.dumps(meta,indent=2),encoding='utf-8')

if __name__=='__main__':
    ap=argparse.ArgumentParser()
    g=ap.add_mutually_exclusive_group(required=True)
    g.add_argument('--worker',nargs=2)
    g.add_argument('--output',type=Path)
    a=ap.parse_args()
    if a.worker:
        observed_worker(Path(a.worker[0]),a.worker[1])
    else:
        run(a.output)
