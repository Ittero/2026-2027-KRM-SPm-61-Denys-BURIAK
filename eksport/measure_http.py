"""Measure the client's full HTTP cycle with an independently running worker."""
import argparse
import csv
import hashlib
import random
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from demo import HERE,settings,start_manager,stop
from export_core import build_source
from worker import request


def measure(output):
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)
        build_source(root/'v1.sqlite',150000)
        env,owner,_=settings()
        mgr,url=start_manager(root,env)
        worker=subprocess.Popen([sys.executable,str(HERE/'worker.py'),url,str(root)],env=env)
        try:
            counts=[10000,50000,150000]
            trials=[(n,r) for r in range(1,6) for n in counts]
            random.Random(37).shuffle(trials)
            baseline={}
            with (HERE/'measurements.csv').open() as f:
                for row in csv.DictReader(f):
                    baseline[int(row['records'])]=row['sha256']
            with output.open('w',newline='',encoding='utf-8') as log:
                writer=csv.writer(log)
                writer.writerow(['records','repeat','register_ms','until_ready_ms','download_ms','total_ms','bytes','sha256'])
                for n,r in [(n,0) for n in counts]+trials:
                    start=time.perf_counter()
                    code,job=request(url+'/exports',owner,dict(version='v1',from_id=1,to_id=n,format='csv'),f'{n}-{r}')
                    assert code==202
                    registered=time.perf_counter()
                    while job['state'] in ('queued','running'):
                        if time.perf_counter()-start>30:
                            raise TimeoutError(job['job_id'])
                        time.sleep(.01)
                        status,job=request(url+job['status_url'],owner)
                        assert status==200
                    ready=time.perf_counter()
                    status,body=request(url+job['file_url'],owner)
                    finish=time.perf_counter()
                    assert status==200 and job['rows']==n and len(body)==job['bytes']
                    sha=hashlib.sha256(body).hexdigest()
                    assert sha==job['sha256']==baseline[n]
                    if r:
                        times=(registered-start,ready-start,finish-ready,finish-start)
                        writer.writerow([n,r,*[round(t*1000,3) for t in times],len(body),sha])
        finally:
            stop(worker)
            stop(mgr)


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--output',type=Path,required=True)
    measure(parser.parse_args().output)
