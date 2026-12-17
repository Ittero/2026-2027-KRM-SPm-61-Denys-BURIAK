"""Save an actual HTTP export plus its request, transition history and client checks."""
from contextlib import closing
import argparse
import csv
import hashlib
import io
import json
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from demo import HERE, settings, start_manager, stop
from export_core import build_source
from worker import request


def capture(out):
    out.mkdir(exist_ok=True,parents=True)
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)
        build_source(root/'v1.sqlite',12)
        env,owner,_=settings()
        mgr,url=start_manager(root,env)
        proc=None
        try:
            params=dict(version='v1',from_id=2,to_id=7,format='csv')
            status,queued=request(url+'/exports',owner,params,'demo-2-7')
            assert status==202 and queued['state']=='queued'
            early=request(url+queued['status_url']+'/file',owner)[0]
            assert early==409
            proc=subprocess.Popen([sys.executable,str(HERE/'worker.py'),url,str(root),'--dispatch','signal'],env=env)
            deadline=time.monotonic()+15
            while time.monotonic()<deadline:
                status,state=request(url+queued['status_url'],owner)
                if state['state']=='succeeded':
                    break
                time.sleep(.02)
            assert state['state']=='succeeded'
            status,b=request(url+state['file_url'],owner)
            assert status==200 and b==(HERE/'example_2_7.csv').read_bytes()
            assert hashlib.sha256(b).hexdigest()==state['sha256']
            assert list(csv.DictReader(io.StringIO(b.decode(),newline='')))[-1]['value_milli']==''
            with closing(sqlite3.connect(root/'jobs.sqlite')) as db, db:
                db.row_factory=sqlite3.Row
                journal=[dict(r) for r in db.execute('SELECT number,started,ended,outcome FROM attempts WHERE job=?',(state['job_id'],))]
            (out/'result.csv').write_bytes(b)
            (out/'trace.json').write_text(json.dumps(dict(request=params,registration=queued,before_ready=early,
                final_status=state,history=journal,download_status=status,verified=True),indent=2),encoding='utf-8')
        finally:
            stop(proc)
            stop(mgr)


if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--output',type=Path,required=True)
    capture(p.parse_args().output)
