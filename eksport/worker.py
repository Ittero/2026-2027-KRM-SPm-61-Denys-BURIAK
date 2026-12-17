"""Pull one job at a time. All job state changes go through the manager."""
import argparse
import json
import os
import threading
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from export_core import export_file, digest


def request(url, token, data=None, key=None):
    headers={'Authorization':'Bearer '+token}
    body=None
    if data is not None:
        headers['Content-Type']='application/json'
        body=json.dumps(data).encode()
    if key:
        headers['Idempotency-Key']=key
    req=Request(url,body,headers)
    try:
        response=urlopen(req, timeout=10)
    except HTTPError as exc:
        response=exc
    with response:
        raw=response.read()
        if raw and response.headers.get_content_type()=='application/json':
            raw=json.loads(raw)
        return response.status,raw


def perform(url, token, root, grant, batch, after_batch=None):
    identity={name:grant[name] for name in ('job_id','attempt_id')}
    def post(action,extra=None):
        return request(url+'/internal/'+action,token,identity | (extra or {}))
    stopped=threading.Event()
    obsolete=threading.Event()
    def renew():
        while not stopped.wait(grant['lease_seconds']/3):
            try:
                status,_=post('renew')
                if status == 409:
                    obsolete.set()
                    return
            except (OSError,URLError):
                continue
    def progress(rows):
        if obsolete.is_set():
            raise InterruptedError('Строк виконання минув.')
        if after_batch:
            after_batch(rows)
    thread=threading.Thread(target=renew,daemon=True)
    thread.start()
    try:
        src=root/(grant['version']+'.sqlite')
        if not src.exists():
            post('fail',{'error':'SOURCE_UNAVAILABLE'})
            return
        name=grant['job_id']+'.'+grant['attempt_id']+'.csv'
        dest=root/'files'/name
        rows=export_file(src,dest,grant['from_id'],grant['to_id'],batch=batch,after_batch=progress)
        meta={'rows':rows,'bytes':dest.stat().st_size,'sha256':digest(dest)}
        while not obsolete.is_set():
            try:
                status,_=post('complete',meta)
                if status in (200,409):
                    break
                if status < 500:
                    raise RuntimeError('Підтвердження відхилено: '+str(status))
            except (OSError,URLError):
                pass
            time.sleep(.25)
    except InterruptedError:
        return
    except Exception:
        post('fail',{'error':'EXPORT_FAILED'})
        raise
    finally:
        stopped.set()
        thread.join()


def run(url,root,batch=1024,once=False,after_batch=None,dispatch="poll"):
    token=os.environ['EXPORT_WORKER_KEY']
    while True:
        try:
            payload = {'wait_ms': 1000} if dispatch == 'signal' else {}
            status,grant=request(url+'/internal/claim',token,payload)
            if status==200:
                perform(url,token,root,grant,batch,after_batch)
                if once:
                    return
                continue
            if status == 204 and dispatch == 'signal':
                continue
            if status!=204:
                raise RuntimeError('Запит завдання відхилено: '+str(status))
        except (URLError,TimeoutError):
            pass
        time.sleep(.2)


if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('url')
    p.add_argument('root',type=Path)
    p.add_argument('--batch',type=int,default=1024)
    p.add_argument('--dispatch', choices=('poll','signal'), default='poll')
    args=p.parse_args()
    run(args.url,args.root,args.batch,dispatch=args.dispatch)
