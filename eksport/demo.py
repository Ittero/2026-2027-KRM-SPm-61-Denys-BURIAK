"""Start the two processes in a private local demo directory."""
import argparse
import json
import os
import secrets
import subprocess
import sys
import tempfile
import time
import webbrowser
from pathlib import Path
from export_core import build_source

HERE=Path(__file__).resolve().parent


def settings():
    client=secrets.token_urlsafe(24)
    second=secrets.token_urlsafe(24)
    env=dict(os.environ,EXPORT_CLIENTS=json.dumps({client:'operator',second:'observer'}),
             EXPORT_WORKER_KEY=secrets.token_urlsafe(32),PYTHONIOENCODING='utf-8')
    return env,client,second


def start_manager(root,env,lease=15,port=0):
    proc=subprocess.Popen([sys.executable,str(HERE/'manager.py'),str(root),'--port',str(port),'--lease',str(lease)],
                          env=env,stdout=subprocess.PIPE,text=True)
    line=proc.stdout.readline().strip()
    if not line:
        proc.wait()
        raise RuntimeError('Сервіс керування не запустився.')
    return proc,'http://127.0.0.1:'+line


def stop(proc):
    if proc is not None and proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=4)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--no-browser',action='store_true')
    p.add_argument('--records',type=int,default=150000)
    p.add_argument('--dispatch', choices=('poll','signal'), default='signal')
    a=p.parse_args()
    if a.records<1:
        p.error('Кількість записів має бути додатною.')
    env,client,_=settings()
    with tempfile.TemporaryDirectory(prefix='export-demo-') as tmp:
        root=Path(tmp)
        build_source(root/'v1.sqlite',a.records)
        mgr=worker=None
        try:
            mgr,url=start_manager(root,env)
            worker=subprocess.Popen([sys.executable,str(HERE/'worker.py'),url,str(root),'--dispatch',a.dispatch],env=env)
            address=url+'/#'+client
            print(address,flush=True)
            print('Для завершення натисніть Ctrl+C.',flush=True)
            if not a.no_browser:
                webbrowser.open(address)
            while mgr.poll() is None and worker.poll() is None:
                time.sleep(.4)
        except KeyboardInterrupt:
            pass
        finally:
            stop(worker)
            stop(mgr)
