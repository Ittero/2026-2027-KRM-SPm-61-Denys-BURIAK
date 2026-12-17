"""End-to-end tests of independent processes. --paused-worker is used only by this test."""
from contextlib import closing
import csv
import hashlib
import io
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from demo import HERE,settings,start_manager,stop
from export_core import build_source
from worker import request,run


def wait_until(read,accept=bool,timeout=18):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        value=read()
        if accept(value):
            return value
        time.sleep(.04)
    raise TimeoutError('Очікувана подія не відбулася.')


def paused_worker(url,root):
    def after_batch(n):
        (root/'paused.txt').write_text(str(n))
        while True:
            time.sleep(.2)
    run(url,root,2,once=True,after_batch=after_batch)


def test():
    results=[]
    events=[]
    start=time.monotonic()
    def event(title,**data):
        events.append({'elapsed_s':round(time.monotonic()-start,3),'event':title,**data})
    def passed(title,detail):
        results.append({'test':title,'result':'PASS','observed':detail})
    params={'version':'v1','from_id':2,'to_id':7,'format':'csv'}
    expected=(HERE/'example_2_7.csv').read_bytes()
    with tempfile.TemporaryDirectory(prefix='export-verify-') as temp:
        root=Path(temp)
        build_source(root/'v1.sqlite',12)
        env,owner,other=settings()
        role=env['EXPORT_WORKER_KEY']
        mgr=w=None
        try:
            mgr,url=start_manager(root,env,lease=1.5)
            def http(path,token=owner,data=None,key=None):
                return request(url+path,token,data,key)
            def create(key,changes=None):
                status,job=http('/exports',data=params | (changes or {}),key=key)
                assert status==202,(status,job)
                return job
            def once():
                return subprocess.Popen([sys.executable,'-c',
                    'import sys;from pathlib import Path;from worker import run;run(sys.argv[1],Path(sys.argv[2]),2,True)',
                    url,str(root)],cwd=HERE,env=env)
            with ThreadPoolExecutor(max_workers=2) as pool:
                pair=list(pool.map(lambda _:create('sample-27'),range(2)))
            assert pair[0]['job_id']==pair[1]['job_id']
            job=pair[0]['job_id']
            path='/exports/'+job
            passed('Одночасна реєстрація','2 × HTTP 202, спільний job_id')
            event('queued',job_id=job)
            assert http('/exports',data=params|{'to_id':8},key='sample-27')[0]==409
            passed('Конфлікт ключа','HTTP 409')
            assert http(path+'/file')[0]==409
            assert http(path,other)[0]==http(path+'/file',other)[0]==404
            assert http('/internal/claim',owner,{})[0]==403
            passed('Межі доступу','неготовий файл 409, чужий стан і файл 404, службовий API 403')
            w=subprocess.Popen([sys.executable,str(HERE/'test_services.py'),'--paused-worker',url,str(root)],env=env)
            wait_until(lambda:(root/'paused.txt').exists())
            mid=http(path)[1]
            assert mid['state']=='running' and mid['attempt_number']==1
            parts=list((root/'files').glob('*.part'))
            assert len(parts)==1
            fragment=parts[0].read_bytes()
            assert len(list(csv.reader(io.StringIO(fragment.decode(),newline=''))))-1==2
            assert http(path+'/file')[0]==409
            with closing(sqlite3.connect(root/'jobs.sqlite')) as db, db:
                previous=db.execute('SELECT active FROM jobs WHERE id=?',(job,)).fetchone()[0]
            event('running',attempt=1,partial_rows=2,partial_bytes=len(fragment))
            w.kill()
            w.wait(timeout=5)
            w=None
            event('worker_killed',attempt=1)
            passed('Зупинка процесу посеред вибірки',f'2 записи, {len(fragment)} байт у тимчасовому файлі, завантаження 409')
            w=once()
            end=wait_until(lambda:http(path)[1],lambda s:s['state']=='succeeded')
            assert w.wait(timeout=6)==0
            w=None
            assert end['attempt_number']==2 and end['job_id']==job
            code,body=http(path+'/file')
            assert code==200 and body==expected
            rows=list(csv.DictReader(io.StringIO(body.decode(),newline='')))
            assert [int(r['record_id']) for r in rows]==list(range(2,8))
            assert end['rows']==6 and end['bytes']==len(body)==244
            assert hashlib.sha256(body).hexdigest()==end['sha256']
            event('succeeded',attempt=2,records=len(rows),bytes=len(body),sha256=end['sha256'])
            passed('Повторний експорт з початку','спроба 2, той самий job_id, записи 2–7, побайтовий збіг, 244 байти')
            with closing(sqlite3.connect(root/'jobs.sqlite')) as db, db:
                history=db.execute('SELECT outcome FROM attempts WHERE job=? ORDER BY number',(job,)).fetchall()
                assert history==[('expired',),('succeeded',)]
                current=db.execute('SELECT active FROM jobs WHERE id=?',(job,)).fetchone()[0]
            meta={k:end[k] for k in ('rows','bytes','sha256')}
            assert http('/internal/complete',role,dict(job_id=job,attempt_id=previous,**meta))[0]==409
            assert http('/internal/renew',role,dict(job_id=job,attempt_id=previous))[0]==409
            assert http(path+'/file')[1]==expected
            passed('Запізніла спроба','подовження й підтвердження 409, опублікований CSV збережено')
            assert http('/internal/complete',role,dict(job_id=job,attempt_id=current,**meta))[0]==200
            assert http(path)[1]['sha256']==end['sha256']
            passed('Повтор підтвердження','HTTP 200, незмінний SHA-256')
            port=int(url.rsplit(':',1)[1])
            stop(mgr)
            mgr,url=start_manager(root,env,lease=1.5,port=port)
            assert http(path+'/file')==(200,expected)
            passed('Перезапуск керування','збережено завдання та файл після перезапуску процесу')
            empty=create('empty',{'from_id':15,'to_id':19})
            w=once()
            assert w.wait(timeout=12)==0
            w=None
            estatus=http(empty['status_url'])[1]
            assert estatus['state']=='succeeded' and estatus['rows']==0
            assert http(estatus['file_url'])[1]==expected.split(b'\r\n')[0]+b'\r\n'
            passed('Порожня вибірка','0 записів, у CSV лише заголовок')
            new=create('race')
            with ThreadPoolExecutor(max_workers=2) as pool:
                grants=list(pool.map(lambda _:http('/internal/claim',role,{}),range(2)))
            assert sorted(status for status,_ in grants)==[200,204]
            grant=next(g for status,g in grants if status==200)
            assert grant['job_id']==new['job_id']
            passed('Конкурентний запит роботи','одна видача (200), другий запит отримав 204')
        finally:
            stop(w)
            stop(mgr)
    print(json.dumps({'scenarios':results,'recovery_trace':events},ensure_ascii=False,indent=2))


if __name__=='__main__':
    if len(sys.argv)>1 and sys.argv[1]=='--paused-worker':
        paused_worker(sys.argv[2],Path(sys.argv[3]))
    else:
        test()
