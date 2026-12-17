"""Deterministic race tests and API integration tests for waiting claims."""
import csv
import io
import json
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from demo import settings, start_manager, stop
from export_core import build_source
from manager import DispatchSignal
from worker import request, perform


def test():
    checks=[]
    signal=DispatchSignal()
    class Race:
        calls=0
        def claim(self):
            self.calls+=1
            if self.calls==1:
                signal.publish()
                return None
            return {'number':1}
    fake=Race()
    before=time.monotonic()
    assert signal.claim(fake,1000)=={'number':1} and fake.calls==2
    checks.append(['Сповіщення між перевіркою і засинанням', 'Повторне читання черги',fake.calls])
    class Empty:
        def claim(self):
            return None
    before=time.monotonic()
    assert signal.claim(Empty(),100) is None
    elapsed=time.monotonic()-before
    assert elapsed>=.095
    checks.append(['Очікування в порожній черзі','Завершення за тайм-аутом, мс',round(elapsed*1000,2)])
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)
        build_source(root/'v1.sqlite',12)
        env,owner,other=settings()
        role=env['EXPORT_WORKER_KEY']
        mgr,url=start_manager(root,env,lease=.7)
        try:
            grant=lambda t:request(url+'/internal/claim',role,{'wait_ms':t})
            def submit(key,lo=2,hi=7):
                code,body=request(url+'/exports',owner,
                    dict(version='v1',format='csv',from_id=lo,to_id=hi),key)
                assert code==202
                return body['job_id']
            assert [grant(v)[0] for v in (True, -1,1001,'100')]==[400]*4
            checks.append(['Некоректні межі wait_ms','Відмови HTTP 400',4])
            with ThreadPoolExecutor(max_workers=2) as pool:
                fetch=[pool.submit(grant,400) for _ in range(2)]
                time.sleep(.08)
                job=submit('single')
                pair=[f.result() for f in fetch]
            assert sorted(s for s,g in pair)==[200,204]
            active=next(g for s,g in pair if s==200)
            assert active['job_id']==job
            checks.append(['Два очікувачі, одне замовлення','Коди двох відповідей','200 / 204'])
            # Deliberately discard the first grant, as after loss of the HTTP response.
            status,second=grant(1000)
            assert status==200 and second['attempt_number']==2 and second['job_id']==job
            old={'job_id':job,'attempt_id':active['attempt_id']}
            assert request(url+'/internal/renew',role,old)[0]==409
            perform(url,role,root,second,2)
            status,body=request(url+'/exports/'+job+'/file',owner)
            assert status==200 and body==Path(__file__).with_name('example_2_7.csv').read_bytes()
            checks.append(['Втрачена видача та закінчення строку спроби','Друга спроба, еталонних байтів',len(body)])
            job2=submit('before-restart',7,7)
            stop(mgr)
            mgr,url=start_manager(root,env)
            st,after=grant(1000)
            assert st==200 and after['job_id']==job2 and after['attempt_number']==1
            checks.append(['Перезапуск за наявної черги','Замовлення одержано без попереднього сповіщення',1])
            perform(url,role,root,after,2)
            status,body=request(url+'/exports/'+job2+'/file',owner)
            typed=list(csv.DictReader(io.StringIO(body.decode('utf-8'),newline='')))
            assert status==200 and len(typed)==1 and typed[0]['record_id']=='7' and typed[0]['value_milli']==''
            checks.append(['Успішний експорт запису з NULL','Рядків у завантаженому файлі',len(typed)])
        finally:
            stop(mgr)
    return checks


if __name__=='__main__':
    print(json.dumps(test(),ensure_ascii=False,indent=2))
