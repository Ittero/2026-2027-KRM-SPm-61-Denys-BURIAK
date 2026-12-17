"""Перевірка повторного надсилання після втрати відповіді про реєстрацію."""
from contextlib import closing
import argparse, base64, csv, hashlib, io, json, sqlite3, subprocess, sys, tempfile
from pathlib import Path
from export_core import build_source
from demo import settings, start_manager, stop, HERE

def run_case(variant, scenario, repetition):
    with tempfile.TemporaryDirectory() as temp:
        root=Path(temp)
        build_source(root/'v1.sqlite',12)
        env,owner,_=settings()
        mgr,url=start_manager(root,env)
        worker=None
        try:
            worker=subprocess.Popen([sys.executable,str(HERE/'worker.py'),url,str(root),'--dispatch','signal'],env=env)
            out=subprocess.check_output(['node',str(HERE/'retry_client.mjs'),url,variant,scenario],
                                         cwd=HERE,env=dict(env,DEMO_OWNER=owner),timeout=30)
            result=json.loads(out)
            data=base64.b64decode(result.pop('bytes'))
            same=(scenario=='retry' or (scenario=='reload' and variant=='revised'))
            assert result['same_key']==result['same_job']==same
            rows=list(csv.DictReader(io.StringIO(data.decode('utf-8'),newline='')))
            assert [int(r['record_id']) for r in rows]==list(range(2,9 if scenario=='changed' else 8))
            if scenario!='changed': assert data==(HERE/'example_2_7.csv').read_bytes()
            with closing(sqlite3.connect(root/'jobs.sqlite')) as db, db:
                count=db.execute('SELECT COUNT(*) FROM jobs').fetchone()[0]
                n=db.execute("SELECT COUNT(*) FROM attempts WHERE outcome='succeeded'").fetchone()[0]
            assert count==n==(1 if same else 2)
            return dict(client=variant,case=scenario,repeat=repetition,**result,jobs=count,attempts=n,
                        records=len(rows),size=len(data),sha256=hashlib.sha256(data).hexdigest())
        finally:
            stop(worker)
            stop(mgr)

if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('--out',type=Path,default=Path('retry_repeat'))
    args=ap.parse_args()
    args.out.mkdir(exist_ok=True,parents=True)
    records=[]
    for rep in range(1,4):
        for case in ['retry','reload','changed']:
            for client in ['original','revised']:
                row=run_case(client,case,rep)
                records.append(row)
                print(rep,case,client,row['jobs'],row['size'],flush=True)
    version=subprocess.check_output(['node','--version'],text=True).strip()
    (args.out/'retry.json').write_text(json.dumps(dict(node=version,python=sys.version,sqlite=sqlite3.sqlite_version,runs=records),indent=2),encoding='utf-8')
