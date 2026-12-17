"""Reproduce the illustrated export on a real Chromium browser and two local services."""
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
import threading
import time
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from demo import settings, start_manager, stop
from export_core import build_source, open_source
from worker import run


def observed_worker(url, root):
    def checkpoint(count):
        with (root/'rows_written.txt').open('a') as stream:
            stream.write(str(count)+'\n')
        if count == 2:
            deadline=time.monotonic()+60
            while not (root/'continue').exists():
                if time.monotonic()>deadline:
                    raise TimeoutError('Screenshot checkpoint timed out.')
                time.sleep(.025)
    run(url,root,batch=2,once=True,after_batch=checkpoint,dispatch='signal')


class TextViewer(SimpleHTTPRequestHandler):
    extensions_map={**SimpleHTTPRequestHandler.extensions_map,'.csv':'text/plain; charset=utf-8'}
    def log_message(self,*args):
        pass


def illustrate(output, chromium):
    from playwright.sync_api import sync_playwright, expect
    output.mkdir(parents=True,exist_ok=True)
    events=[]
    data={'version':'v1','from_id':2,'to_id':7,'format':'csv'}
    source_sql='SELECT record_id,station,elapsed_s,value_milli,note FROM signals WHERE record_id BETWEEN ? AND ? ORDER BY record_id'
    with tempfile.TemporaryDirectory(prefix='illustrated-export-') as tmp:
        root=Path(tmp)
        build_source(root/'v1.sqlite',12)
        env,owner,_=settings()
        mgr,url=start_manager(root,env)
        worker=None
        try:
            with sync_playwright() as play:
                browser=play.chromium.launch(executable_path=chromium,args=['--no-sandbox','--disable-dev-shm-usage'])
                try:
                    context=browser.new_context(viewport={'width':724,'height':720},device_scale_factor=2.5,accept_downloads=True,locale='uk-UA')
                    page=context.new_page()
                    page.goto(url+'/#'+owner)
                    submit=page.get_by_role('button',name='Замовити експорт')
                    expect(submit).to_be_enabled()
                    page.get_by_label('Перший номер').fill('2')
                    page.get_by_label('Останній номер').fill('7')
                    submit.focus()
                    page.locator('main').screenshot(path=str(output/'01_selection.png'))
                    with page.expect_response(lambda r:r.url==url+'/exports' and r.request.method=='POST') as initial:
                        submit.click()
                    reg=initial.value
                    registration=reg.json()
                    job=registration['job_id']
                    assert reg.status==202 and reg.request.post_data_json==data
                    assert registration['state']=='queued' and registration['attempt_number']==0
                    expect(page.locator('#state')).to_have_text('У черзі')
                    expect(page.locator('#download')).to_be_hidden()
                    page.locator('#result').screenshot(path=str(output/'02_queued.png'))
                    events.append(dict(state='queued',active_attempts=0))
                    worker=subprocess.Popen([sys.executable,str(Path(__file__).resolve()),'--worker',url,str(root)],env=env)
                    expect(page.locator('#state')).to_have_text('Виконується',timeout=10000)
                    expect(page.locator('#attempt')).to_have_text('1')
                    expect(page.locator('#download')).to_be_hidden()
                    assert (root/'rows_written.txt').read_text().splitlines()==['2']
                    parts=list((root/'files').glob('*.part'))
                    assert len(parts)==1
                    partial_rows=list(csv.DictReader(io.StringIO(parts[0].read_bytes().decode(),newline='')))
                    assert [r['record_id'] for r in partial_rows]==['2','3']
                    early=context.request.get(url+registration['status_url']+'/file')
                    assert early.status==409
                    with closing(sqlite3.connect(root/'jobs.sqlite')) as db, db:
                        active,tries,state=db.execute('SELECT active,tries,state FROM jobs WHERE id=?',(job,)).fetchone()
                    assert tries==1 and state=='running'
                    events.append(dict(state=state,attempt=tries,attempt_id=active,
                                       flushed_record_ids=[2,3],early_file_status=early.status))
                    page.locator('#result').screenshot(path=str(output/'03_running.png'))
                    (root/'continue').touch()
                    expect(page.locator('#state')).to_have_text('Готово',timeout=10000)
                    expect(page.locator('#download')).to_be_visible()
                    final=context.request.get(url+registration['status_url']).json()
                    expect(page.locator('#job')).to_have_text(job)
                    expect(page.locator('#sha')).to_have_text(final['sha256'])
                    expect(page.locator('#size')).to_have_text('Записів: 6 · Байтів: 244')
                    page.locator('#result').screenshot(path=str(output/'04_ready.png'))
                    with page.expect_download() as ticket:
                        page.locator('#download').click()
                    dl=ticket.value
                    assert dl.suggested_filename=='measurements.csv'
                    target=output/dl.suggested_filename
                    dl.save_as(target)
                    raw=target.read_bytes()
                    assert worker.wait(timeout=5)==0
                    assert (root/'rows_written.txt').read_text().splitlines()==['2','4','6']
                    assert final['state']=='succeeded' and final['rows']==6 and final['bytes']==len(raw)==244
                    assert hashlib.sha256(raw).hexdigest()==final['sha256']
                    with closing(open_source(root/'v1.sqlite')) as db, db:
                        rows=db.execute(source_sql,(2,7)).fetchall()
                    parsed=list(csv.DictReader(io.StringIO(raw.decode('utf-8'),newline='')))
                    typed=[(int(r['record_id']),r['station'],int(r['elapsed_s']),int(r['value_milli']) if r['value_milli'] else None,r['note']) for r in parsed]
                    assert typed==rows
                    with closing(sqlite3.connect(root/'jobs.sqlite')) as db, db:
                        db.row_factory=sqlite3.Row
                        history=[dict(r) for r in db.execute('SELECT id,number,started,ended,outcome FROM attempts WHERE job=?',(job,))]
                    assert len(history)==1 and history[0]['id']==active
                    # Chromium renders this already downloaded file in its native plain-text viewer.
                    with ThreadingHTTPServer(('127.0.0.1',0),partial(TextViewer,directory=str(output))) as viewer:
                        thread=threading.Thread(target=viewer.serve_forever,daemon=True)
                        thread.start()
                        try:
                            pg=context.new_page()
                            cdp=context.new_cdp_session(pg)
                            cdp.send('Page.setFontSizes',{'fontSizes':{'fixed':19,'standard':19}})
                            resp=pg.goto(f'http://127.0.0.1:{viewer.server_port}/measurements.csv')
                            assert resp.body()==raw
                            pre=pg.locator('pre')
                            assert pre.inner_text().replace('\r\n','\n')==raw.decode().replace('\r\n','\n')
                            pg.screenshot(path=str(output/'05_download.png'),
                                          clip={'x':0,'y':0,'width':724,'height':int(pre.bounding_box()['height'])+24})
                        finally:
                            viewer.shutdown()
                            thread.join()
                    events.append(dict(state='succeeded',attempt=1,rows=6,bytes=len(raw),sha256=final['sha256']))
                    trace=dict(request=data,registration_status=reg.status,registration=registration,events=events,
                               batch_rows=2,cumulative_rows=[2,4,6],final_status=final,history=history,
                               download_filename=target.name,sql_match=True,sha256=final['sha256'],
                               capture_conditions='worker started after registration; paused after first flush for the running screenshot')
                    (output/'browser_trace.json').write_text(json.dumps(trace,indent=2,ensure_ascii=False)+'\n',encoding='utf-8')
                    print(job,final['rows'],final['bytes'],final['sha256'])
                finally:
                    browser.close()
        finally:
            (root/'continue').touch()
            stop(worker)
            stop(mgr)


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    group=parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--worker',nargs=2)
    group.add_argument('--output',type=Path)
    parser.add_argument('--chromium',default=None)
    args=parser.parse_args()
    if args.worker:
        observed_worker(args.worker[0],Path(args.worker[1]))
    else:
        illustrate(args.output,args.chromium)
