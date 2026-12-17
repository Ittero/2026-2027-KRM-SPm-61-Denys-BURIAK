"""Two publication faults on loopback; all state changes use the application HTTP API."""
from contextlib import closing
import argparse
import hashlib
import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
import worker
from demo import settings, start_manager, stop
from export_core import build_source, digest
from manager import Handler, DispatchSignal
from registry import Registry

HERE = Path(__file__).resolve().parent


def wait_for(predicate, seconds=12):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        value = predicate()
        if value:
            return value
        time.sleep(.01)
    raise TimeoutError('Expected observation did not arrive')


def controlled_server(root):
    class LostReply(Handler):
        def reply(self, code, data, *args, **kwargs):
            if self.path == '/internal/complete' and code == 200:
                with (root / 'acks.log').open('a') as stream:
                    print(code, file=stream)
                if not (root / 'committed').exists():
                    (root / 'committed').touch()
                    wait_for(lambda: (root / 'release').exists())
                    self.close_connection = True
                    self.connection.shutdown(socket.SHUT_RDWR)
                    return
            return super().reply(code, data, *args, **kwargs)
    (root / 'files').mkdir()
    with ThreadingHTTPServer(('127.0.0.1', 0), LostReply) as server:
        server.dispatch_signal = DispatchSignal()
        server.registry = Registry(root, lease=8)
        server.clients = json.loads(os.environ['EXPORT_CLIENTS'])
        server.worker_key = os.environ['EXPORT_WORKER_KEY']
        print(server.server_port, flush=True)
        server.serve_forever()


def gated_worker(root, url):
    real_request = worker.request

    def gate(address, token, data=None, key=None):
        if address.endswith('/internal/complete'):
            (root / 'before_complete').write_text(json.dumps(data))
            wait_for(lambda: (root / 'release').exists())
        return real_request(address, token, data, key)
    with patch.object(worker, 'request', gate):
        worker.run(url, root, batch=2, once=True, dispatch='signal')


def observed_worker(root, url):
    call = worker.request
    def capture(address, token, data=None, key=None):
        try:
            reply = call(address, token, data, key)
        except OSError as exc:
            if address.endswith('/internal/complete'):
                with (root/'client_acks.log').open('a') as stream:
                    print(type(exc).__name__, file=stream)
            raise
        if address.endswith('/internal/complete'):
            with (root/'client_acks.log').open('a') as stream:
                print(reply[0], file=stream)
        return reply
    with patch.object(worker, 'request', capture):
        worker.run(url, root, batch=2, once=True, dispatch='signal')


def case(kind):
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        build_source(root / 'v1.sqlite', 12)
        env, owner, _ = settings()
        mgr = proc = None
        origin = time.monotonic()
        events = []
        expected = (HERE / 'example_2_7.csv').read_bytes()
        try:
            if kind == 'A':
                mgr, url = start_manager(root, env, lease=.8)
            else:
                mgr = subprocess.Popen([sys.executable, __file__, '--server', str(root)], env=env,
                                       stdout=subprocess.PIPE, text=True)
                url = 'http://127.0.0.1:' + mgr.stdout.readline().strip()
            code, entry = worker.request(url + '/exports', owner, dict(version='v1', format='csv', from_id=2, to_id=7), 'publication')
            assert code == 202
            jid = entry['job_id']
            def observe(label):
                st, status = worker.request(url + '/exports/' + jid, owner)
                fc, content = worker.request(url + '/exports/' + jid + '/file', owner)
                assert st == 200
                if fc == 200:
                    assert content == expected and status['rows']==6 and status['bytes']==len(expected)
                    assert hashlib.sha256(content).hexdigest()==status['sha256']
                with closing(sqlite3.connect(root / 'jobs.sqlite')) as db, db:
                    history = [dict(attempt_id=a, number=n, outcome=o) for a,n,o in db.execute(
                        'SELECT id,number,outcome FROM attempts WHERE job=? ORDER BY number', (jid,))]
                files = [{'name':p.name, 'bytes':p.stat().st_size, 'sha256':digest(p)}
                         for p in sorted((root/'files').iterdir())]
                events.append(dict(point=label, time_ms=round((time.monotonic()-origin)*1000,2),
                                   status=status, file_http=fc, history=history, files=files))
                return events[-1]
            observe('registered')
            script = [sys.executable, __file__, '--gated', str(root), url] if kind == 'A' else [
                sys.executable, __file__, '--observed', str(root), url]
            proc = subprocess.Popen(script, env=env)
            marker = root / ('before_complete' if kind == 'A' else 'committed')
            wait_for(marker.exists)
            at_cut = observe('before_complete' if kind == 'A' else 'after_commit_before_reply')
            assert len(at_cut['files']) == 1 and at_cut['files'][0]['bytes'] == len(expected)
            if kind == 'A':
                assert at_cut['file_http'] == 409 and at_cut['status']['state'] == 'running'
                proc.kill()
                proc.wait(timeout=5)
                observe('worker_stopped')
                proc = subprocess.Popen([sys.executable, str(HERE/'worker.py'),url,str(root),'--dispatch','signal'],env=env)
                wait_for(lambda: worker.request(url+'/exports/'+jid,owner)[1]['state']=='succeeded')
                stale = json.loads(marker.read_text())
                old_http, _ = worker.request(url+'/internal/complete',env['EXPORT_WORKER_KEY'],stale)
                final = observe('recovered')
                assert old_http == 409 and [x['outcome'] for x in final['history']] == ['expired','succeeded']
                assert final['file_http']==200 and len(final['files'])==2
                assert final['files'][0]['sha256']==final['files'][1]['sha256']==final['status']['sha256']
                special = {'stale_complete_http':old_http}
            else:
                assert at_cut['file_http']==200 and at_cut['status']['state']=='succeeded'
                (root/'release').touch()
                wait_for(lambda: len((root/'acks.log').read_text().splitlines())>=2)
                assert proc.wait(timeout=5)==0
                acknowledgements=(root/'client_acks.log').read_text().splitlines()
                assert acknowledgements==['RemoteDisconnected','200']
                final = observe('repeated_complete')
                assert final['status']==at_cut['status'] and final['files']==at_cut['files']
                assert final['history']==at_cut['history'] and len(final['history'])==1
                special = {'first_reply_delivered':False,'server_complete_codes':[200,200],'worker_observed':acknowledgements}
            return dict(case=kind,job_id=jid,events=events,**special)
        finally:
            stop(proc)
            stop(mgr)


if __name__ == '__main__':
    ap=argparse.ArgumentParser()
    g=ap.add_mutually_exclusive_group(required=True)
    g.add_argument('--server',type=Path)
    g.add_argument('--gated',nargs=2)
    g.add_argument('--observed',nargs=2)
    g.add_argument('--output',type=Path)
    a=ap.parse_args()
    if a.server:
        controlled_server(a.server)
    elif a.observed:
        observed_worker(Path(a.observed[0]),a.observed[1])
    elif a.gated:
        gated_worker(Path(a.gated[0]),a.gated[1])
    else:
        result=[case(k) for k in ('A','B')]
        a.output.write_text(json.dumps(result,indent=2,ensure_ascii=False),encoding='utf-8')
        print('Two publication scenarios passed.')
