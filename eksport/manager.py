"""Loopback HTTP API for the demonstration stand."""
import argparse
import json
import os
import shutil
import threading
import time
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit
from registry import Registry, Problem


class DispatchSignal:
    """Wake long-poll handlers after a committed submission; SQLite owns the queue."""
    def __init__(self):
        self.changed = threading.Condition()
        self.generation = 0

    def publish(self):
        with self.changed:
            self.generation += 1
            self.changed.notify_all()

    def claim(self, registry, wait_ms):
        until = time.monotonic() + wait_ms / 1000
        while True:
            with self.changed:
                observed = self.generation
            grant = registry.claim()
            if grant or wait_ms == 0:
                return grant
            remaining = until - time.monotonic()
            if remaining <= 0:
                return None
            with self.changed:
                self.changed.wait_for(lambda: self.generation != observed, remaining)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, code, data, mime='application/json; charset=utf-8', cookie=None):
        body = json.dumps(data,ensure_ascii=False).encode() if isinstance(data,dict) else data
        self.send_response(code)
        self.send_header('Content-Type', mime)
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Content-Length', str(len(body)))
        if cookie:
            self.send_header('Set-Cookie', cookie)
        self.end_headers()
        self.wfile.write(body)

    def dispatch(self):
        api = self.server.registry
        parts = urlsplit(self.path).path.strip('/').split('/')
        method = self.command
        if method == 'GET' and parts == ['']:
            return self.reply(200, Path(__file__).with_name('index.html').read_bytes(),'text/html; charset=utf-8')
        data = {}
        if method == 'POST':
            if self.headers.get_content_type() != 'application/json':
                raise Problem(415,'Потрібен JSON.')
            n = int(self.headers.get('Content-Length','0'))
            if not 0 < n <= 8192:
                raise Problem(400,'Некоректна довжина запиту.')
            data = json.loads(self.rfile.read(n))
            if not isinstance(data,dict):
                raise Problem(400,'Очікується об’єкт JSON.')
        token = self.headers.get('Authorization','').removeprefix('Bearer ')
        if parts[0] == 'internal':
            if token != self.server.worker_key:
                raise Problem(403,'Потрібні службові облікові дані.')
            if method == 'POST' and parts == ['internal','claim']:
                wait_ms = data.get('wait_ms', 0)
                if type(wait_ms) is not int or not 0 <= wait_ms <= 1000:
                    raise Problem(400,'Час очікування має бути від 0 до 1000 мс.')
                grant = self.server.dispatch_signal.claim(api, wait_ms)
                return self.reply(200,grant) if grant else self.reply(204,b'')
            if method == 'POST' and len(parts)==2 and parts[1] in ('complete','renew','fail'):
                return self.reply(200,api.update(parts[1],data))
            raise Problem(404,'Невідома операція.')
        if not token:
            cookies = SimpleCookie(self.headers.get('Cookie',''))
            token = cookies['demo'].value if 'demo' in cookies else ''
        owner = self.server.clients.get(token)
        if not owner:
            raise Problem(401,'Відкрийте адресу, яку надруковано під час запуску.')
        if method=='POST' and parts==['session']:
            return self.reply(200,{'ok':True},cookie='demo='+token+'; HttpOnly; SameSite=Strict; Path=/')
        if method=='POST' and parts==['exports']:
            job=api.submit(owner,self.headers.get('Idempotency-Key',''),data)
            self.server.dispatch_signal.publish()
            return self.reply(202,api.status(owner,job)[0])
        if method=='GET' and parts[0]=='exports' and len(parts) in (2,3):
            status,row=api.status(owner,parts[1])
            if len(parts)==2:
                return self.reply(200,status)
            if parts[2]=='file':
                if row['state']!='succeeded':
                    raise Problem(409,'Файл ще недоступний.')
                try:
                    file=api.artifact(row['id'],row['active']).open('rb')
                except FileNotFoundError:
                    raise Problem(503,'Файл у сховищі недоступний.')
                with file:
                    self.send_response(200)
                    self.send_header('Content-Type','text/csv; charset=utf-8')
                    self.send_header('Content-Length',str(row['bytes']))
                    self.send_header('Content-Disposition','attachment; filename="measurements.csv"')
                    self.send_header('Cache-Control','no-store')
                    self.end_headers()
                    shutil.copyfileobj(file,self.wfile)
                return
        raise Problem(404,'Невідома адреса.')

    def handle_api(self):
        try:
            self.dispatch()
        except Problem as exc:
            self.reply(exc.status, {'error':str(exc)})
        except (ValueError, UnicodeError):
            self.reply(400,{'error':'Некоректний формат запиту.'})
        except (BrokenPipeError, ConnectionResetError):
            pass

    do_GET = handle_api
    do_POST = handle_api


if __name__ == '__main__':
    p=argparse.ArgumentParser()
    p.add_argument('root',type=Path)
    p.add_argument('--port',type=int,default=0)
    p.add_argument('--lease',type=float,default=15)
    p.add_argument('--limit',type=int,default=3)
    a=p.parse_args()
    if a.lease <= 0 or a.limit < 1:
        p.error('Потрібні додатні параметри.')
    (a.root/'files').mkdir(parents=True,exist_ok=True)
    with ThreadingHTTPServer(('127.0.0.1',a.port),Handler) as server:
        server.dispatch_signal=DispatchSignal()
        server.registry=Registry(a.root,a.lease,a.limit)
        server.clients=json.loads(os.environ['EXPORT_CLIENTS'])
        server.worker_key=os.environ['EXPORT_WORKER_KEY']
        print(server.server_address[1],flush=True)
        server.serve_forever()
