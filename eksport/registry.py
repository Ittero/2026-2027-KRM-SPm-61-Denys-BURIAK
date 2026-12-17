"""Persistent job queue. Only the manager opens this database."""
from contextlib import contextmanager
import sqlite3
import time
import uuid


class Problem(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


class Registry:
    def __init__(self, root, lease=15, limit=3):
        self.root = root
        self.lease = lease
        self.limit = limit
        self.path = root / 'jobs.sqlite'
        with self.transaction() as db:
            db.executescript("""
            CREATE TABLE IF NOT EXISTS jobs(
                id TEXT PRIMARY KEY, owner TEXT NOT NULL, nonce TEXT NOT NULL,
                version TEXT NOT NULL, lo INTEGER NOT NULL, hi INTEGER NOT NULL,
                state TEXT NOT NULL DEFAULT 'queued', active TEXT,
                deadline REAL, tries INTEGER NOT NULL DEFAULT 0, rows INTEGER,
                bytes INTEGER, sha TEXT, error TEXT, UNIQUE(owner,nonce));
            CREATE TABLE IF NOT EXISTS attempts(
                id TEXT PRIMARY KEY, job TEXT NOT NULL REFERENCES jobs(id),
                number INTEGER NOT NULL, started REAL NOT NULL, ended REAL,
                outcome TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS jobs_state ON jobs(state);
            """)

    @contextmanager
    def transaction(self, write=True):
        db = sqlite3.connect(self.path, timeout=8)
        db.row_factory = sqlite3.Row
        try:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    def submit(self, owner, nonce, data):
        version, lo, hi = (data.get(k) for k in ('version', 'from_id', 'to_id'))
        if (version != 'v1' or data.get('format') != 'csv' or not nonce
                or len(nonce) > 160 or type(lo) is not int or type(hi) is not int
                or not 1 <= lo <= hi < 2**63):
            raise Problem(400, 'Перевірте версію, формат, ключ повтору й межі вибірки.')
        with self.transaction() as db:
            old = db.execute('SELECT * FROM jobs WHERE owner=? AND nonce=?', (owner, nonce)).fetchone()
            if old is not None:
                if (old['version'], old['lo'], old['hi']) != (version, lo, hi):
                    raise Problem(409, 'Цей ключ повтору вже має іншу вибірку.')
                return old['id']
            if not (self.root / 'v1.sqlite').is_file():
                raise Problem(503, 'Версія джерела недоступна.')
            job = uuid.uuid4().hex
            db.execute('INSERT INTO jobs(id,owner,nonce,version,lo,hi) VALUES(?,?,?,?,?,?)',
                       (job, owner, nonce, version, lo, hi))
            return job

    def status(self, owner, job):
        with self.transaction(False) as db:
            row = db.execute('SELECT * FROM jobs WHERE id=? AND owner=?', (job, owner)).fetchone()
        if row is None:
            raise Problem(404, 'Завдання не знайдено.')
        result = dict(job_id=job, state=row['state'], attempt_number=row['tries'],
                      status_url='/exports/' + job)
        if row['state'] == 'succeeded':
            result.update(rows=row['rows'], bytes=row['bytes'], sha256=row['sha'],
                          file_url='/exports/' + job + '/file')
        if row['error']:
            result['error'] = row['error']
        return result, row

    def claim(self):
        with self.transaction() as db:
            now = time.time()
            expired = db.execute("SELECT * FROM jobs WHERE state='running' AND deadline<=?", (now,))
            for row in list(expired):
                exhausted = row['tries'] >= self.limit
                db.execute("UPDATE attempts SET outcome='expired',ended=? WHERE id=?", (now, row['active']))
                db.execute('UPDATE jobs SET state=?,active=NULL,deadline=NULL,error=? WHERE id=?',
                           ('failed' if exhausted else 'queued', 'ATTEMPTS_EXHAUSTED' if exhausted else None, row['id']))
            row = db.execute("SELECT * FROM jobs WHERE state='queued' ORDER BY rowid LIMIT 1").fetchone()
            if row is None:
                return None
            attempt = uuid.uuid4().hex
            number = row['tries'] + 1
            db.execute("UPDATE jobs SET state='running',tries=?,active=?,deadline=? WHERE id=?",
                       (number, attempt, now+self.lease, row['id']))
            db.execute("INSERT INTO attempts VALUES(?,?,?,?,NULL,'running')",
                       (attempt, row['id'], number, now))
            return dict(job_id=row['id'], attempt_id=attempt, attempt_number=number,
                        version=row['version'], from_id=row['lo'], to_id=row['hi'], lease_seconds=self.lease)

    def update(self, action, data):
        job, attempt = data.get('job_id'), data.get('attempt_id')
        if not isinstance(job,str) or not isinstance(attempt,str):
            raise Problem(400, 'Потрібні номери завдання та спроби.')
        with self.transaction() as db:
            now = time.time()
            row = db.execute('SELECT * FROM jobs WHERE id=?', (job,)).fetchone()
            if row is None or row['active'] != attempt:
                raise Problem(409, 'Застаріла спроба.')
            meta = (data.get('rows'), data.get('bytes'), data.get('sha256'))
            if action == 'complete' and row['state'] == 'succeeded':
                if meta == (row['rows'], row['bytes'], row['sha']):
                    return {'state':'succeeded'}
                raise Problem(409, 'Підтвердження суперечить збереженому результату.')
            if row['state'] != 'running' or row['deadline'] <= now:
                raise Problem(409, 'Строк виконання спроби минув.')
            if action == 'renew':
                db.execute('UPDATE jobs SET deadline=? WHERE id=?', (now+self.lease, job))
                return {'state':'running'}
            if action == 'fail':
                reason = data.get('error')
                if reason not in ('SOURCE_UNAVAILABLE','EXPORT_FAILED'):
                    raise Problem(400, 'Невідомий код помилки.')
                db.execute("UPDATE jobs SET state='failed',error=?,deadline=NULL WHERE id=?", (reason,job))
                db.execute('UPDATE attempts SET outcome=?,ended=? WHERE id=?',(reason,now,attempt))
                return {'state':'failed'}
            rows, size, sha = meta
            path = self.artifact(job, attempt)
            if (type(rows) is not int or rows < 0 or type(size) is not int or not path.is_file()
                    or path.stat().st_size != size or not isinstance(sha,str) or len(sha)!=64
                    or any(c not in '0123456789abcdef' for c in sha)):
                raise Problem(409, 'Метадані або файл спроби не узгоджені.')
            db.execute("UPDATE jobs SET state='succeeded',deadline=NULL,rows=?,bytes=?,sha=? WHERE id=?",
                       (rows,size,sha,job))
            db.execute("UPDATE attempts SET outcome='succeeded',ended=? WHERE id=?", (now,attempt))
            return {'state':'succeeded'}

    def artifact(self, job, attempt):
        return self.root / 'files' / (job + '.' + attempt + '.csv')
