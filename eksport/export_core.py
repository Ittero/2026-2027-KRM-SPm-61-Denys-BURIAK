"""Контрольний модуль табличного експорту. Потрібна лише стандартна бібліотека."""
from contextlib import closing
import csv
import hashlib
import os
import sqlite3
import tempfile
from pathlib import Path

COLUMNS = ("record_id", "station", "elapsed_s", "value_milli", "note")


def build_source(path, count):
    """Створити нове джерело. Готовий файл можна відкривати лише для читання."""
    if path.exists():
        raise FileExistsError(path)
    notes = ("норма", 'перевірка, "A"', "два\nрядки", "")
    rows = ((n, "S" + str(1 + (n - 1) % 3), 60 * (n - 1),
             None if n % 7 == 0 else 20000 + n % 1000, notes[(n - 1) % 4])
            for n in range(1, count + 1))
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE signals (record_id INTEGER PRIMARY KEY, station TEXT NOT NULL, "
                   "elapsed_s INTEGER NOT NULL, value_milli INTEGER, note TEXT NOT NULL)")
        db.executemany("INSERT INTO signals VALUES (?, ?, ?, ?, ?)", rows)


def open_source(path):
    return sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)


def export_file(source, dest, lower=1, upper=2**62, mode="batch", batch=512, after_batch=None):
    if mode not in {"batch", "all"} or batch < 1 or lower > upper:
        raise ValueError("Неприпустимі параметри експорту")
    count = 0
    sql = ("SELECT record_id, station, elapsed_s, value_milli, note FROM signals "
           "WHERE record_id >= ? AND record_id <= ? ORDER BY record_id")
    temp = tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", newline="",
                                       dir=dest.parent, prefix=dest.name + ".", suffix=".part", delete=False)
    try:
        db = open_source(source)
        try:
            with temp:
                writer = csv.writer(temp, lineterminator="\r\n")
                writer.writerow(COLUMNS)
                cur = db.execute(sql, (lower, upper))
                if mode == "all":
                    rows = cur.fetchall()
                    writer.writerows(rows)
                    count = len(rows)
                else:
                    while True:
                        rows = cur.fetchmany(batch)
                        if not rows:
                            break
                        writer.writerows(rows)
                        count += len(rows)
                        if after_batch is not None:
                            temp.flush()
                            after_batch(count)
        finally:
            db.close()
        os.replace(temp.name, dest)
    finally:
        # Close the handle even if opening the source failed before 'with temp'.
        temp.close()
        Path(temp.name).unlink(missing_ok=True)
    return count


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(65536), b""):
            h.update(block)
    return h.hexdigest()
