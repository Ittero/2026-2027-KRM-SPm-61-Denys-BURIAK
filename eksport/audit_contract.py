"""Small exhaustive domain, an independent input oracle, and five damaged CSV copies."""
from contextlib import closing
import argparse
import csv
import hashlib
import json
import sqlite3
import tempfile
from pathlib import Path
from export_core import build_source, export_file

HEADER=['record_id','station','elapsed_s','value_milli','note']
INPUT=[(1,'S1',0,0,''),(2,'S2',60,None,'два\nрядки'),
       (4,'S1',180,-7,'він сказав "так"'),(7,'S1',360,0,','),
       (11,'S2',600,81,'ї, ґ, є'),(12,'S3',660,None,''),
       (19,'S1',1080,3,' leading and trailing '),(23,'S2',1320,8,'A\r\nB')]


def check(path, lo, hi):
    expected=[r for r in INPUT if lo<=r[0]<=hi]
    with path.open(encoding='utf-8',newline='') as f:
        reader=csv.reader(f,strict=True)
        if next(reader)!=HEADER:
            raise ValueError('header')
        rows=list(reader)
    if len(rows)!=len(expected):
        raise ValueError('count')
    for idx,(actual,reference) in enumerate(zip(rows,expected),1):
        if len(actual)!=5:
            raise ValueError('width')
        typed=(int(actual[0]),actual[1],int(actual[2]),None if actual[3]=='' else int(actual[3]),actual[4])
        if typed!=reference:
            j=next(j for j in range(5) if typed[j]!=reference[j])
            raise ValueError(f'row {idx}, {HEADER[j]}')
    return len(rows)


def run():
    with tempfile.TemporaryDirectory() as temp:
        root=Path(temp); src=root/'v1.sqlite'; dst=root/'data.csv'
        build_source(src,0)
        with closing(sqlite3.connect(src)) as db, db:
            db.executemany('INSERT INTO signals VALUES (?,?,?,?,?)',INPUT)
            plan=[x[3] for x in db.execute('EXPLAIN QUERY PLAN SELECT record_id,station,elapsed_s,value_milli,note FROM signals WHERE record_id>=? AND record_id<=? ORDER BY record_id',(2,19))]
        tested=empty=0
        for lo in range(1,25):
            for hi in range(lo,25):
                ref=None
                for mode,b in [('all',1),('batch',1),('batch',3),('batch',8)]:
                    n=export_file(src,dst,lo,hi,mode,b)
                    assert check(dst,lo,hi)==n
                    sha=hashlib.sha256(dst.read_bytes()).hexdigest()
                    if ref is None:
                        ref=sha
                        empty+=int(n==0)
                    assert sha==ref
                    tested+=1
        export_file(src,dst,1,24)
        with dst.open(encoding='utf-8',newline='') as f:
            master=list(csv.reader(f))
        def missing(rows): del rows[2]
        def duplicate(rows): rows.append(rows[1])
        def swap(rows): rows[1],rows[2]=rows[2],rows[1]
        def lost_null(rows): rows[2][3]='0'
        def changed_note(rows): rows[5][4]='і, г, е'
        rejected={}
        for mutate in [missing,duplicate,swap,lost_null,changed_note]:
            rows=[r[:] for r in master]; mutate(rows)
            with dst.open('w',encoding='utf-8',newline='') as f:
                csv.writer(f,lineterminator='\r\n').writerows(rows)
            try:
                check(dst,1,24)
            except ValueError as exc:
                rejected[mutate.__name__]=str(exc)
            else:
                raise AssertionError(mutate.__name__)
        return dict(intervals=300,empty_intervals=empty,verified_files=tested,query_plan=plan,
                    rejected_changes=rejected,input=INPUT)


if __name__=='__main__':
    print(json.dumps(run(),indent=2,ensure_ascii=False))
