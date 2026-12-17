"""Benchmark on Linux. Each measurement starts a separate Python process."""
import argparse
import csv
import json
import platform
import random
import resource
import subprocess
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from export_core import build_source, export_file, digest
from verify import verify_rows

def child(src, dst, mode, batch):
    t=time.perf_counter()
    n=export_file(src,dst,mode=mode,batch=batch)
    seconds=time.perf_counter()-t
    peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    print(json.dumps([n, seconds, peak]))

def run(output):
    if sys.platform != "linux":
        raise SystemExit("Вимірювання RSS у цьому сценарії налаштоване для Linux.")
    columns=("records","mode","batch","repeat","seconds","peak_MiB","bytes","sha256")
    rng=random.Random(2026)
    with TemporaryDirectory() as root, output.open("w",newline="") as fh:
        folder=Path(root)
        dst=folder/"result.csv"
        writer=csv.writer(fh);writer.writerow(columns)
        for size in (10000,50000,150000):
            src=folder/(str(size)+".sqlite");build_source(src,size)
            variants=[("all",0),("batch",128),("batch",1024),("batch",8192)]
            ref=None
            for repeat in range(0,6):
                order=variants.copy();rng.shuffle(order)
                for mode,batch in order:
                    cmd=[sys.executable,__file__,"--child",str(src),str(dst),mode,str(max(1,batch))]
                    n,seconds,peak=json.loads(subprocess.check_output(cmd,text=True))
                    checksum=digest(dst)
                    if ref is None:ref=checksum
                    assert n==size and checksum==ref
                    if repeat==0:assert verify_rows(src,dst,1,size)==size
                    else:writer.writerow([size,mode,batch,repeat,seconds,peak,dst.stat().st_size,checksum]);fh.flush()
    print(platform.platform(), platform.python_version(), output)
if __name__=="__main__":
    a=argparse.ArgumentParser();a.add_argument("--child",nargs=4)
    a.add_argument("--output",default="measurements.csv");args=a.parse_args()
    if args.child:
        s,d,m,b=args.child;child(Path(s),Path(d),m,int(b))
    else:run(Path(args.output))
