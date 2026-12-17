"""Linux experiment on up to one million records, each observation in a fresh process."""
import csv
import json
import random
import subprocess
import sys
import tempfile
from pathlib import Path
from benchmark import child
from export_core import build_source, digest
from verify import verify_rows


def run(target):
    rng=random.Random(93017)
    with tempfile.TemporaryDirectory() as temp, target.open('w', newline='') as stream:
        root=Path(temp)
        writer=csv.writer(stream)
        writer.writerow(('records','mode','batch','repeat','seconds','peak_MiB','bytes','sha256'))
        for n in (250000,500000,1000000):
            src=root/f'v{n}.sqlite'
            dst=root/'result.csv'
            build_source(src,n)
            expected=None
            for rep in range(6):
                modes=['all','batch']
                rng.shuffle(modes)
                for mode in modes:
                    cmd=[sys.executable,str(Path(__file__).resolve()),'child',str(src),str(dst),mode]
                    count,secs,rss=json.loads(subprocess.check_output(cmd,text=True))
                    checksum=digest(dst)
                    if expected is None:
                        expected=checksum
                    assert checksum==expected and count==n
                    if rep==0:
                        assert verify_rows(src,dst,1,n)==n
                    else:
                        writer.writerow((n,mode,1024 if mode=='batch' else 0,rep,secs,rss,dst.stat().st_size,checksum))
                        stream.flush()


if __name__=='__main__':
    if sys.platform!='linux':
        raise SystemExit('Показник RSS у цьому досліді визначено для Linux.')
    if len(sys.argv)==5 and sys.argv[1]=='child':
        child(Path(sys.argv[2]),Path(sys.argv[3]),sys.argv[4],1024)
    else:
        from argparse import ArgumentParser
        p=ArgumentParser()
        p.add_argument('--output',required=True,type=Path)
        run(p.parse_args().output)
