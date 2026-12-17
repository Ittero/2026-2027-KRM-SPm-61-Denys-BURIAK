"""Незалежна перевірка еталонних записів і двох алгоритмів."""
import csv
from pathlib import Path
from tempfile import TemporaryDirectory
from itertools import zip_longest
from export_core import build_source, export_file, digest, open_source

def verify_rows(src, dest, lo, hi):
    db = open_source(src)
    try:
        expected = db.execute("SELECT * FROM signals WHERE record_id BETWEEN ? AND ? ORDER BY record_id", (lo,hi))
        with dest.open(encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            assert reader.fieldnames == ["record_id","station","elapsed_s","value_milli","note"]
            total = 0
            for item, row in zip_longest(reader, expected):
                assert item is not None and row is not None, "Помилка кількості записів"
                actual = (int(item["record_id"]),item["station"],int(item["elapsed_s"]),
                          None if item["value_milli"] == "" else int(item["value_milli"]),item["note"])
                assert actual == row, "Помилка значення або порядку"
                total += 1
            return total
    finally:
        db.close()

def main():
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        source = root/"source.sqlite"
        build_source(source,12)
        for lo,hi,batch,expected in ((1,12,5,12),(2,7,2,6),(7,7,1,1),(20,22,3,0)):
            files=[]
            for mode in ("all","batch"):
                dest=root/(mode+".csv")
                assert export_file(source,dest,lo,hi,mode,batch)==expected
                assert verify_rows(source,dest,lo,hi)==expected
                files.append(digest(dest))
            assert files[0]==files[1]
            print(lo,hi,batch,expected,files[0])
if __name__=="__main__":
    main()
