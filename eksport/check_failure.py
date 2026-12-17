"""Контроль винятку після запису першої порції; без мережевих сервісів."""
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import csv
from export_core import build_source, export_file, digest

def main():
    make_writer = csv.writer
    class FailingWriter:
        def __init__(self, *args, **kwargs):
            self.writer = make_writer(*args, **kwargs)
        def writerow(self, row):
            return self.writer.writerow(row)
        def writerows(self, rows):
            self.writer.writerows(rows)
            raise OSError("Контрольна відмова запису")
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        src, dest = root/"source.sqlite", root/"old.csv"
        build_source(src,12)
        export_file(src,dest,1,4)
        prior = digest(dest)
        for existing in (True,False):
            target = dest if existing else root/"new.csv"
            before = set(root.iterdir())
            with patch("export_core.csv.writer", FailingWriter):
                try:
                    export_file(src,target,1,12,batch=2)
                except OSError as exc:
                    assert str(exc)=="Контрольна відмова запису"
                else:
                    raise AssertionError("Очікувався виняток")
            assert set(root.iterdir()) == before
            assert digest(dest)==prior
            print("PASS", "existing" if existing else "new", "after first batch")
if __name__=="__main__":
    main()
