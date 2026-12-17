"""One selector, two states of the source. Uses an isolated temporary directory."""
import json
import subprocess
import sys
import tempfile
from pathlib import Path
from demo import HERE, settings, start_manager, stop
from export_core import build_source
from worker import request

def compare():
    params = dict(version='v1', from_id=20, to_id=22, format='csv')
    report = []
    with tempfile.TemporaryDirectory() as work:
        root = Path(work)
        src = root / 'v1.sqlite'
        build_source(src, 12)
        env, owner, _ = settings()
        server, url = start_manager(root, env, lease=8)
        try:
            for tag in ('empty', 'missing'):
                status, job = request(url+'/exports', owner, params, 'source-'+tag)
                assert status == 202
                if tag == 'missing':
                    src.rename(root/'offline.sqlite')
                subprocess.run([sys.executable, '-c',
                    'import sys;from pathlib import Path;from worker import run;'
                    'run(sys.argv[1],Path(sys.argv[2]),once=True)', url, work],
                    env=env, cwd=HERE, check=True, timeout=15)
                endpoint = url+job['status_url']
                st, info = request(endpoint, owner)
                code, body = request(endpoint+'/file', owner)
                assert st == 200 and info['attempt_number'] == 1
                if tag == 'empty':
                    assert code == 200 and info['state'] == 'succeeded'
                    assert info['rows'] == 0
                    assert body == b'record_id,station,elapsed_s,value_milli,note\r\n'
                else:
                    assert code == 409 and info['state'] == 'failed'
                    assert info['error'] == 'SOURCE_UNAVAILABLE'
                    assert 'file_url' not in info and 'rows' not in info
                report.append(dict(test=tag, job=info, download_response=code))
        finally:
            stop(server)
    return dict(selector=params, initial_size=12, tests=report)

if __name__ == '__main__':
    print(json.dumps(compare(), indent=2))

