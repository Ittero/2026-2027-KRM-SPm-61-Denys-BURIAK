"""Run local acceptance checks from any working directory. Requires Python 3.10+."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

APP = Path(__file__).resolve().parent / "eksport"
DIGEST = "0d39cd45c557b89b014fb73575a50b6073f1a7f029241a7e9401cbf8b193fb4a"


def run(script, *args):
    """Keep the demonstrator's temporary files outside the repository."""
    env = os.environ.copy()
    env.update(PYTHONDONTWRITEBYTECODE="1", PYTHONUTF8="1", PYTHONIOENCODING="utf-8")
    env.pop("PYTHONOPTIMIZE", None)
    cmd = [sys.executable, "-B", "-X", "utf8", script, *map(str, args)]
    print("  ", script, flush=True)
    result = subprocess.run(cmd, env=env, cwd=APP, stdout=subprocess.PIPE,
                            encoding="utf-8", errors="replace", timeout=240)
    if result.returncode:
        print(result.stdout, file=sys.stderr)
        raise RuntimeError(f"{script} exited with status {result.returncode}")
    return result.stdout


def check_csv(path):
    data = path.read_bytes()
    if len(data) != 244 or hashlib.sha256(data).hexdigest() != DIGEST:
        raise ValueError(f"CSV differs from the 244-byte reference: {path.name}")
    with path.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    if [int(r["record_id"]) for r in rows] != list(range(2, 8)) or rows[-1]["value_milli"]:
        raise ValueError("Expected record IDs 2 to 7 and a missing last reading")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--full", action="store_true",
                        help="Run integration and retry tests as well (requires Node.js)")
    args = parser.parse_args()
    if sys.version_info < (3, 10):
        parser.error("Use Python 3.10 or later")
    if args.full and not shutil.which("node"):
        parser.error("Install Node.js for --full, or run the basic check without --full")
    check_csv(APP / "example_2_7.csv")
    with TemporaryDirectory(prefix="krm-check-") as temp:
        temp = Path(temp)
        run("verify.py")
        run("check_failure.py")
        run("capture_example.py", "--output", temp / "http")
        check_csv(temp / "http" / "result.csv")
        print("OK  HTTP export for records 2 to 7: 6 records, 244 bytes, SHA-256 verified.")
        run("check_results.py")
        run("verify_replica_evidence.py", "evidence")
        summary = run("compare_wait.py").splitlines()[-1]
        if summary.split() != ["MAE", "1.223", "0.217", "0.226"]:
            raise ValueError(f"Unexpected Table 3.13 result: {summary}")
        print("OK  Saved evidence: 144 jobs, 18 series. Table 3.13:", summary, "ms")
        if args.full:
            audit = json.loads(run("audit_contract.py"))
            if audit["verified_files"] != 1200 or len(audit["rejected_changes"]) != 5:
                raise ValueError("Unexpected interval or mutation result")
            source = json.loads(run("test_source.py"))
            if [r["download_response"] for r in source["tests"]] != [200, 409]:
                raise ValueError("Empty selection and missing source must differ")
            services = json.loads(run("test_services.py"))
            dispatch = json.loads(run("test_dispatch.py"))
            if len(services["scenarios"]) != 10 or len(dispatch) != 7:
                raise ValueError("Unexpected number of integration scenarios")
            run("test_publication.py", "--output", temp / "publication.json")
            run("test_retry.py", "--out", temp / "browser")
            def trials(folder):
                return json.loads((folder / "retry.json").read_text(encoding="utf-8"))["runs"]
            current = trials(temp / "browser")
            stored = trials(APP / "evidence" / "retry")
            if len(current) != 18 or current != stored:
                raise ValueError("Retry scenarios differ from the reference")
            print("OK  1200 files, 5 mutations, source, services, dispatch, publication, 18 retries.")
    print("PASS  " + ("Full checks" if args.full else "Basic checks"))


if __name__ == "__main__":
    main()

