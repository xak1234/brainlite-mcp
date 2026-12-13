"""Run the operator's HTTP benchmark (tests/bench_http.py in the checkout) and publish its measurements.

The benchmark needs root, the API on its default loopback port 3005 and private query fixtures.
"""
from __future__ import annotations

import fcntl
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import psycopg




def clean_abandoned_grants(db: psycopg.Connection[Any]) -> None:
    """Remove only the exact ephemeral grants recorded under the benchmark lock."""
    with db.transaction():
        db.execute("""DELETE FROM api_tokens t USING meta m WHERE m.key='bench_read_grants'
            AND m.value->>t.name=t.token_hash AND starts_with(t.name,'__brainlite_http_bench_')""")
        db.execute("DELETE FROM meta WHERE key='bench_read_grants'")


def run_bench(config: dict[str, Any]) -> int:
    """Only the clone lifecycle needs root. HTTP and database reads run as brainlite."""
    if os.geteuid() != 0:
        print("Run brainlite bench as root to create and remove the private write-test database.", file=sys.stderr)
        return 2
    if config["server"]["host"] != "127.0.0.1" or config["server"]["port"] != 3005:
        raise ValueError("The benchmark requires the configured loopback service on port 3005")
    root = Path(config["storage"]["root"])
    with (root / ".bench-run.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("Another benchmark is running.", file=sys.stderr)
            return 2
        return _run(root)


def _run(root: Path) -> int:
    from .reports import write_report

    app = root / "app"
    reports = root / "reports"
    read_file = reports / "stage4-bench-reads.json"
    prior_reads = read_file.stat().st_mtime_ns if read_file.exists() else None
    reads = subprocess.run(["runuser", "-u", "brainlite", "--", sys.executable, str(app/"tests/bench_http.py")],
                           cwd=app, check=False)
    if (reads.returncode not in (0, 1) or not read_file.is_file()
            or read_file.stat().st_mtime_ns == prior_reads):
        return 2
    write_file = reports / "stage2-write-latency.json"
    before = write_file.stat().st_mtime_ns if write_file.exists() else None
    writes = subprocess.run([str(app/"tests/full-suite"), "--bench-writes"], cwd=app, check=False)
    if not write_file.exists() or write_file.stat().st_mtime_ns == before:
        raise RuntimeError("Write benchmark did not produce fresh measurements")
    measured = json.loads(read_file.read_text())
    write_data = json.loads(write_file.read_text())
    for name, row in write_data["measurements"].items():
        criterion = "max" if name == "append_5mb" else "p95"
        measured["measurements"][name] = {**row, "criterion":criterion}
        print(f"{name:32} {row['n']:4}  {row['p50_ms']:8.2f}  {row['p95_ms']:8.2f}  "
              f"{row['max_ms']:8.2f}  {criterion}<{row['target_ms']:<4}  {'PASS' if row['passed'] else 'FAIL'}")
    measured["write_method"] = write_data["method"]
    measured["write_large_bytes"] = write_data["large_page_bytes"]
    measured["write_setup_ms"] = write_data["setup_ms"]
    measured["outliers"].extend(write_data.get("outliers", []))
    measured["passed"] = reads.returncode == writes.returncode == 0
    output = reports / "stage4-bench.json"
    write_report(output, measured)
    uid = reports.stat().st_uid
    os.chown(output, uid, reports.stat().st_gid)
    print("Benchmark", "PASS" if measured["passed"] else "FAIL", "-", output)
    return 0 if measured["passed"] else 1
