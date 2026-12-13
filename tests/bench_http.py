"""Warm HTTP benchmark. All page titles, bodies, search text and bearer values stay on the host."""
from __future__ import annotations

import asyncio
import hashlib
import json
import math
import random
import secrets
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from collections import Counter, defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx2
import psycopg

from brainlite.bench import clean_abandoned_grants
from brainlite.config import load_config
from brainlite.markdown import chunk_page
from brainlite.search import FALLBACK_NOTE
from brainlite.reports import write_report
from brainlite.tools import wire_json
from stage1_perf import select_queries

REPORTS = Path("/srv/brainlite/reports")
HERE = Path(__file__).parent
WARM = 50
COUNT = 500
Row = dict[str, Any]


def summary(values: list[float], target: int) -> Row:
    ordered = sorted(values)
    p95 = ordered[math.ceil(len(values)*0.95)-1]
    return dict(n=len(values), p50_ms=round(statistics.median(values), 2), p95_ms=round(p95, 2),
                max_ms=round(ordered[-1], 2), target_ms=target, passed=p95 < target)


@contextmanager
def bearers(db: psycopg.Connection[Any], groups: dict[str,list[str]]) -> Iterator[dict[str,str]]:
    clean_abandoned_grants(db)
    grants = {label:"bl_"+secrets.token_urlsafe(32) for label in groups}
    marker: dict[str,str] = {}
    with db.transaction():
        for label, raw in grants.items():
            digest = hashlib.sha256(raw.encode()).hexdigest()
            name = "__brainlite_http_bench_" + secrets.token_hex(16)
            marker[name] = digest
            db.execute("""INSERT INTO api_tokens(token_hash,name,scopes,write_source,read_sources)
                VALUES (%s,%s,ARRAY['read'],%s,%s)""", (digest,name,groups[label][0],groups[label]))
        db.execute("INSERT INTO meta(key,value) VALUES ('bench_read_grants',%s::jsonb)", (json.dumps(marker),))
    try:
        yield grants
    finally:
        clean_abandoned_grants(db)


@contextmanager
def companion(mode: str, folder: Path) -> Iterator[tuple[int, Path]]:
    with socket.socket() as listen:
        listen.bind(("127.0.0.1", 0))
        listen.listen()
        port = listen.getsockname()[1]
        stats = folder / f"embedding-{port}.json"
        proc = subprocess.Popen(
            [sys.executable, str(HERE/"bench_server.py"), str(listen.fileno()), mode, str(stats)],
            pass_fds=(listen.fileno(),), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            with httpx2.Client(trust_env=False, follow_redirects=False, timeout=.3) as probe:
                end = time.monotonic()+30
                while time.monotonic() < end:
                    if proc.poll() is not None:
                        raise RuntimeError("Private benchmark API exited during startup")
                    try:
                        if probe.get(f"http://127.0.0.1:{port}/health").json().get("mode") == "mirror":
                            break
                    except (ValueError, httpx2.HTTPError):
                        pass
                    time.sleep(.08)
                else:
                    raise RuntimeError("Private benchmark API did not start")
            yield port, stats
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


@contextmanager
def client(port: int, raw: str) -> Iterator[httpx2.Client]:
    with httpx2.Client(base_url=f"http://127.0.0.1:{port}/", timeout=30,
                       trust_env=False, follow_redirects=False,
                       headers={"Authorization":"Bearer "+raw, "Accept":"application/json, text/event-stream",
                                "MCP-Protocol-Version":"2025-06-18"}) as http:
        yield http


def request(http: httpx2.Client, tool: str, args: Row) -> tuple[float, float, Any, list[str], int]:
    start = time.perf_counter()
    result = http.post("mcp", json={"jsonrpc":"2.0","id":1,"method":"tools/call",
                       "params":{"name":tool,"arguments":args}})
    wire_ms = 1000*(time.perf_counter()-start)
    if result.status_code != 200:
        raise RuntimeError(f"{tool} HTTP {result.status_code}")
    body = wire_json(result)["result"]
    if body.get("isError"):
        raise RuntimeError(f"{tool} returned an MCP error")
    contents = body["content"]
    value = json.loads(contents[0]["text"])
    notes = [part["text"] for part in contents[1:]]
    return 1000*(time.perf_counter()-start), wire_ms, value, notes, len(result.content)


def run_tool(report: Row, http: httpx2.Client, tool: str, name: str, args: list[Row], target: int,
             wanted_mode: str | None = None) -> None:
    samples: list[float] = []
    shapes: dict[str,list[float]] = defaultdict(list)
    modes: Counter[str] = Counter()
    slow: list[tuple[Row,Row]] = []
    valid = True
    for i, params in enumerate(args):
        elapsed, wire, value, notes, size = request(http,tool,params)
        if wanted_mode:
            is_fallback = FALLBACK_NOTE in notes
            found_modes = {v.get("mode") for v in value}
            actual = "keyword-only" if is_fallback else "hybrid"
            if (found_modes and found_modes != {actual}) or wanted_mode != actual:
                valid = False
            if i >= WARM:
                modes[actual] += 1
        if tool == "get_page":
            valid &= isinstance(value.get("content"),str) and value.get("slug") == params["slug"]
        elif tool == "get_backlinks":
            valid &= isinstance(value,list)
        elif tool == "get_health":
            valid &= "page_count" in value
        if tool == "list_pages":
            valid &= isinstance(value,list) and len(value) <= 100
            if i >= WARM:
                shapes[json.dumps(params,sort_keys=True)].append(elapsed)
        if i >= WARM:
            samples.append(elapsed)
        if elapsed > 1000:
            details: Row = {"metric":name,"phase":"warmup" if i<WARM else "timed","ordinal":i,
                            "ms":round(elapsed,2),"wire_ms":round(wire,2),"bytes":size,
                            "utc":datetime.now(timezone.utc).isoformat(timespec="milliseconds")}
            if tool == "list_pages":
                details["args"] = params
            else:
                details["input_sha256"] = hashlib.sha256(json.dumps(params,sort_keys=True).encode()).hexdigest()
            slow.append((details,params))
    row = summary(samples,target)
    row["passed"] &= valid
    if modes:
        row["modes"] = dict(modes)
    report["measurements"][name] = row
    if shapes:
        report["list_cases"] = [{"args":json.loads(key), **summary(v,target)} for key,v in shapes.items()]
    for details, params in slow:
        # Read-only replays run after the measured workload and cannot contaminate its cold cache.
        details["replay_ms"] = [round(request(http,tool,params)[0],2) for _ in range(3)]
        report["outliers"].append(details)
    print(f"{name:32} {len(samples):4}  {row['p50_ms']:8.2f}  {row['p95_ms']:8.2f}  "
          f"{row['max_ms']:8.2f}  p95<{target:<4}  {'PASS' if row['passed'] else 'FAIL'}", flush=True)


def read_matrix(db: psycopg.Connection[Any], http: httpx2.Client, report: Row) -> None:
    slugs = db.execute("""SELECT source_id,slug FROM pages WHERE deleted_at IS NULL AND content_bytes<=262144
        ORDER BY md5(source_id || '/' || slug || '/bench-pages'),id LIMIT 550""").fetchall()
    if len(slugs) != WARM+COUNT:
        raise ValueError("Insufficient imported pages")
    run_tool(report,http,"get_page","get_page",
             [dict(source_id=s,slug=k,include_content=True) for s,k in slugs],50)
    random_slugs = db.execute("""SELECT source_id,slug FROM pages WHERE deleted_at IS NULL
        ORDER BY md5(source_id || '/' || slug || '/bench-links'),id LIMIT 500""").fetchall()
    high = db.execute("""SELECT p.source_id,p.slug FROM links l JOIN pages p ON p.id=l.to_page_id
        WHERE p.deleted_at IS NULL GROUP BY p.id ORDER BY count(*) DESC,p.id LIMIT 50""").fetchall()
    run_tool(report,http,"get_backlinks","get_backlinks",[dict(source_id=s,slug=k) for s,k in random_slugs+high],50)
    run_tool(report,http,"get_health","get_health",[{}]*(WARM+COUNT),50)
    counts = db.execute("""SELECT source_id,count(*) FROM pages WHERE deleted_at IS NULL
        GROUP BY source_id ORDER BY source_id""").fetchall()
    cases: list[Row] = []
    for sort in ("updated_desc","updated_asc","created_desc","slug"):
        for scope, total in counts:
            for offset in (0,total//2,100*((total-1)//100)):
                cases.append(dict(source_id=scope,offset=offset,limit=100,sort=sort))
        cases.append(dict(source_id="__all__",offset=40000,limit=100,sort=sort))
        for prefix in ("alerts/","atoms/"):
            cases.append(dict(source_id="__all__",slug_prefix=prefix,limit=100,sort=sort))
    # Same arguments as the four previously slow requests reconstructed from the architect's run.
    for offset in (2442,2701,3811,3848):
        cases.append(dict(source_id="default",limit=100,sort="updated_desc",offset=offset))
    random.Random(54871).shuffle(cases)
    run_tool(report,http,"list_pages","list_pages",[cases[i%len(cases)] for i in range(WARM+COUNT)],150)


async def queries(dsn: str) -> list[Row]:
    async with await psycopg.AsyncConnection.connect(dsn,autocommit=True) as db:
        warm, measured = await select_queries(db)
    return [{"query":q} for q in warm+measured]


def chunk_bench(db: psycopg.Connection[Any], report: Row) -> None:
    row = db.execute("""SELECT content FROM pages WHERE deleted_at IS NULL
        ORDER BY content_bytes DESC LIMIT 1""").fetchone()
    if row is None or not 5_000_000 <= len(row[0].encode()) <= 8*1024*1024:
        raise ValueError("5 MB chunking benchmark page missing")
    samples = []
    chunks = 0
    for i in range(WARM+COUNT):
        start = time.perf_counter()
        result = chunk_page(row[0])
        ms = 1000*(time.perf_counter()-start)
        chunks = len(result)
        if i >= WARM:
            samples.append(ms)
        if ms>1000:
            report["outliers"].append(dict(metric="chunk_5mb",ordinal=i,ms=round(ms,2)))
    metric = summary(samples,150)
    metric.update(passed=max(samples)<150, criterion="max")
    metric["bytes"] = len(row[0].encode())
    metric["chunks"] = chunks
    report["measurements"]["chunk_5mb"] = metric
    print(f"chunk_5mb                        {COUNT:4}  {metric['p50_ms']:8.2f}  "
          f"{metric['p95_ms']:8.2f}  {metric['max_ms']:8.2f}  max<150   {'PASS' if metric['passed'] else 'FAIL'}", flush=True)


def main() -> int:
    config = load_config(Path("/etc/brainlite.toml"))
    dsn = config["db"]["dsn"]
    report: Row = dict(started_at=datetime.now(timezone.utc).isoformat(),warmups=WARM,measurements={},
                       method="HTTP MCP and JSON decode, static bearer, main 127.0.0.1:3005",
                       search_queries={"random_page_titles":200,"fixed":20}, cold_embedding_checks={},outliers=[])
    query_args = asyncio.run(queries(dsn))
    print("Operation                          n    p50 ms    p95 ms    max ms   target",flush=True)
    with psycopg.connect(dsn,autocommit=True) as db, tempfile.TemporaryDirectory(dir=REPORTS) as tmp:
        if db.execute("SELECT current_database(),current_user,system_user").fetchone() != (
                "brainlite","brainlite","peer:brainlite"):
            raise RuntimeError("Benchmark requires the local mirror owner")
        if db.execute("SELECT pg_try_advisory_lock(124586405,1)").fetchone() != (True,):
            raise RuntimeError("An import or another benchmark is running")
        groups = {"two":config["sources"]["default_read"],"four":config["sources"]["ids"]}
        if tuple(map(len,groups.values())) != (2,4):
            raise ValueError("Expected two default and four configured read sources")
        with bearers(db,groups) as grants:
            with client(3005,grants["four"]) as http:
                health = http.get("health").json()
                if health.get("status") != "ok":
                    raise RuntimeError("Main /health is not ready")
                report["main_mode"] = health["mode"]
                read_matrix(db,http,report)
            for label, token in grants.items():
                with client(3005,token) as http:
                    run_tool(report,http,"search",f"hybrid_{label}_live",query_args,400,"hybrid")
                for mode,expected,target in (("up","hybrid",400),("down","keyword-only",150)):
                    metric = f"{'hybrid_cold' if mode=='up' else 'fallback'}_{label}"
                    with companion(mode,Path(tmp)) as (port, stats), client(port,token) as http:
                        run_tool(report,http,"search",metric,query_args,target,expected)
                    counters = json.loads(stats.read_text())
                    headers = counters["headers_ms"]
                    failures = counters["failures"]
                    # Outlier replays in the hybrid profile hit the warmed embedding cache.
                    proof = {"loopback_port":port,"total_attempts":len(headers),"failures":failures}
                    if mode=="up":
                        timed = headers[WARM:len(query_args)]
                        proof.update(timed_calls=len(timed),
                                     embedding_ms=summary(timed,1500) if timed else None)
                        for outlier in report["outliers"]:
                            if outlier["metric"] == metric and outlier["ordinal"] < len(headers):
                                outlier["embedding_headers_ms"] = round(headers[outlier["ordinal"]],2)
                        valid = len(headers)==len(query_args) and failures==0
                    else:
                        valid = len(headers)>0 and len(headers)==failures
                    proof["passed"] = valid
                    if not valid:
                        print(f"{metric} embedding transport check FAIL ({len(headers)} attempts, {failures} failures)",
                              flush=True)
                    report["cold_embedding_checks"][metric] = proof
                    report["measurements"][metric]["passed"] &= valid
        chunk_bench(db,report)
    report["finished_at"] = datetime.now(timezone.utc).isoformat()
    report["passed"] = all(row["passed"] for row in report["measurements"].values())
    write_report(REPORTS/"stage4-bench-reads.json",report)
    return 0 if report["passed"] else 1


def terminate(signum: int, frame: Any) -> None:
    raise SystemExit(128+signum)


if __name__ == "__main__":
    for sig in (signal.SIGTERM,signal.SIGHUP):
        signal.signal(sig,terminate)
    try:
        raise SystemExit(main())
    except Exception as error:
        print(f"Benchmark aborted ({type(error).__name__}), no complete result.",file=sys.stderr)
        raise SystemExit(2)
