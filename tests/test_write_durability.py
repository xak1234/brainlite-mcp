"""Stage 2 acceptance on a dedicated live-mode clone over real HTTP MCP."""

from __future__ import annotations

import json
import math
import os
import random
import statistics
import time
from collections import Counter
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from typing import Any
from uuid import uuid4

import httpx2
import pytest

from stage2_write_harness import CONFIG, REPOS, SOURCE, TESTS, Harness, atomic_json, digest

REPORTS = Path("/srv/brainlite/reports")
CORPUS = TESTS / "corpus"


@pytest.fixture(scope="module")
def h() -> Iterator[Harness]:
    if not CONFIG.exists():
        pytest.skip("Requires the configured stage 2 private live database and repository clone")
    harness = Harness()
    try:
        harness.start()
        yield harness
    finally:
        harness.close()


def paragraph_page(size: int, seed: int) -> str:
    """Generate reproducible ASCII paragraphs with distinct headings and text blocks."""
    unit = " Local storage retains the original bytes of this markdown record."
    parts = []
    total = 0
    i = 0
    while total < size:
        s = f"## Entry {seed:08x}-{i:06x}\n\nRecord {i}." + unit * 16 + "\n\n"
        parts.append(s)
        total += len(s)
        i += 1
    return "".join(parts)[:size]


def test_byte_exact_corpus(h: Harness) -> None:
    cases = {p.stem: p.read_bytes() for p in CORPUS.glob("*.md")}
    assert set(cases) >= {
        "crlf",
        "no-final-newline",
        "bom",
        "non-ascii",
        "separator",
        "yaml-date",
        "invalid-yaml",
        "empty-frontmatter",
        "untrusted",
    }
    cases["large"] = paragraph_page(5 * 1024 * 1024, 1).encode()
    for name, raw in cases.items():
        slug = h.prefix + "/corpus/" + ("café-東京" if name == "non-ascii" else name)
        receipt = h.put(slug, raw.decode("utf-8"))
        assert receipt["persistence"]["file_written"] is True
        h.assert_bytes(slug, raw, receipt["revision"])
        page = h.call("get_page", slug=slug, include_content=True, body="full", max_bytes=8388608)
        assert digest(page["content"].encode("utf-8")) == digest(raw)
        assert page["content_hash"] == digest(raw)
        if name == "invalid-yaml":
            assert "frontmatter_unparseable" in receipt["warnings"]
        if name == "yaml-date":
            assert page["frontmatter"]["date"] == "2026-11-23"
        if name == "separator":
            assert page["compiled_truth"] == raw.decode().rstrip()


def test_alert_relay(h: Harness) -> None:
    doc = json.loads(Path("/srv/brainlite/docs/fixtures/get_page_alert.json").read_bytes())
    quoted = doc["decoded"][0]["compiled_truth"]
    start, title, payload = quoted.split("```text\n", 1)[1].partition("# AMNOTIFY\n\n")
    assert not start and title and payload.endswith("\n```")
    text = payload.removesuffix("\n```").rstrip()
    slug = "alerts/relay/test"
    first = h.call("capture", slug=slug, content="AMNOTIFY\nstale test record", force=True)

    def newest() -> int | float:
        rows = h.call("list_pages", slug_prefix=slug, limit=10)
        return next(r["updated_at"] for r in rows if r["slug"] == slug)

    previous = newest()
    receipt = h.call("capture", slug=slug, content=text, force=True)
    assert receipt["revision"] != first["revision"]
    assert newest() > previous
    result = h.call("get_page", slug=slug, include_content=True)
    assert digest(result["compiled_truth"].encode()) == digest(("# AMNOTIFY\n\n" + text).encode())
    h.assert_bytes(slug, result["content"].encode(), receipt["revision"])


def test_request_id_replay_and_parallel_idempotency(h: Harness) -> None:
    slug = h.prefix + "/append"
    rev = h.put(slug, "starting")["revision"]
    request = dict(
        slug=slug, text="\nadded", separator="none", request_id=uuid4().hex, expected_revision=rev
    )
    sync = Barrier(10)

    def append() -> dict[str, Any]:
        sync.wait(timeout=10)
        return h.call("append_page", **request)

    with ThreadPoolExecutor(max_workers=10) as pool:
        replies = list(pool.map(lambda _: append(), range(10)))
    repeated = h.call("append_page", **request)
    assert len({r["revision"] for r in replies + [repeated]}) == 1
    assert sum(not r.get("replayed", False) for r in replies) == 1
    assert repeated["replayed"] is True
    h.assert_bytes(slug, b"starting\nadded", repeated["revision"])
    ok, conflict = h.call_result("append_page", **(request | {"text": "different"}))
    assert not ok and conflict["code"] == "invalid_params"
    receipt = h.call("get_write_request", request_id=request["request_id"])
    assert receipt["revision"] == repeated["revision"]
    assert receipt["state"] == "committed"


def test_twenty_concurrent_writers(h: Harness) -> None:
    slug = h.prefix + "/revision-race"
    old = h.put(slug, "original")["revision"]
    sync = Barrier(20)

    def write(i: int) -> tuple[int, bool, dict]:
        sync.wait(timeout=15)
        ok, data = h.call_result(
            "put_page", slug=slug, content=f"winner-{i}", expected_revision=old, request_id=uuid4().hex
        )
        return i, ok, data

    with ThreadPoolExecutor(max_workers=20) as pool:
        results = list(pool.map(write, range(20)))
    accepted = [(i, r) for i, ok, r in results if ok]
    rejected = [r for _, ok, r in results if not ok]
    assert len(accepted) == 1 and len(rejected) == 19
    index, result = accepted[0]
    assert all(
        r["code"] == "revision_conflict" and r["current_revision"] == result["revision"] for r in rejected
    )
    h.assert_bytes(slug, f"winner-{index}".encode(), result["revision"])


def test_thousand_durable_random_writes(h: Harness) -> None:
    rng = random.Random(239917)
    for i in range(1000):
        raw = (
            f"# Input {i}\n\n"
            + rng.randbytes(rng.randrange(10, 3000)).hex()
            + rng.choice(["\n", "\r\n", ""])
        ).encode()
        # Exercise both first creation and actual rewrites over a bounded set of pages.
        slug = f"{h.prefix}/random/{rng.randrange(450):04d}"
        receipt = h.put(slug, raw.decode(), force=True, request_id=uuid4().hex)
        assert receipt["persistence"]["file_written"]
        h.assert_bytes(slug, raw, receipt["revision"])


def test_rename_failure_and_repair(h: Harness) -> None:
    slug = h.prefix + "/rename"
    content = "new bytes after fsync\n"
    old = h.put(slug, "previous")
    h.stop()
    h.start(faults=True)
    try:
        h.set_fault(slug, "rename_error")
        receipt = h.put(slug, content, expected_revision=old["revision"], request_id=uuid4().hex)
        assert receipt["persistence"]["file_written"] is False
        assert (h.control / "attempts").read_bytes() == b"..."
        revision = receipt["revision"]
        path = REPOS / SOURCE / (slug + ".md")
        assert Path(str(path) + ".tmp-" + revision).read_bytes() == content.encode()
        assert path.read_bytes() == b"previous"
        stored = h.db.execute(
            "SELECT content,file_synced,revision::text FROM pages WHERE source_id=%s AND slug=%s",
            (SOURCE, slug),
        ).fetchone()
        assert stored == (content, False, revision)
        saved = h.call("get_write_request", request_id=receipt["request_id"])
        assert saved["outcome"]["persistence"]["file_written"] is False
    finally:
        h.clear_fault()
        h.stop()
        h.start()
    h.assert_bytes(slug, content.encode(), revision)
    assert not Path(str(path) + ".tmp-" + revision).exists()


def test_fifty_sigkill_rounds(h: Harness) -> None:
    crash_base = h.prefix + "/crash"
    acknowledged: dict[str, tuple[str, str, str]] = {}
    modes = ["after_temp_fsync", "before_rename", "after_rename"]
    h.stop()
    h.start(faults=True)
    visited: Counter[str] = Counter()
    ledger = crash_base + "/ledger"
    h.put(ledger, "ledger", request_id=uuid4().hex)
    history: dict[str, tuple[str, str]] = {}
    try:
        for i in range(50):
            mode = modes[i % len(modes)]
            ack_slug = f"{crash_base}/ack-{i}"
            pending = f"{crash_base}/inflight-{i}"
            text = "acknowledged " + uuid4().hex
            request_id = uuid4().hex
            barrier = Barrier(2)

            def append_shared(index: int) -> tuple[str, str, str]:
                rid = uuid4().hex
                marker = f"round-{i:02d}-writer-{index}"
                barrier.wait(timeout=10)
                r = h.call(
                    "append_page", slug=ledger, text="\n" + marker, separator="none", request_id=rid
                )
                assert r["persistence"]["file_written"]
                return rid, r["revision"], marker

            with ThreadPoolExecutor(max_workers=2) as parallel:
                for rid, revision, marker in parallel.map(append_shared, range(2)):
                    history[rid] = (revision, marker)
            h.set_fault(pending, mode)

            def write_loop() -> None:
                receipt = h.put(ack_slug, text, request_id=request_id)
                assert receipt["persistence"]["file_written"]
                acknowledged[ack_slug] = digest(text.encode()), receipt["revision"], request_id
                h.put(pending, paragraph_page(48_000, i), request_id=uuid4().hex)

            with ThreadPoolExecutor(max_workers=1) as pool:
                interrupted = pool.submit(write_loop)
                h.await_barrier()
                h.stop(kill=True)
                visited[mode] += 1
                with pytest.raises(httpx2.TransportError):
                    interrupted.result(timeout=10)
            h.clear_fault()
            h.start(faults=True)
            data = h.db.execute(
                """SELECT slug,revision::text,content,content_sha256,file_synced FROM pages
                                WHERE source_id=%s AND starts_with(slug,%s) AND deleted_at IS NULL""",
                (SOURCE, crash_base + "/"),
            ).fetchall()
            current = {slug: (rev, hashval) for slug, rev, _, hashval, _ in data}
            # Every final file written in these rounds is accounted for, including
            # requests committed immediately before their caller lost the connection.
            directory = REPOS / SOURCE / crash_base
            ondisk = {
                str(p.relative_to(REPOS / SOURCE))[:-3]: digest(p.read_bytes())
                for p in directory.rglob("*.md")
            }
            assert set(ondisk) == set(current)
            for slug, rev, body, hashval, synced in data:
                assert synced and digest(body.encode()) == hashval == ondisk[slug]
            receipts = dict(
                h.db.execute(
                    """SELECT request_id,revision::text FROM writes
                                        WHERE source_id=%s AND starts_with(slug,%s)""",
                    (SOURCE, crash_base + "/"),
                ).fetchall()
            )
            for slug, (hashval, rev, rid) in acknowledged.items():
                assert current[slug] == (rev, hashval) and receipts[rid] == rev
            ledger_lines = (REPOS / SOURCE / (ledger + ".md")).read_text().splitlines()[1:]
            assert len(ledger_lines) == len(history)
            assert set(ledger_lines) == {marker for _, marker in history.values()}
            assert all(receipts[rid] == revision for rid, (revision, _) in history.items())
            assert len({revision for revision, _ in history.values()}) == len(history)
            assert (pending in current) == (mode != "after_temp_fsync")
        assert len(acknowledged) == 50 and sum(visited.values()) == 50
    finally:
        h.clear_fault()
        h.stop()
        h.start()
    atomic_json(
        REPORTS / "stage2-write-crash.json",
        dict(
            sigkill_rounds=50,
            acknowledged=len(acknowledged),
            interrupted_after_fsync=visited[modes[0]],
            interrupted_before_rename=visited[modes[1]],
            interrupted_after_rename=visited[modes[2]],
            concurrent_shared_page_appends=len(history),
            verified_after_each_restart=True,
        ),
    )


def test_write_path_latency(h: Harness) -> None:
    """DESIGN §13. Count the complete MCP request, durable write and HTTP reply."""
    rng = random.Random(1783)
    base = h.prefix + "/latency"
    samples: dict[str, list[float]] = {}
    slow: list[dict[str, Any]] = []
    repeat_args: list[tuple[str, dict[str, Any]]] = []
    setup: dict[str, float] = {}

    assert h.proc is not None
    api_pid = h.proc.pid
    sql_pids = [row[0] for row in h.db.execute("""SELECT pid FROM pg_stat_activity
        WHERE datname=current_database() AND pid<>pg_backend_pid() AND backend_type='client backend'""")]
    tick_ms = 1000/os.sysconf("SC_CLK_TCK")

    def cpu_ms(pid: int) -> float:
        try:
            parts = Path(f"/proc/{pid}/stat").read_text().rsplit(")",1)[1].split()
        except FileNotFoundError:
            return 0
        return (int(parts[11])+int(parts[12]))*tick_ms

    def usage() -> tuple[float,float,float]:
        pressure = Path("/proc/pressure/io").read_text().splitlines()[0].rsplit("total=",1)[1]
        return cpu_ms(api_pid),sum(map(cpu_ms,sql_pids)),int(pressure)/1000

    def attribution(before: tuple[float,float,float]) -> dict[str,float]:
        keys = ("api_cpu_ms","clone_backend_cpu_ms","host_io_some_pressure_ms")
        return dict(zip(keys,(round(end-start,2) for start,end in zip(before,usage(),strict=True)),strict=True))

    def timed(tool: str, args: dict[str, Any], record: bool, key: str | None = None) -> dict[str, Any]:
        before = usage()
        start = time.perf_counter()
        reply = h.call(tool, **args)
        elapsed = 1000 * (time.perf_counter() - start)
        phase = "timed" if record else "warmup"
        if key == "initial_put_5mb":
            phase = "setup"
            setup[key] = round(elapsed,2)
        if elapsed > 1000:
            repeat_args.append((tool,args))
            slow.append(dict(metric=key or tool, phase=phase, ms=round(elapsed,2),
                             ordinal=len(samples.get(key or tool, [])), request_id=reply["request_id"],
                             file_written=reply["persistence"]["file_written"],chunks=reply["chunks"],
                             resource_delta=attribution(before)))
        assert reply["persistence"]["file_written"] and not reply["noop"]
        if record:
            samples.setdefault(key or tool, []).append(elapsed)
        return reply

    for i in range(250):
        size = rng.randrange(1024, 50 * 1024 + 1)
        timed(
            "put_page",
            dict(slug=f"{base}/page-{i}", content=paragraph_page(size, i), request_id=uuid4().hex),
            i >= 50,
        )
    for i in range(250):
        timed(
            "append_page",
            dict(slug=f"{base}/page-{i}", text=f"\nAppend {i}", separator="none", request_id=uuid4().hex),
            i >= 50,
        )
    for i in range(150):
        timed(
            "capture",
            dict(
                slug=f"{base}/capture-{i}",
                content=f"Capture {i}\n\n" + ("detail " * 64),
                request_id=uuid4().hex,
            ),
            i >= 50,
        )
    for i in range(150):
        timed(
            "add_timeline_entry",
            dict(
                slug=f"{base}/page-{i}", date="2026-11-23", summary=f"Event {i}", request_id=uuid4().hex
            ),
            i >= 50,
        )
    # The large-page workload uses the largest actual imported page, in a
    # scratch source. Private text stays on the test host and out of the report.
    page = h.db.execute(
        """SELECT content FROM pages WHERE deleted_at IS NULL AND source_id<>%s
                           ORDER BY content_bytes DESC LIMIT 1""",
        (SOURCE,),
    ).fetchone()
    assert page is not None and 5_000_000 <= len(page[0].encode()) <= 8 * 1024 * 1024
    large = base + "/large"
    reply = timed("put_page", dict(slug=large,content=page[0]), False, "initial_put_5mb")
    for i in range(5):
        reply = timed(
            "append_page",
            dict(
                slug=large,
                text=f"\nLarge append {i}",
                separator="none",
                request_id=uuid4().hex,
                expected_revision=reply["revision"],
            ),
            True,
            "append_5mb",
        )
    # Repeat only slow shapes, after collecting all target samples. Isolated slugs
    # and fresh request IDs ensure these probes actually perform durable writes.
    for event,(tool,args) in zip(slow,repeat_args,strict=True):
        event["replay_ms"] = []
        event["replay_resources"] = []
        for _ in range(3):
            replay = dict(args,request_id=uuid4().hex)
            replay.pop("expected_revision",None)
            if tool in {"put_page","capture"}:
                replay["slug"] = base + "/probe-" + uuid4().hex
            if tool == "add_timeline_entry":
                replay["summary"] += " " + uuid4().hex
            before = usage()
            start = time.perf_counter()
            observed = h.call(tool,**replay)
            event["replay_ms"].append(round(1000*(time.perf_counter()-start),2))
            event["replay_resources"].append(attribution(before))
            assert observed["persistence"]["file_written"] and not observed["noop"]
    result = {}
    for mode, values in samples.items():
        values.sort()
        p95 = values[math.ceil(len(values) * 0.95) - 1]
        limit = 1000 if mode == "append_5mb" else 300
        result[mode] = dict(
            n=len(values),
            p50_ms=round(statistics.median(values), 2),
            p95_ms=round(p95, 2),
            max_ms=round(values[-1], 2),
            target_ms=limit,
            passed=(values[-1] if mode == "append_5mb" else p95) < limit,
        )
    report = dict(
        method="loopback MCP/HTTP, static bearer, full-data clone, committed DB and final file",
        source=SOURCE,
        warmups_per_tool=50,
        large_page_bytes=len(page[0].encode()),
        sample_sizes=dict(
            put_page=200, append_page=200, capture=100, add_timeline_entry=100, append_5mb=5
        ),
        measurements=result,
        setup_ms=setup,
        outliers=slow,
    )
    atomic_json(REPORTS / "stage2-write-latency.json", report)
    assert all(row["passed"] for row in result.values()), result
