"""Append local observations and render their history without a browser runtime."""
from __future__ import annotations

import asyncio
import contextlib
import fcntl
import json
import math
import os
import time
from collections.abc import Iterator, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

import httpx2
import psycopg

from .host import journal_lines
from .backup import backup_inventory
from .operations_cli import (
    database_readings,
    directory_sizes,
    read_doctor,
    reports_dir,
    unit_states,
)
from .ops import disk_bytes
from .tools import WRITES
from .writes import _syncdir


def _records(path: Path) -> Iterator[tuple[bytes, dict[str, Any]]]:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return
    with os.fdopen(fd, "rb") as stream:
        for line in stream:
            try:
                row = json.loads(line)
                if line.endswith(b"\n") and isinstance(row, dict) and type(row.get("time")) is int and isinstance(row.get("values"), dict):
                    for key, value in row["values"].items():
                        if value is not None and (type(value) not in (int, float) or not math.isfinite(value)):
                            row["values"][key] = None
                    yield line, row
            except (ValueError, OverflowError):
                continue

def load_samples(config: dict[str, Any], since: int, until: int) -> list[dict[str, Any]]:
    slots: dict[int, dict[str, Any]] = {}
    for _, row in _records(reports_dir(config).parent / "metrics/samples.jsonl"):
        stamp = row["time"]
        slot = stamp // 900
        if since <= stamp <= until and (slot not in slots or slots[slot]["time"] <= stamp):
            slots[slot] = row
    return [slots[s] for s in sorted(slots)]

def append_sample(config: dict[str, Any], record: dict[str, Any]) -> None:
    directory = reports_dir(config).parent / "metrics"
    directory.mkdir(mode=0o750, exist_ok=True)
    path, day = directory / "samples.jsonl", str(record["time"] // 86400).encode()
    line = json.dumps(record, separators=(",", ":"), allow_nan=False).encode() + b"\n"
    flags = os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW
    with os.fdopen(os.open(directory / ".trim", flags, 0o600), "r+b") as marker:
        fcntl.flock(marker, fcntl.LOCK_EX)
        trim = marker.read(32) != day
        target = directory / ".samples.next" if trim else path
        with os.fdopen(os.open(target, flags | (os.O_TRUNC if trim else os.O_APPEND), 0o640), "r+b") as out:
            os.fchmod(out.fileno(), 0o640)
            if trim:
                out.writelines(raw for raw, row in _records(path) if row["time"] >= record["time"] - 400*86400)
            elif out.seek(0, os.SEEK_END):
                out.seek(-1, os.SEEK_END)
                if out.read(1) != b"\n":
                    out.write(b"\n")
            out.write(line)
            out.flush()
            os.fsync(out.fileno())
        if trim:
            os.replace(target, path)
            _syncdir(directory)
            marker.seek(0)
            marker.write(day)
            marker.truncate()
            marker.flush()
            os.fsync(marker.fileno())


async def usage_records() -> list[tuple[str, str, float, bool]]:
    """Call time, public tool name, duration and outcome for the last 17 minutes. Raises when the journal is unreadable."""
    records: list[tuple[str, str, float, bool]] = []
    async with asyncio.timeout(12), contextlib.aclosing(journal_lines("usage")) as lines:
        async for line in lines:
            if line == b"END\n":
                return records
            ts, tool, ms, ok = json.loads(line)
            if not isinstance(ok, bool) or not math.isfinite(ms) or ms < 0:
                raise ValueError("unexpected usage record")
            records.append((ts, tool, ms, ok))
    raise ValueError("usage journal ended before END")

async def usage(now: int) -> dict[str, Any]:
    groups: dict[str, list[float]] = {g: [] for g in ("search", "brief", "read", "write")}
    result: dict[str, Any] = {f"{k}.{g}": None for g in groups for k in ("calls", "errors", "p95_ms")}
    errors = dict.fromkeys(groups, 0)
    try:
        for ts, tool, ms, ok in await usage_records():
            if now - 900 < datetime.fromisoformat(ts).timestamp() <= now:
                group = ("search" if tool == "query" else tool) if tool in ("brief", "search", "query") else "write" if tool in WRITES else "read"
                groups[group].append(ms)
                errors[group] += int(not ok)
    except (OSError, ValueError, TypeError, TimeoutError):
        return result
    for g, times in groups.items():
        result.update({f"calls.{g}": len(times), f"errors.{g}": errors[g],
                       f"p95_ms.{g}": sorted(times)[math.ceil(len(times)*.95)-1] if times else None})
    return result

async def probe_api_health(port: int) -> tuple[int, float | None]:
    try:
        async with asyncio.timeout(3), httpx2.AsyncClient(timeout=2, trust_env=False, follow_redirects=False) as client:
            start = time.monotonic()
            async with client.stream("GET", f"http://127.0.0.1:{int(port)}/health") as response:
                body = bytearray()
                async for chunk in response.aiter_bytes(4096):
                    if len(body) + len(chunk) > 4096:
                        return 0, None
                    body.extend(chunk)
            info = json.loads(body)
            if (response.status_code, info["status"]) in ((200, "ok"), (503, "unavailable")):
                return 1, round((time.monotonic() - start) * 1000, 3)
    except (ValueError, KeyError, TypeError, TimeoutError, httpx2.HTTPError, OSError):
        pass
    return 0, None

async def _sample_database(config: dict[str, Any], values: dict[str, Any]) -> None:
    sources = config["sources"]["ids"]
    try:
        async with await psycopg.AsyncConnection.connect(config["db"]["dsn"], autocommit=True, connect_timeout=2,
                    options="-c default_transaction_read_only=on -c statement_timeout=4000") as db:
            values["pg_up"] = 1
            counts, health, groups, storage = await database_readings(db, config)
    except psycopg.Error:
        return
    values.update(db_bytes=storage["bytes"], missing_vectors=health["missing_embeddings"],
                  ai_up={"up": 1, "down": 0}.get(health["ai_endpoint"]))
    values["pending_writes"] = sum(row["pending_writes"] for row in storage["sources"])
    for row in storage["sources"]:
        src = row["id"]
        if src in sources:
            values[f"content_bytes.{src}"] = row["bytes"]
            values[f"pages.{src}"] = counts.get(src, {}).get("page_count")
            values[f"chunks.{src}"] = counts.get(src, {}).get("chunk_count")
    jobs = {(g["type"], g["status"]): g["total"] for g in groups}
    for kind in JOB_TYPES:
        for state in ("queued", "failed"):
            values[f"{state}.{kind}"] = jobs.get((kind, state), 0)
    values["oldest_queued"] = max((g["oldest_seconds"] for g in groups if g["status"] == "queued"), default=None)

def _sample_storage_health(config: dict[str, Any], now: int) -> dict[str, Any]:
    values: dict[str, Any] = {}
    try:
        values["disk_free"], values["disk_total"] = disk_bytes()
    except OSError:
        pass
    try:
        inv = backup_inventory(config, last_good=True)
        values["backup_bytes"] = inv["total_bytes"]
        if inv["last_good"] is not None:
            values["backup_hours"] = max(0.0, (now - inv["last_good"]) / 3600)
    except OSError:
        pass
    try:
        statuses = [c["status"] for c in read_doctor(config)["checks"]]
        if statuses and all(s in ("ok", "warn", "fail") for s in statuses):
            values.update(doctor_passed=statuses.count("ok"), doctor_failed=statuses.count("fail"))
    except (OSError, KeyError, TypeError, ValueError):
        pass
    sizes = directory_sizes(config)
    repos = [sizes.get(s) for s in config["sources"]["ids"]]
    if all(isinstance(n, int) for n in repos):
        values["repo_bytes"] = sum(n for n in repos if n is not None)
    state = next((u.get("ActiveState") for u in unit_states() if u["Id"] == "brainlite-worker.service"), None)
    if state and state != "unknown":
        values["worker_up"] = int(state in ("active", "reloading"))
    return values

async def collect(config: dict[str, Any]) -> dict[str, Any]:
    now = int(time.time())
    db: dict[str, Any] = dict.fromkeys(key for key, _, _, _ in measures(config))
    db["pg_up"] = 0
    host, api, use, _ = await asyncio.gather(asyncio.to_thread(_sample_storage_health, config, now),
        probe_api_health(config["server"]["port"]), usage(now), _sample_database(config, db))
    return {"time": now, "values": {**db, **host, **use, "api_up": api[0], "api_ms": api[1]}}

JOB_TYPES = ("embed_chunks", "git_commit", "reindex", "extract_facts")
RANGES = {"24h": 1, "7d": 7, "30d": 30, "1y": 365}
# A blank reduction means a comparison-table measurement without a chart.
MEASURES = (
    ("disk_free", "Free disk", "bytes", "mean"), ("disk_total", "Disk capacity", "bytes", ""),
    ("db_bytes", "Database size", "bytes", "mean"), ("backup_bytes", "Backups", "bytes", "mean"),
    ("repo_bytes", "Page repositories", "bytes", "mean"), ("api_up", "API availability", "state", "strip"),
    ("worker_up", "Worker availability", "state", "strip"), ("pg_up", "PostgreSQL availability", "state", "strip"),
    ("ai_up", "AI endpoint availability", "state", "strip"), ("api_ms", "API health response time", "ms", ""),
    ("oldest_queued", "Oldest queued job", "s", ""), ("missing_vectors", "Chunks without embeddings", "", "max"),
    ("pending_writes", "Unpublished writes", "", ""), ("backup_hours", "Last good backup age", "h", ""),
    ("doctor_passed", "Doctor checks passed", "", ""), ("doctor_failed", "Doctor checks failed", "", ""),
)
def measures(config: dict[str, Any]) -> list[tuple[str, str, str, str]]:
    result = list(MEASURES)
    for source in config["sources"]["ids"]:
        for key, label, unit, mode in (("pages", "Pages", "", "mean"), ("chunks", "Chunks", "", "mean"),
                                      ("content_bytes", "Page content", "bytes", "")):
            result.append((f"{key}.{source}", f"{label} · {source}", unit, mode))
    for job in JOB_TYPES:
        for key, label in (("queued", "Queued jobs"), ("failed", "Failed jobs")):
            result.append((f"{key}.{job}", f"{label} · {job}", "", "max"))
    for group, name in (("search", "Search"), ("brief", "Brief"), ("read", "Other reads"), ("write", "Writes")):
        result.extend(((f"calls.{group}", f"{name} · calls", "", "max"), (f"errors.{group}", f"{name} · errors", "", "max"),
                       (f"p95_ms.{group}", f"{name} · p95 latency", "ms", "max" if group == "search" else "")))
    return result

def reduced(values: Sequence[float | None], mode: str) -> list[tuple[int, int, float | None, bool]]:
    result = []
    step = max(1, (len(values) + 299) // 300)
    for start in range(0, len(values), step):
        bucket = values[start:start + step]
        valid = [v for v in bucket if v is not None]
        aggregate = None
        if valid:
            if mode == "mean":
                aggregate = sum(valid) / len(valid)
            else:
                aggregate = min(valid) if mode in {"strip", "min"} else max(valid)
        result.append((start, start + len(bucket), aggregate, len(valid) != len(bucket)))
    return result

def chart_svg(values: Sequence[float | None], mode: str = "mean", limit: float | None = None) -> str:
    bins = reduced(values, mode)
    pieces = ['<svg viewBox="0 0 600 84" role="img" aria-label="History chart">']
    if mode == "strip" and bins:
        for a, b, v, gap in bins:
            x, width = 600*a/len(values), 600*(b-a)/len(values)
            state = "unknown" if v is None else "down" if v == 0 else "up"
            partial = gap and v is not None
            desc = ("No sample" if v is None else state.title()) + (" and missing samples" if partial else "")
            pieces.append(f'<rect class="strip-{state}" x="{x:.2f}" y="20" width="{width:.2f}" '
                          f'height="{24 if partial else 40}"><title>{desc}</title></rect>')

    else:
        scale = [v for _, _, v, _ in bins if v is not None] + ([] if limit is None else [limit])
        lo, hi = min(scale, default=0), max(scale, default=0)
        def y(v: float) -> float:
            return 42 if lo == hi else 77 - 70*(v-lo)/(hi-lo)
        if limit is not None:
            pieces.append(f'<line class="chart-limit" x1="0" x2="600" y1="{y(limit):.2f}" y2="{y(limit):.2f}"/>')
        segments: list[list[tuple[float, float]]] = []
        previous_full = False
        for a, b, v, gap in bins:
            if v is not None:
                if not previous_full or gap:
                    segments.append([])
                x = 300 if len(values) == 1 else 3 + 594*(a+b-1)/(2*(len(values)-1))
                segments[-1].append((x, y(v)))
            previous_full = v is not None and not gap
        for coords in segments:
            if len(coords) == 1:
                x, point = coords[0]
                pieces.append(f'<circle class="chart-point" cx="{x:.2f}" cy="{point:.2f}" r="3"/>')
            else:
                path = " L".join(f"{x:.2f},{point:.2f}" for x, point in coords)
                pieces.append(f'<path class="chart-line" d="M{path}" fill="none"/>')
    if not any(v is not None for v in values):
        pieces.append('<text class="chart-label" x="300" y="74" text-anchor="middle">No samples</text>')
    return "".join(pieces) + "</svg>"

def metric_text(v: float | None, unit: str) -> str:
    if v is None:
        return "—"
    if unit == "state":
        return "Up" if v else "Down"
    if unit == "bytes":
        for size, suffix in ((1024**3, "GiB"), (1024**2, "MiB"), (1024, "KiB"), (1, "B")):
            if abs(v) >= size or size == 1:
                return f"{v/size:,.2f} {suffix}"
    return (f"{v:,.2f}".rstrip("0").rstrip(".") + " " + unit).strip()

def difference(start: float | None, end: float | None, unit: str) -> str:
    if start is None or end is None:
        return "—"
    if unit == "state":
        return "Same" if end == start else f"{metric_text(start, unit)} → {metric_text(end, unit)}"
    return ("+" if end > start else "") + metric_text(end-start, unit)
