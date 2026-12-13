"""Local doctor and backup entry points."""
from __future__ import annotations

import asyncio
import json
import re
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from .backup import backup as backup
from .brief import MARKED
from .host import systemctl
from .ops import _meta, doctor_report, ops_tool, queue_groups


def reports_dir(config: dict[str, Any]) -> Path:
    return Path(config["storage"]["repos_dir"]).parent / "reports"


def read_doctor(config: dict[str, Any]) -> dict[str, Any]:
    with (reports_dir(config) / "doctor.json").open("rb") as stream:
        report = json.loads(stream.read(131073))
    if not isinstance(report, dict):
        raise ValueError("Invalid doctor report")
    return report


def unit_output(*args: str) -> str:
    try:
        run = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=4, text=True, check=False)
        return run.stdout
    except (OSError, subprocess.SubprocessError):
        return ""

def unit_states() -> list[dict[str, str]]:
    listed = unit_output(*systemctl(), "list-unit-files", "--no-pager", "--no-legend", "brainlite*")
    names = [line.split()[0] for line in listed.splitlines() if line.split()
             and re.fullmatch(r"brainlite(?:-[a-z0-9-]+)?@?\.(?:service|timer|socket)", line.split()[0])]
    fields = "Id,ActiveState,SubState,StateChangeTimestamp,StateChangeTimestampMonotonic,Result,NextElapseUSecRealtime"
    regular = [name for name in names if "@." not in name]
    details = unit_output(*systemctl(), "show", "--all", "--property=" + fields, *regular) if regular else ""
    records = [dict(line.split("=", 1) for line in block.splitlines() if "=" in line)
               for block in details.strip().split("\n\n")]
    by_name = {row.get("Id"): row for row in records}
    return [by_name.get(name, {"Id": name, "ActiveState": "socket template" if "@." in name else "unknown"})
            for name in sorted(names)]


def directory_sizes(config: dict[str, Any]) -> dict[str, int | None]:
    repos = Path(config["storage"]["repos_dir"])
    paths = {str(repos / src): src for src in config["sources"]["ids"]}
    paths[str(reports_dir(config))] = "Reports"
    sizes: dict[str, int | None] = dict.fromkeys(paths.values())
    for path, label in paths.items():
        try:
            proc = subprocess.run(["du", "-s", "-x", "-B1", "--", path], stdout=subprocess.PIPE,
                                  stderr=subprocess.DEVNULL, timeout=8, check=False)
            if not proc.returncode:
                sizes[label] = int(proc.stdout.partition(b"\t")[0])
        except (OSError, ValueError, subprocess.SubprocessError):
            continue
    return sizes


async def database_storage(db: psycopg.AsyncConnection[Any], *, all_relations: bool = False) -> dict[str, Any]:
    """Fetch database and relation sizes on demand, off the MCP health path."""
    async with db.transaction(), db.cursor(row_factory=dict_row) as cursor:
        await cursor.execute("SET LOCAL statement_timeout='4s'")
        await cursor.execute("SELECT pg_database_size(current_database()) AS bytes")
        size = (await cursor.fetchall())[0]["bytes"]
        await cursor.execute("""WITH sizes AS (
            SELECT c.relname, CASE c.relkind WHEN 'i' THEN 'Index' ELSE 'Table' END AS kind,
              CASE c.relkind WHEN 'i' THEN pg_relation_size(c.oid) ELSE pg_table_size(c.oid) END AS bytes
            FROM pg_class c WHERE c.relnamespace='public'::regnamespace AND c.relkind IN ('r','m','i'))
            SELECT kind,relname,bytes FROM (SELECT *,row_number() OVER (
              PARTITION BY kind ORDER BY bytes DESC,relname) AS pos FROM sizes) AS ranked
            WHERE %s OR pos<=5 ORDER BY kind DESC,pos""", (all_relations,))
        relations = await cursor.fetchall()
        await cursor.execute(sql.SQL("""SELECT s.id,s.pending_writes,coalesce(sum(p.content_bytes),0) AS bytes,
            count(p.id) FILTER (WHERE {}) AS superseded
            FROM sources s LEFT JOIN pages p ON p.source_id=s.id AND p.deleted_at IS NULL
            GROUP BY s.id,s.pending_writes ORDER BY s.id""").format(MARKED))
        return {"bytes": size, "relations": relations, "sources": await cursor.fetchall()}


async def panel_health(db: psycopg.AsyncConnection[Any], config: dict[str, Any], counts: dict[str, Any]) -> dict[str, Any]:
    sources = config["sources"]["ids"]
    return (await ops_tool("get_health", {}, {"read_sources": sources}, config, db) if counts else
              {"ai_endpoint": await _meta(db, "ai_endpoint") or "unknown", "missing_embeddings": None})


async def database_readings(db: psycopg.AsyncConnection[Any], config: dict[str, Any]) -> tuple[
        dict[str, Any], dict[str, Any], list[dict[str, Any]], dict[str, Any]]:
    """Shared source, health, queue and storage readings for the owner panel and samples."""
    sources = config["sources"]["ids"]
    snapshot = await _meta(db, "stats") or {}
    counts = snapshot.get("sources", {})
    health = await panel_health(db, config, counts)
    queue = await queue_groups(db, {"sources": sources, "full": True})
    return counts, health, queue, await database_storage(db)


async def doctor(config: dict[str, Any]) -> int:
    from .reports import write_report

    storage = None
    scope = dict(sources=config["sources"]["ids"], full=True)
    try:
        db = await psycopg.AsyncConnection.connect(config["db"]["dsn"], autocommit=True, connect_timeout=4)
    except psycopg.Error:
        report = await doctor_report(None, config, scope, None, False)
    else:
        async with db:
            report = await doctor_report(db, config, scope, None, False)
            try:
                storage = await database_storage(db)
            except psycopg.Error:
                pass  # A failed storage measurement does not change the ten check results.
    from .ai import EmbeddingOffline, Embeddings, EmbeddingUnavailable
    client = Embeddings(config)
    try:
        await client.embed_batch(["dimension check"], attempts=1)
    except EmbeddingUnavailable as exc:
        check = next(c for c in report["checks"] if c["name"] == "embeddings")
        if isinstance(exc, EmbeddingOffline) and check["status"] != "fail":
            check.update(status="warn", message=str(exc))
            if report["status"] == "ok":
                report["status"] = "degraded"
        else:
            check.update(status="fail", message=str(exc))
            report["status"] = "failing"
    finally:
        await client.aclose()
    snapshot = {**report, "at": datetime.now(UTC).isoformat(), "database": storage,
                "directories": await asyncio.to_thread(directory_sizes, config)}
    try:
        await asyncio.to_thread(write_report, reports_dir(config) / "doctor.json", snapshot)
    except OSError:
        print("Could not save the last doctor report.", file=sys.stderr)
    for check in report["checks"]:
        print(f'{check["name"]} {check["status"]}  {check["message"]}')
        if check["fix"]:
            print(f'  {check["fix"]}')
    print(f'overall {report["status"]}')
    return int(report["status"] == "failing")


def retry_failed_jobs(db: psycopg.Connection[Any], job_id: int | None) -> tuple[int, int]:
    """Requeue the newest failed attempt per key and preserve any work already queued."""
    params = (job_id, job_id)
    for attempt in range(2):
        try:
            with db.transaction():
                db.execute("SET LOCAL statement_timeout = '10s'")
                count = db.execute("""
                    WITH eligible AS (
                        SELECT DISTINCT ON (f.type,f.dedupe_key) f.id FROM jobs f
                        WHERE f.status='failed' AND (%s::bigint IS NULL OR f.id=%s)
                          AND (f.type IN ('git_commit','embed_chunks')
                               OR (f.type='reindex' AND f.payload->>'mode'='embed_missing'))
                          AND NOT EXISTS (SELECT 1 FROM jobs q WHERE q.type=f.type
                              AND q.dedupe_key=f.dedupe_key AND q.status='queued')
                        ORDER BY f.type,f.dedupe_key,f.id DESC)
                    UPDATE jobs j SET status='queued',attempts=0,run_after=now(),
                        locked_at=NULL,locked_by=NULL,finished_at=NULL,last_error=NULL
                    FROM eligible e WHERE j.id=e.id AND j.status='failed'
                """, params).rowcount
                remaining = db.execute("""
                    SELECT count(*) FROM jobs WHERE status='failed' AND (%s::bigint IS NULL OR id=%s)
                """, params).fetchone()
                assert remaining is not None
                return count, remaining[0]
        except psycopg.errors.UniqueViolation:
            # A simultaneous enqueue won the unique index race. Re-evaluate at a fresh snapshot.
            if attempt:
                raise
    raise AssertionError("unreachable retry state")
