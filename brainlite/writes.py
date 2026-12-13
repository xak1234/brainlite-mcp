"""Commit a page and its fsynced temporary file, then publish the final path."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .errors import ToolError
from .markdown import normalize_slug, norm_hash, sha256
from .write_index import Cursor, append_text, capture_text, fields, index_chunks, index_links, str_list, text_arg

Db = psycopg.AsyncConnection[Any]
Obj = dict[str, Any]


def slug_arg(value: Any) -> str:
    try:
        return normalize_slug(value)
    except (TypeError, ValueError, AttributeError, UnicodeError):
        raise ToolError("slug_invalid") from None


def _syncdir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _paths(config: Obj, source: str, slug: str, revision: str) -> tuple[Path, Path]:
    root = Path(config["storage"]["repos_dir"]).resolve(strict=True)
    repo = root / source
    if repo.is_symlink() or not repo.is_dir() or repo.resolve().parent != root:
        raise ToolError("internal")
    if slug_arg(slug) != slug:
        raise ToolError("slug_invalid")
    path = repo / (slug + ".md")
    if not path.parent.resolve().is_relative_to(repo):
        raise ToolError("slug_invalid")
    return path, path.with_name(path.name + ".tmp-" + revision)


def _stage(path: Path, tmp: Path, data: bytes) -> None:
    directories = []
    directory = path.parent
    while not directory.exists():
        directories.append(directory)
        directory = directory.parent
    for new in reversed(directories):
        new.mkdir(mode=0o750, exist_ok=True)
        _syncdir(new.parent)
    fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o640)
    with os.fdopen(fd, "wb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
    _syncdir(path.parent)


def publish_file(path: Path, tmp: Path, deleted: bool) -> None:
    if deleted:
        path.unlink(missing_ok=True)
        tmp.unlink(missing_ok=True)
    elif tmp.exists():
        os.replace(tmp, path)
    else:
        raise FileNotFoundError
    _syncdir(path.parent)


def _repair_file(path: Path, tmp: Path, content: str, deleted: bool) -> None:
    # A prior exit after rename may have left only the final path. Rebuild from the locked DB row.
    tmp.unlink(missing_ok=True)
    _stage(path, tmp, b"" if deleted else content.encode())
    publish_file(path, tmp, deleted)


async def repair_files(conn: Db, config: Obj) -> int:
    repaired = 0
    async with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
        if config["server"]["mode"] == "mirror":
            await cur.execute("SELECT pg_try_advisory_xact_lock(124586405,2) AS acquired")
            if not (await cur.fetchall())[0]["acquired"]:
                return 0
        await cur.execute("""SELECT id,source_id,slug,revision,content,deleted_at FROM pages
            WHERE NOT file_synced ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED""")
        for p in await cur.fetchall():
            path, tmp = _paths(config, p["source_id"], p["slug"], str(p["revision"]))
            try:
                await asyncio.to_thread(_repair_file, path, tmp, p["content"], p["deleted_at"] is not None)
            except OSError:
                continue
            await cur.execute("UPDATE pages SET file_synced=true WHERE id=%s", (p["id"],))
            repaired += 1
    return repaired


async def _enqueue(cur: Cursor, source: str, pid: int, missing: bool, config: Obj) -> None:
    await cur.execute("""UPDATE sources SET pending_writes=pending_writes+1 WHERE id=%s
                         RETURNING pending_writes""", (source,))
    count = (await cur.fetchall())[0]["pending_writes"]
    delay = 0 if count >= config["storage"]["git_batch_writes"] else config["storage"]["git_batch_seconds"]
    await cur.execute("""INSERT INTO jobs(type,dedupe_key,payload,run_after)
        VALUES ('git_commit',%s,%s,now()+%s*interval '1 second') ON CONFLICT(type,dedupe_key)
        WHERE status='queued' DO UPDATE SET run_after=least(jobs.run_after,excluded.run_after)""",
                      (source,Jsonb({"source_id":source}),delay))
    if missing:
        await cur.execute("""INSERT INTO jobs(type,dedupe_key,payload) VALUES('embed_chunks',%s,%s)
            ON CONFLICT(type,dedupe_key) WHERE status='queued' DO NOTHING""",
                          (str(pid), Jsonb({"source_id": source, "page_id": pid})))


async def _page(cur: Cursor, name: str, args: Obj, config: Obj, source: str,
                slug: str, request: str, paths: list[Path]) -> Obj:
    await cur.execute("""SELECT id,content,revision,readonly,file_synced,deleted_at,content_sha256,frontmatter
                         FROM pages WHERE source_id=%s AND slug=%s FOR UPDATE""", (source, slug))
    page = await cur.fetchone()
    live = bool(page and page["deleted_at"] is None)
    if name in {"append_page","add_timeline_entry","delete_page"} and not live:
        raise ToolError("page_not_found")
    if live and page and page["readonly"]:
        raise ToolError("read_only_page")
    expected = args.get("expected_revision") if name != "add_timeline_entry" else None
    if expected is not None and live and page and str(page["revision"]) != expected:
        raise ToolError("revision_conflict", current_revision=str(page["revision"]))
    old = page["content"] if live and page else ""
    extras: Obj = {}
    warning = False
    duplicate_entry = False
    if name == "put_page":
        content = text_arg(args.get("content"), empty=args.get("allow_empty") is True)
    elif name == "capture":
        raw = text_arg(args.get("content"))
        stamp = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        # Reuse captured_at for a retry of the same capture, including the default deterministic slug.
        if live and page and page["frontmatter"].get("captured_via") == "capture-mcp":
            old_stamp = page["frontmatter"].get("captured_at")
            if isinstance(old_stamp, str):
                candidate, _ = capture_text(raw, args.get("type"), old_stamp)
                if candidate == old:
                    stamp = old_stamp
        content, warning = capture_text(raw, args.get("type"), stamp)
        extras["channel"] = "capture"
    elif name == "append_page":
        addition = text_arg(args.get("text"))
        content, region = append_text(old, addition, args.get("region","auto"), args.get("separator","auto"))
        extras.update(region=region, appended_bytes=len(addition.encode()))
    elif name == "add_timeline_entry":
        try:
            day = date.fromisoformat(args["date"])
            if day.isoformat() != args["date"]:
                raise ValueError
        except (KeyError, TypeError, ValueError):
            raise ToolError("invalid_params") from None
        summary = text_arg(args.get("summary"), empty=False)
        if len(summary) > 2000:
            raise ToolError("invalid_params")
        origin, detail = text_arg(args.get("source","manual")), text_arg(args.get("detail",""))
        bullet = f"- **{day}** | {origin} — {summary}"
        if detail:
            bullet += "\n  " + detail.replace("\n", "\n  ")
        assert page is not None
        await cur.execute("SELECT 1 FROM timeline_entries WHERE page_id=%s AND date=%s AND summary=%s LIMIT 1",
                          (page["id"],day,summary))
        duplicate_entry = await cur.fetchone() is not None
        content = old if duplicate_entry else append_text(old,bullet,"timeline","auto")[0]
        extras.update(entry={"date":day.isoformat(),"source":origin,"summary":summary}, bullet=bullet)
    else:
        content = old
    data = text_arg(content).encode()
    digest = hashlib.sha256(data).hexdigest()
    if name == "capture":
        extras["content_hash"] = digest
    if name == "append_page":
        extras["body_bytes"] = len(data)
    deleted = name == "delete_page"
    noop = bool(live and page and page["content_sha256"] == digest and not deleted)
    if live and not noop and name in {"put_page","capture","delete_page"} and expected is None and args.get("force") is not True:
        assert page is not None
        raise ToolError("revision_required", current_revision=str(page["revision"]))
    revision = str(page["revision"]) if noop and page else str(uuid4())
    status = {"add_timeline_entry":"ok","delete_page":"soft_deleted"}.get(name,"created_or_updated")
    written = bool(noop and page and page["file_synced"])
    receipt = dict(status=status,noop=noop,slug=slug,source_id=source,revision=revision,
                   persistence={"mode":"filesystem","file_written":written,"git_state":"queued"},request_id=request,**extras)
    if noop:
        assert page is not None
        pid = page["id"]
        await cur.execute("""SELECT (SELECT count(*) FROM chunks WHERE page_id=%s) AS chunks,
          (SELECT count(*) FROM links WHERE from_page_id=%s) AS links,
          EXISTS(SELECT 1 FROM chunks WHERE page_id=%s AND embedding IS NULL) AS missing""", (pid,pid,pid))
        counts = (await cur.fetchall())[0]
        receipt.update(chunks=counts["chunks"],links=counts["links"],embedding_state="queued" if counts["missing"] else "complete")
        if name == "append_page":
            receipt["chunks_new"] = 0
        return receipt
    if deleted:
        assert page is not None
        pid = page["id"]
        await cur.execute("UPDATE pages SET deleted_at=now(),revision=%s,updated_at=now(),file_synced=false WHERE id=%s",
                          (revision,pid))
        await cur.execute("DELETE FROM chunks WHERE page_id=%s", (pid,))
        await cur.execute("DELETE FROM links WHERE from_page_id=%s", (pid,))
        await cur.execute("UPDATE links SET to_page_id=NULL WHERE to_page_id=%s", (pid,))
        await cur.execute("DELETE FROM aliases WHERE page_id=%s", (pid,))
        missing = False
        receipt.update(chunks=0,links=0)
    else:
        fm, body, title, kind, malformed = fields(content, slug)
        await cur.execute("""INSERT INTO pages(source_id,slug,type,title,content,content_sha256,content_bytes,
                frontmatter,tags,revision) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (source_id,slug) DO UPDATE SET type=excluded.type,title=excluded.title,
                content=excluded.content,content_sha256=excluded.content_sha256,content_bytes=excluded.content_bytes,
                frontmatter=excluded.frontmatter,tags=excluded.tags,revision=excluded.revision,updated_at=now(),
                file_synced=false,deleted_at=NULL RETURNING id""",
                          (source,slug,kind,title,content,digest,len(data),Jsonb(fm),str_list(fm,"tags"),revision))
        pid = (await cur.fetchall())[0]["id"]
        chunks, new, missing = await index_chunks(cur,pid,source,kind,title,content)
        links, dropped = await index_links(cur,pid,source,slug,body,str_list(fm,"aliases"))
        receipt.update(chunks=chunks,links=links)
        if not live:
            await cur.execute("""UPDATE links SET to_page_id=%s
                WHERE to_source_id=%s AND to_slug=%s AND to_page_id IS NULL""", (pid,source,slug))
            if name in {"put_page","capture"}:
                receipt["similar"] = await _similar(cur,source,pid,title,slug)
        if warning or malformed:
            receipt["warnings"] = ["frontmatter_unparseable"]
        if dropped:
            receipt["links_dropped"] = dropped
        if name == "append_page":
            receipt["chunks_new"] = new
        if name == "add_timeline_entry" and not duplicate_entry:
            await cur.execute("""INSERT INTO timeline_entries(page_id,date,source,summary,detail)
                              VALUES (%s,%s,%s,%s,%s)""", (pid,day,origin,summary,detail))
    receipt["embedding_state"] = "queued" if missing else "complete"
    path, tmp = _paths(config,source,slug,revision)
    paths.extend((path,tmp))
    await asyncio.to_thread(_stage,path,tmp,b"" if deleted else data)
    await _enqueue(cur,source,pid,missing,config)
    return receipt


def _timestamp(value: Any) -> datetime:
    try:
        dt = datetime.fromisoformat(value)
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    except (TypeError, ValueError):
        raise ToolError("invalid_params") from None


async def _remember(cur: Cursor, args: Obj, source: str) -> Obj:
    batch = "items" in args
    items = args.get("items") if batch else [args]
    if not isinstance(items,list) or not 1 <= len(items) <= 50:
        raise ToolError("invalid_params")
    await cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", ("facts/"+source,))
    out = []
    for item in items:
        if not isinstance(item,dict):
            raise ToolError("invalid_params")
        fact = text_arg(item.get("fact"),empty=False)
        provenance = text_arg(item.get("provenance",args.get("provenance")),empty=False)
        kind = item.get("kind","fact")
        if len(fact)>4000 or len(provenance)>500 or kind not in ("fact","event","preference","commitment","belief","idea"):
            raise ToolError("invalid_params")
        entity = slug_arg(item["entity"]) if item.get("entity") is not None else None
        now = datetime.now(timezone.utc)
        start = _timestamp(item["valid_from"]) if item.get("valid_from") is not None else now
        ttl = item.get("ttl")
        until = None
        if ttl is not None:
            if not isinstance(ttl,str):
                raise ToolError("invalid_params")
            unit = re.fullmatch(r"(\d+)([dh])",ttl)
            if unit:
                try:
                    until = now + timedelta(hours=int(unit[1]) * (24 if unit[2]=="d" else 1))
                except (ValueError, OverflowError):
                    raise ToolError("invalid_params") from None
            else:
                until = _timestamp(ttl)
        digest = norm_hash(fact)
        await cur.execute("""SELECT id,valid_until FROM facts WHERE expired_at IS NULL AND
            (valid_until IS NULL OR valid_until>now()) AND source_id=%s
            AND coalesce(entity_slug,'')=coalesce(%s,'') AND norm_hash=%s ORDER BY id LIMIT 1""", (source,entity,digest))
        existing = await cur.fetchone()
        if existing:
            fid, until, status = existing["id"], existing["valid_until"], "duplicate"
        else:
            await cur.execute("""INSERT INTO facts(source_id,entity_slug,fact,kind,norm_hash,valid_from,valid_until,provenance)
                              VALUES(%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id""",
                              (source,entity,fact,kind,digest,start,until,provenance))
            fid = (await cur.fetchall())[0]["id"]
            status = "inserted"
            if "replaces" in item:
                try:
                    old_id = int(item["replaces"])
                except (ValueError,TypeError,OverflowError):
                    raise ToolError("invalid_params") from None
                await cur.execute("""UPDATE facts SET expired_at=now(),superseded_by=%s WHERE id=%s AND source_id=%s
                    AND id<>%s AND expired_at IS NULL""", (fid,old_id,source,fid))
                if cur.rowcount != 1:
                    raise ToolError("not_found")
        expiration = until.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00","Z") if until else None
        out.append({"id":str(fid),"status":status,"entity_slug":entity,"valid_until":expiration,
                    "status_text":f"remembered as fact #{fid}" if status=="inserted" else f"duplicate of fact #{fid}",
                    "persistence":{"mode":"database"},"protocol_version":1})
    return {"status":"batch","results":out} if batch else out[0]


async def _retry(cur: Cursor, args: Obj, source: str, config: Obj) -> Obj:
    try:
        jid = int(args["id"])
    except (KeyError,TypeError,ValueError,OverflowError):
        raise ToolError("invalid_params") from None
    await cur.execute("""SELECT id,status,type,dedupe_key,payload FROM jobs WHERE id=%s FOR UPDATE""", (jid,))
    job = await cur.fetchone()
    if not job:
        raise ToolError("not_found")
    owner = job["payload"].get("source_id")
    if owner is None and job["type"] == "git_commit":
        owner = job["dedupe_key"]
    if owner is None and job["type"] in {"embed_chunks","extract_facts"} and job["dedupe_key"].isdigit():
        await cur.execute("SELECT source_id FROM pages WHERE id=%s", (int(job["dedupe_key"]),))
        p = await cur.fetchone()
        owner = p["source_id"] if p else None
    if owner != source:
        raise ToolError("permission_denied")
    if job["status"] != "failed":
        raise ToolError("invalid_params")
    await cur.execute("""UPDATE jobs SET status='queued',attempts=0,run_after=now(),locked_at=NULL,
        locked_by=NULL,finished_at=NULL,last_error=NULL WHERE id=%s AND NOT EXISTS(SELECT 1 FROM jobs
        WHERE type=%s AND dedupe_key=%s AND status='queued')""",(jid,job["type"],job["dedupe_key"]))
    if cur.rowcount != 1:
        raise ToolError("invalid_params","A matching job is already queued.")
    return {"id":jid,"status":"queued"}


async def _finish(conn: Db, paths: list[Path], receipt: Obj, deleted: bool) -> Obj:
    path,tmp = paths
    # Serialize post-commit publish with repair, and never install an older revision.
    async with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
        await cur.execute("""SELECT id,file_synced FROM pages WHERE source_id=%s AND slug=%s AND revision=%s
                             FOR UPDATE""",(receipt["source_id"],receipt["slug"],receipt["revision"]))
        page = await cur.fetchone()
        if not page:
            return receipt
        synced = page["file_synced"]
        if not synced:
            for attempt in range(3):
                try:
                    await asyncio.to_thread(publish_file,path,tmp,deleted)
                    synced = True
                    break
                except OSError:
                    if attempt < 2:
                        await asyncio.sleep(0.05 * (attempt+1))
            if synced:
                await cur.execute("UPDATE pages SET file_synced=true WHERE id=%s", (page["id"],))
        if synced:
            receipt["persistence"]["file_written"] = True
            await cur.execute("UPDATE writes SET receipt=%s WHERE request_id=%s", (Jsonb(receipt),receipt["request_id"]))
    return receipt


GENERATED = re.compile(r"\d{4}-\d{2}-\d{2}-[0-9a-f]{8}")


async def _similar(cur: Cursor, source: str, pid: int, title: str, slug: str) -> list[Obj]:
    """A21 row 3: live pages a new page may duplicate (title trigram >= 0.45, last slug segment >= 0.6)."""
    leaf = slug.rsplit("/",1)[-1]
    leaf = "" if GENERATED.fullmatch(leaf) else leaf  # capture's default slug says nothing about the subject
    await cur.execute("SET LOCAL pg_trgm.similarity_threshold = 0.45")
    await cur.execute("""SELECT slug,title,updated_at,round(greatest(similarity(title,%(t)s),
            CASE WHEN %(l)s<>'' THEN similarity(split_part(slug,'/',-1),%(l)s) ELSE 0 END)::numeric,2)::float AS similarity
        FROM pages WHERE source_id=%(s)s AND deleted_at IS NULL AND id<>%(id)s
          AND (title %% %(t)s OR (%(l)s<>'' AND split_part(slug,'/',-1) %% %(l)s))
          AND (similarity(title,%(t)s)>=0.45 OR (%(l)s<>'' AND similarity(split_part(slug,'/',-1),%(l)s)>=0.6))
        ORDER BY 4 DESC,updated_at DESC,id LIMIT 3""", {"t":title,"l":leaf,"s":source,"id":pid})
    return [{**row,"updated_at":row["updated_at"].isoformat(timespec="milliseconds").replace("+00:00","Z")}
            for row in await cur.fetchall()]


async def write_tool(name: str, args: Obj, principal: Obj, config: Obj, conn: Db) -> Obj:
    source = principal["write_source"]
    if args.get("source_id",source) != source or "write" not in principal["scopes"]:
        raise ToolError("permission_denied")
    if config["server"]["mode"] != "live":
        raise ToolError("read_only_mirror")
    is_page = name not in {"remember","retry_job"}
    key = args.get("request_id")
    if key is None and name == "append_page":
        raise ToolError("invalid_params","append_page requires request_id")
    request = text_arg(key,empty=False) if key is not None else str(uuid4())
    slug = ""
    if is_page:
        value = args.get("slug")
        if name == "capture" and value is None:
            content = text_arg(args.get("content"))
            value = f"inbox/{datetime.now(timezone.utc).date()}-{sha256(content)[:8]}"
        slug = slug_arg(value)
    identity = str(principal.get("auth","token")) + ":" + str(principal.get("client_id") or principal["name"])
    digest = sha256(json.dumps([name,args],sort_keys=True,separators=(",",":"),ensure_ascii=True))
    paths: list[Path] = []
    lock = "page/"+source+"/"+slug
    # Session lock spans the commit/rename boundary. The pool supplies an idle autocommit connection.
    if is_page:
        await conn.execute("SELECT pg_advisory_lock(hashtextextended(%s,0))", (lock,))
    committed = False
    try:
        async with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
            if key is not None:
                await cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,1))", ("request/"+request,))
                await cur.execute("SELECT * FROM writes WHERE request_id=%s", (request,))
                old = await cur.fetchone()
                if old:
                    if old["principal"] != identity or old["source_id"] != source:
                        raise ToolError("permission_denied")
                    if old["args_sha256"] != digest or old["op"] != name:
                        raise ToolError("invalid_params","request_id reused with different arguments")
                    return {**old["receipt"],"replayed":True}
            if name == "remember":
                result = await _remember(cur,args,source)
            elif name == "retry_job":
                result = await _retry(cur,args,source,config)
            else:
                result = await _page(cur,name,args,config,source,slug,request,paths)
            await cur.execute("""INSERT INTO writes(request_id,op,args_sha256,principal,source_id,slug,revision,receipt)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
                              (request,name,digest,identity,source,slug,result.get("revision"),Jsonb(result)))
        committed = True
        return await _finish(conn,paths,result,name=="delete_page") if paths else result
    finally:
        try:
            if paths and not committed:
                paths[1].unlink(missing_ok=True)
        finally:
            if is_page:
                await conn.execute("SELECT pg_advisory_unlock(hashtextextended(%s,0))", (lock,))
