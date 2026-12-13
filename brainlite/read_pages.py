"""Scoped page lookup, list paging, and byte-exact projections."""
from __future__ import annotations

import re
from datetime import date, datetime, timedelta, timezone
from typing import Any, LiteralString

from psycopg import AsyncCursor, sql

from .errors import ToolError
from .markdown import normalize_slug, views

Row = dict[str, Any]
Cursor = AsyncCursor[Row]
MAX_BYTES = 8 * 1024 * 1024


def stamp(value: datetime, *, micros: bool = False) -> str:
    return value.astimezone(timezone.utc).isoformat(
        timespec="microseconds" if micros else "milliseconds").replace("+00:00", "Z")


def timestamp(raw: str, *, relative: bool = False) -> datetime:
    if relative and (m := re.fullmatch(r"(\d+) (hours?|days?) ago", raw, re.I)):
        hours = int(m[1]) * (24 if m[2].lower().startswith("day") else 1)
        return datetime.now(timezone.utc) - timedelta(hours=hours)
    value = datetime.fromisoformat(raw)
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def number(raw: Any, low: int, high: int | None = None) -> int:
    if type(raw) is not int or raw < low:
        raise ToolError("invalid_params")
    return min(raw, high) if high is not None else raw


def escaped(term: str) -> str:
    return term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def slug_arg(args: Row) -> str:
    value = args.get("slug")
    if not isinstance(value, str):
        raise ToolError("invalid_params")
    try:
        return normalize_slug(value)
    except (UnicodeError, ValueError):
        raise ToolError("slug_invalid") from None


async def lookup(cur: Cursor, slug: str, sources: list[str], *, full: bool = False,
                 deleted: bool = False, aliases: bool = False) -> Row | None:
    fields = sql.SQL("""p.id,p.source_id,p.slug,p.type,p.title,p.content,p.content_bytes,
        p.content_sha256 AS content_hash,p.frontmatter,p.tags,p.revision,p.readonly,
        p.created_at,p.updated_at,p.deleted_at""") if full else sql.SQL("p.id,p.source_id,p.slug")
    live = sql.SQL("") if deleted else sql.SQL("AND p.deleted_at IS NULL")
    exact = sql.SQL("""SELECT {} FROM pages p WHERE p.source_id=ANY(%s) AND p.slug=%s {}
                       ORDER BY array_position(%s::text[],p.source_id) LIMIT 1""")
    await cur.execute(exact.format(fields, live), (sources, slug, sources))
    page = await cur.fetchone()
    if page or not aliases:
        return page
    fallback = sql.SQL("""SELECT {} FROM aliases a JOIN pages p ON p.id=a.page_id AND p.source_id=a.source_id
                          WHERE a.source_id=ANY(%s) AND a.alias_norm=%s {}
                          ORDER BY array_position(%s::text[],a.source_id) LIMIT 1""")
    await cur.execute(fallback.format(fields, live), (sources, slug, sources))
    return await cur.fetchone()


def byte_window(raw: bytes, start: int, length: int) -> tuple[str, str | None]:
    """Page at line ends; on an oversized single line split at a UTF-8 boundary."""
    if start > len(raw) or (start < len(raw) and raw[start] & 0xC0 == 0x80):
        raise ToolError("invalid_params", "Offset must be a UTF-8 character boundary.")
    end = min(start + length, len(raw))
    if end < len(raw):
        newline = raw.rfind(b"\n", start, end)
        if newline >= start:
            end = newline + 1
        else:
            while end > start and raw[end] & 0xC0 == 0x80:
                end -= 1
            if end == start:
                raise ToolError("invalid_params", "The window must fit one UTF-8 character.")
    return raw[start:end].decode("utf-8"), str(end) if end < len(raw) else None


def section_view(content: str, title: str) -> tuple[list[str], str]:
    levels: list[tuple[int,str]] = []
    fence = ""
    start: int | None = None
    path: list[str] = []
    level = 0
    offset = 0
    lines = content.splitlines(keepends=True)
    in_frontmatter = bool(lines and lines[0].rstrip("\r\n") == "---"
                          and any(line.rstrip("\r\n") == "---" for line in lines[1:]))
    for i, line in enumerate(lines):
        line_start = offset
        offset += len(line)
        if in_frontmatter:
            if i and line.rstrip("\r\n") == "---":
                in_frontmatter = False
            continue
        marker = line[:3]
        if marker in ("\x60\x60\x60", "~~~"):
            if not fence or marker == fence:
                fence = "" if fence else marker
            continue
        heading = None if fence else re.match(r"^(#{1,6}) (.+?)\s*$", line)
        if heading is None:
            continue
        depth, text = len(heading[1]), heading[2].strip()
        if start is not None and depth <= level:
            return path, content[start:line_start]
        while levels and levels[-1][0] >= depth:
            levels.pop()
        levels.append((depth,text))
        if start is None and text.casefold() == title.casefold():
            start, level, path = line_start, depth, [t for _,t in levels]
    if start is None:
        raise ToolError("not_found")
    return path, content[start:]


def grep_view(content: str, term: str) -> tuple[int, list[Row]]:
    term = term.casefold()
    if not term:
        raise ToolError("invalid_params")
    matches: list[Row] = []
    total = 0
    start = 0
    lines: list[str] = []
    for index, line in enumerate([*content.splitlines(keepends=True), ""], 1):
        if line.strip():
            if not lines:
                start = index
            lines.append(line)
        elif lines:
            paragraph = "".join(lines).rstrip("\r\n")
            if term in paragraph.casefold():
                total += 1
                if len(matches) < 50:
                    matches.append({"line": start, "text": paragraph})
            lines.clear()
    return total, matches


async def timeline(cur: Cursor, page_id: int, args: Row) -> list[Row]:
    params: list[Any] = [page_id]
    where: sql.Composable = sql.SQL("page_id=%s")
    for key, alias, clause in (("after","since"," AND date >= %s"),("before","until"," AND date <= %s")):
        value = args.get(key) or args.get(alias)
        if value is not None:
            where += sql.SQL(clause)
            params.append(date.fromisoformat(value))
    params.append(number(args.get("limit",50), 1, 500))
    await cur.execute(sql.SQL("""SELECT id,page_id,date,source,summary,detail,created_at FROM timeline_entries
                              WHERE {} ORDER BY date DESC,id DESC LIMIT %s""").format(where), params)
    records = await cur.fetchall()
    for row in records:
        row.update(date=row["date"].isoformat()+"T00:00:00.000Z", created_at=stamp(row["created_at"]))
    return records


async def get_page(cur: Cursor, args: Row, sources: list[str]) -> Row:
    slug = slug_arg(args)
    page = await lookup(cur, slug, sources, full=True, deleted=args.get("include_deleted",False), aliases=True)
    if not page:
        await cur.execute("""SELECT DISTINCT slug,word_similarity(%s,slug) AS rank FROM pages
            WHERE deleted_at IS NULL AND source_id=ANY(%s) AND %s <%% slug
            ORDER BY rank DESC, slug LIMIT 5""", (slug,sources,slug))
        raise ToolError("page_not_found", suggestions=[r["slug"] for r in await cur.fetchall()])
    content = page.pop("content")
    size = {"total_bytes":page.pop("content_bytes"), "total_lines": len(content.splitlines())}
    tags = page["frontmatter"].get("tags")
    if isinstance(tags, list) and all(isinstance(tag, str) for tag in tags):
        page["tags"] = tags
    page["revision"] = str(page["revision"])
    identity = {k:page[k] for k in ("slug","source_id","revision")}
    cap = number(args.get("max_bytes",262144), 1, MAX_BYTES)
    body = args.get("body","auto")
    if body not in {"auto","none","full"}:
        raise ToolError("invalid_params")
    if args.get("bytes") is not None or args.get("cursor") is not None:
        window = args.get("bytes") or {}
        if not isinstance(window,dict):
            raise ToolError("invalid_params")
        cursor = str(args.get("cursor","0"))
        if not cursor.isascii() or not cursor.isdecimal():
            raise ToolError("invalid_params")
        start = number(window.get("offset",int(cursor)),0)
        value, following = byte_window(content.encode(),start,number(window.get("length",cap),1,MAX_BYTES))
        return dict(identity, content=value, next_cursor=following, size=size)
    if args.get("section") is not None:
        path, value = section_view(content,args["section"])
        return dict(identity, heading_path=path, content=value)
    if args.get("grep") is not None:
        count, matches = grep_view(content,args["grep"])
        return dict(identity, total_matches=count,matches=matches)
    if args.get("content_only"):
        return dict(identity,content=content)
    for field in ("created_at","updated_at","deleted_at"):
        if page[field] is not None:
            page[field] = stamp(page[field])
    page.update(chars=0,size=size)
    if body == "none":
        await cur.execute("SELECT count(*) AS total,count(embedding) AS embedded FROM chunks WHERE page_id=%s",
                          (page["id"],))
        page["chunks"] = await cur.fetchone()
    else:
        truth, history = views(content)
        fields = {"compiled_truth":truth, "timeline":history}
        if args.get("include_content"):
            fields["content"] = content
        if body != "full" and size["total_bytes"] > cap:
            _, following = byte_window(content.encode(),0,cap)
            fields = {k:byte_window(v.encode(),0,cap)[0] for k,v in fields.items()}
            page.update(truncated=True,next_cursor=following)
        page.update(fields, chars=sum(map(len,fields.values())))
    if args.get("include_timeline_entries"):
        page["timeline_entries"] = await timeline(cur,page["id"],{"limit":500})
    return page


async def list_pages(cur: Cursor, args: Row, sources: list[str]) -> tuple[list[Row],list[str]]:
    # A scalar equality lets PostgreSQL use the leading source column of the
    # existing indexes for a single grant, including with a prepared plan.
    where: sql.Composable = sql.SQL("source_id=%s" if len(sources) == 1 else "source_id=ANY(%s)")
    params: list[Any] = [sources[0] if len(sources) == 1 else sources]
    if not args.get("include_deleted"):
        where += sql.SQL(" AND deleted_at IS NULL")
    if "slug_prefix" in args:
        where += sql.SQL(" AND slug LIKE %s")
        params.append(escaped(args["slug_prefix"]) + "%")
    if "tag" in args:
        where += sql.SQL(" AND tags @> ARRAY[%s]::text[]")
        params.append(args["tag"])
    if "type" in args:
        where += sql.SQL(" AND type=%s")
        params.append(args["type"])
    if "updated_after" in args:
        where += sql.SQL(" AND updated_at>%s")
        params.append(timestamp(args["updated_after"]))
    orders: dict[str,LiteralString] = {
        "updated_desc":"updated_at DESC,slug,source_id", "updated_asc":"updated_at ASC,slug,source_id",
        "created_desc":"created_at DESC,slug,source_id", "slug":"slug,source_id"}
    order = args.get("sort","updated_desc")
    if order not in orders:
        raise ToolError("invalid_params")
    limit = number(args.get("limit",50),1,1000)
    offset = number(args.get("offset",0),0)
    order_by = sql.SQL(orders[order])
    # Page over narrow index keys first. A deep offset should not require
    # a random heap fetch of title/type for every discarded row.
    await cur.execute(sql.SQL("""
        SELECT p.slug,p.source_id,p.type,p.title,p.updated_at
        FROM (SELECT source_id,slug FROM pages WHERE {}
              ORDER BY {} LIMIT %s OFFSET %s) AS window_keys
        JOIN pages p USING (source_id,slug)
        ORDER BY {}
    """).format(where, order_by, order_by), [*params,limit+1,offset], prepare=False)
    result = await cur.fetchall()
    notes = [f"[brainlite] truncated: next offset={offset+limit}"] if len(result)>limit else []
    for row in result[:limit]:
        value=row["updated_at"]
        row.update(updated_at=stamp(value),updated_at_iso=stamp(value,micros=True))
    return result[:limit],notes
