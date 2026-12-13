"""DESIGN A21 row 1: one read that rebuilds a subject's state. Deterministic; no AI."""
from __future__ import annotations

import re
from typing import Any

from psycopg import AsyncConnection, sql
from psycopg.rows import dict_row

from .errors import ToolError
from .read_pages import Row, number, stamp
from .search import Search
from .write_index import front

OPEN = re.compile(r"\b(open|todo|to do|next|pending|outstanding|blocked|waiting)\b", re.IGNORECASE)
ITEM = re.compile(r"^\s*(?:[-*+]|\d+[.)])\s+(\S.*)$")
HUBS = ("handover", "overview", "readme", "index")
MARKED = sql.SQL("(frontmatter ? 'superseded_by' OR coalesce(frontmatter->>'status' = 'superseded', false))")
COLUMNS = sql.SQL("id,source_id,slug,title,updated_at,{} AS superseded").format(MARKED)


def open_items(rows: list[Row], cap: int = 20) -> list[Row]:
    """List items under headings that name open work, in page order."""
    found: list[Row] = []
    for row in rows:
        heading = ""
        fence = False
        for line in front(row["content"])[1].splitlines():
            if line.lstrip().startswith(("```", "~~~")):
                fence = not fence
            if fence:
                continue
            if line.startswith("#"):
                heading = line.lstrip("#").strip()
                continue
            item = ITEM.match(line)
            if item and OPEN.search(heading):
                found.append({"slug": row["slug"], "source_id": row["source_id"], "heading": heading,
                              "text": item[1].strip()[:300]})
                if len(found) == cap:
                    return found
    return found


def entry(row: Row) -> Row:
    return {"slug": row["slug"], "source_id": row["source_id"], "title": row["title"],
            "updated_at": stamp(row["updated_at"])}


async def brief(conn: AsyncConnection[Any], search: Search, args: Row, sources: list[str]) -> Row:
    topic = args.get("topic")
    if not isinstance(topic, str) or not 1 <= len(topic.strip()) <= 200:
        raise ToolError("invalid_params")
    days, limit = number(args.get("days", 14), 1, 90), number(args.get("limit", 8), 1, 20)
    prefix = topic.strip().strip("/").lower()
    hits: list[Row] = []
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute("""SELECT 1 FROM pages WHERE deleted_at IS NULL AND source_id=ANY(%s)
            AND (slug=%s OR starts_with(slug,%s)) LIMIT 1""", (sources, prefix, prefix + "/"))
        by_prefix = await cur.fetchone() is not None
    if not by_prefix:
        hits, _ = await search.search(conn, topic, limit=10, match="keyword", snippet_chars=0, read_sources=sources)
    words = [w for w in re.split(r"[^a-z0-9]+", (prefix.rsplit("/", 1)[-1] if by_prefix else topic).lower()) if len(w) >= 3]
    async with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
        await cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        if by_prefix:
            await cur.execute(sql.SQL("""SELECT {} FROM pages WHERE deleted_at IS NULL AND source_id=ANY(%s)
                AND (slug=%s OR starts_with(slug,%s)) ORDER BY updated_at DESC,id LIMIT 500""").format(COLUMNS),
                              (sources, prefix, prefix + "/"))
            pages = await cur.fetchall()
            hub = (next((p for p in pages if p["slug"] == prefix), None)
                   or next((p for p in pages if p["slug"] == prefix + "/handover"), None)
                   or next((p for p in pages if p["slug"].rsplit("/", 1)[-1] in HUBS), None) or pages[0])
        else:
            keys = list(dict.fromkeys((h["source_id"], h["slug"]) for h in hits))
            await cur.execute(sql.SQL("""SELECT {} FROM pages WHERE deleted_at IS NULL
                AND (source_id,slug) IN (SELECT * FROM unnest(%s::text[],%s::text[]))""").format(COLUMNS),
                              ([k[0] for k in keys], [k[1] for k in keys]))
            found = {(p["source_id"], p["slug"]): p for p in await cur.fetchall()}
            pages = sorted(found.values(), key=lambda p: p["updated_at"], reverse=True)
            hub = found.get(keys[0]) if keys else None
        await cur.execute("SELECT now()")
        now = (await cur.fetchone())["now"]
        recent = [p for p in pages if not p["superseded"] and (now - p["updated_at"]).days < days][:limit]
        decisions: list[Row] = []
        if words:
            await cur.execute(sql.SQL("""SELECT {} FROM pages p WHERE deleted_at IS NULL AND source_id=ANY(%s)
                AND starts_with(slug,'decisions/') AND NOT {}
                AND (lower(slug||' '||title) ~ %s OR EXISTS (SELECT 1 FROM chunks c WHERE c.page_id=p.id
                     AND c.tsv @@ plainto_tsquery('english',%s)))
                ORDER BY updated_at DESC,id LIMIT %s""").format(COLUMNS, MARKED),
                              (sources, "|".join(map(re.escape, words)), " ".join(words), limit))
            decisions = await cur.fetchall()
        readers = list(dict.fromkeys(p["id"] for p in ([hub] if hub else []) + recent[:5]))
        await cur.execute("SELECT id,source_id,slug,content FROM pages WHERE id=ANY(%s)", (readers,))
        texts = {row["id"]: row for row in await cur.fetchall()}
    result: Row = {"topic": topic, "mode": "prefix" if by_prefix else "search", "as_of": stamp(now),
                   "hub": None, "open": open_items([texts[i] for i in readers if i in texts]),
                   "recent": [entry(p) for p in recent], "decisions": [entry(p) for p in decisions]}
    if hub:
        body = front(texts[hub["id"]]["content"])[1]
        result["hub"] = {**entry(hub), "superseded": hub["superseded"], "text": body[:6000],
                         "truncated": len(body) > 6000}
    return result
