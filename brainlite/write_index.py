"""Derive page metadata and refresh searchable sections, aliases and links."""
from __future__ import annotations

import json
import posixpath
import re
from collections import defaultdict, deque
from datetime import date
from io import StringIO
from pathlib import PurePosixPath
from typing import Any
from urllib.parse import unquote, urlsplit

import yaml
from psycopg import AsyncCursor
from psycopg.types.json import Jsonb

from .errors import ToolError
from .markdown import _body_start, _SENT, chunk_page, normalize_slug

Cursor = AsyncCursor[dict[str, Any]]
TYPE = re.compile(r"[a-z][a-z0-9_-]{0,31}")
BODY_LINKS = ["body", "markdown", "mentions", "wikilink-resolved", "mcp-remote-mention", "frontmatter"]
LINK = re.compile(r"\[\[([^\[\]\n]+)\]\]|(?<!!)\[[^\[\]\n]*\]\(([^()\n]+)\)")


def text_arg(value: Any, *, empty: bool = True) -> str:
    if not isinstance(value, str) or "\0" in value or (not empty and not value):
        raise ToolError("invalid_params")
    try:
        size = len(value.encode("utf-8"))
    except UnicodeError:
        raise ToolError("invalid_params") from None
    if size > 8 * 1024 * 1024:
        raise ToolError("payload_too_large")
    return value


def front(content: str) -> tuple[dict[str, Any], str, bool]:
    start = _body_start(content)
    if not start:
        return {}, content, False
    header = content[:start].splitlines()[1:-1]
    try:
        raw = yaml.safe_load("\n".join(header))
        if not isinstance(raw, dict):
            raise ValueError
        # Reject cyclic YAML and cap alias expansion at the page size limit.
        def temporal(v: Any) -> str:
            if not isinstance(v, date):
                raise ValueError
            return v.isoformat()
        out = StringIO()
        for part in json.JSONEncoder(default=temporal, allow_nan=False, ensure_ascii=False).iterencode(raw):
            if "\0" in part or out.tell() + len(part) > 8 * 1024 * 1024:
                raise ValueError
            out.write(part)
        mapped = json.loads(out.getvalue())
        def valid(v: Any) -> bool:
            if isinstance(v, str):
                v.encode("utf-8")
                return "\0" not in v
            if isinstance(v, dict):
                return all(valid(k) and valid(q) for k, q in v.items())
            return not isinstance(v, list) or all(valid(q) for q in v)
        if not valid(mapped):
            raise ValueError
        return mapped, content[start:], False
    except (yaml.YAMLError, ValueError, TypeError, RecursionError, OverflowError):
        return {}, content[start:], True


def str_list(fm: dict[str, Any], key: str) -> list[str]:
    value = fm.get(key)
    return value if isinstance(value, list) and all(isinstance(v, str) for v in value) else []


def fields(content: str, slug: str) -> tuple[dict[str, Any], str, str, str, bool]:
    fm, body, warning = front(content)
    title = fm.get("title")
    if not isinstance(title, str):
        heading = re.search(r"(?m)^# ([^\r\n]*)", body)
        first = re.search(r"(?m)^[^\S\n]*([^\s][^\r\n]*)", body)
        title = heading[1].strip() if heading else (first[1].lstrip("#").strip()[:80] if first else slug.rsplit("/", 1)[-1])
    kind = fm.get("type")
    return fm, body, title, kind if isinstance(kind, str) and TYPE.fullmatch(kind) else "note", warning


def capture_text(content: str, kind: Any, captured_at: str) -> tuple[str, bool]:
    fm, body, warning = front(content)
    # The title is determined from body text, independent of YAML formatting.
    first = next((line.strip() for line in body.splitlines() if line.strip() and line.strip() != "---"), "")
    title = first.lstrip("# ").strip() or "Capture"
    title = title if len(title) <= 80 else title[:79] + "\u2026"
    if not _body_start(content) and not re.match(r"#{1,6} ", body.lstrip()):
        body = "# " + title + "\n\n" + body
    fm["type"] = kind or fm.get("type") or "note"
    fm["title"] = fm.get("title") or title
    fm.setdefault("captured_via", "capture-mcp")
    fm.setdefault("captured_at", captured_at)
    header = yaml.safe_dump(fm, sort_keys=False, allow_unicode=True, default_flow_style=False, width=1000)
    return "---\n" + header + "---\n\n" + body.strip("\r\n") + "\n", warning


def append_text(content: str, addition: str, region: str, separator: str) -> tuple[str, str]:
    if region not in ("auto", "truth", "timeline") or separator not in ("auto", "none"):
        raise ToolError("invalid_params")
    marker = _SENT.search(content, _body_start(content))
    if marker is None and region == "timeline":
        content += "\n\n<!-- timeline -->\n"
    pos = marker.start() if marker and region != "timeline" else len(content)
    left, right = content[:pos], content[pos:]
    if separator == "auto":
        joined = left.rstrip("\r\n") + "\n\n" + addition.rstrip("\r\n") + "\n" + right
    else:
        joined = left + addition + right
    return joined, "truth" if region == "auto" else region


def link_rows(body: str, source: str, slug: str) -> tuple[list[dict[str, Any]], int]:
    links: dict[tuple[str, str, bool], dict[str, Any]] = {}
    fence = ""
    dropped = 0
    for line in body.splitlines():
        if line.startswith(("\x60\x60\x60", "~~~")):
            if not fence:
                fence = line[:3]
            elif line.startswith(fence):
                fence = ""
            continue
        if fence or "[" not in line:
            continue
        for match in LINK.finditer(line):
            target_source, explicit = source, False
            if match[1]:
                raw = match[1].split("|", 1)[0].split("#", 1)[0].strip()
                if ":" in raw:
                    target_source, raw = raw.split(":", 1)
                    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,31}", target_source):
                        continue
                    explicit = True
            else:
                raw = match[2].strip()
                try:
                    uri = urlsplit(raw)
                except ValueError:
                    continue
                if uri.scheme or uri.netloc or not uri.path or uri.path.startswith("/"):
                    continue
                raw = posixpath.normpath(posixpath.join(str(PurePosixPath(slug).parent), unquote(uri.path)))
            try:
                key = target_source, normalize_slug(raw), explicit
            except (ValueError, UnicodeError):
                continue
            if key in links:
                continue
            if len(links) == 2000:
                dropped += 1
                continue
            links[key] = dict(src=key[0], slug=key[1], explicit=explicit, context=line[:300])
    return list(links.values()), dropped


async def index_links(cur: Cursor, pid: int, source: str, slug: str, body: str,
                      aliases: list[str]) -> tuple[int, int]:
    await cur.execute("DELETE FROM links WHERE from_page_id=%s AND link_source=ANY(%s)", (pid, BODY_LINKS))
    rows, dropped = link_rows(body, source, slug)
    if rows:
        await cur.execute("""
            INSERT INTO links(from_page_id,to_source_id,to_slug,to_page_id,link_source,context)
            SELECT %s,coalesce(hit.source_id,k.src),k.slug,hit.id,'body',k.context
            FROM jsonb_to_recordset(%s) AS k(src text, slug text, explicit boolean, context text)
            LEFT JOIN LATERAL (
              SELECT p.source_id,p.id FROM (
                SELECT source_id,id,count(*) OVER () AS n FROM pages
                WHERE slug=k.slug AND deleted_at IS NULL AND (NOT k.explicit OR source_id=k.src)
              ) p WHERE p.source_id=k.src OR p.n=1
              ORDER BY (p.source_id=k.src) DESC LIMIT 1
            ) hit ON true ON CONFLICT DO NOTHING""", (pid, Jsonb(rows)))
    await cur.execute("DELETE FROM aliases WHERE page_id=%s", (pid,))
    if aliases:
        await cur.execute("""INSERT INTO aliases(source_id,alias_norm,page_id)
             SELECT DISTINCT %s,lower(trim(a)),%s FROM unnest(%s::text[]) a
             WHERE trim(a)<>'' ON CONFLICT DO NOTHING""", (source, pid, aliases))
    await cur.execute("SELECT count(*) AS n FROM links WHERE from_page_id=%s", (pid,))
    return (await cur.fetchall())[0]["n"], dropped


async def index_chunks(cur: Cursor, pid: int, source: str, kind: str, title: str, content: str) -> tuple[int,int,bool]:
    chunks = chunk_page(content, title)
    await cur.execute("""SELECT id,ord,text_sha256,heading,char_start,char_end,page_type,origin,
                         embedding IS NULL AS missing FROM chunks WHERE page_id=%s ORDER BY ord""", (pid,))
    old: dict[str, deque[dict[str, Any]]] = defaultdict(deque)
    for row in await cur.fetchall():
        old[row["text_sha256"]].append(row)
    moves, updates, additions = [], [], []
    missing = False
    for c in chunks:
        if old[c.text_sha256]:
            r = old[c.text_sha256].popleft()
            missing |= r["missing"]
            if r["ord"] != c.ord:
                moves.append(r["id"])
            if (r["ord"],r["heading"],r["char_start"],r["char_end"],r["page_type"],r["origin"]) != (
                    c.ord,c.heading,c.char_start,c.char_end,kind,"brainlite"):
                updates.append((r["id"], c.ord, c.heading, c.char_start, c.char_end))
        else:
            additions.append((c.ord,c.heading,c.char_start,c.char_end,c.text,c.text_sha256))
    removed = [r["id"] for q in old.values() for r in q]
    if removed:
        await cur.execute("DELETE FROM chunks WHERE id=ANY(%s)", (removed,))
    if moves:
        await cur.execute("UPDATE chunks SET ord= -ord-1 WHERE id=ANY(%s)", (moves,))
    if updates:
        await cur.execute("""UPDATE chunks c SET ord=u.ord, heading=u.heading, char_start=u.start_,
            char_end=u.end_,page_type=%s,origin='brainlite' FROM
            unnest(%s::bigint[],%s::int[],%s::text[],%s::int[],%s::int[]) AS u(id,ord,heading,start_,end_)
            WHERE c.id=u.id""", (kind, *[list(t) for t in zip(*updates)]))
    if additions:
        await cur.execute("""INSERT INTO chunks(page_id,source_id,page_type,ord,heading,char_start,char_end,text,text_sha256)
            SELECT %s,%s,%s,u.* FROM unnest(%s::int[],%s::text[],%s::int[],%s::int[],%s::text[],%s::text[]) u""",
                          (pid, source, kind, *[list(t) for t in zip(*additions)]))
    return len(chunks), len(additions), missing or bool(additions)
