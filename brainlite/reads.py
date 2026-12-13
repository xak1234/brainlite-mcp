"""Read tool contracts. All lookup predicates use the caller's source grant."""
from __future__ import annotations

from typing import Any

from psycopg import AsyncConnection, sql
from psycopg.rows import dict_row

from .brief import brief
from .errors import ToolError
from .read_pages import Cursor, Row, escaped, get_page, list_pages, lookup, number, slug_arg, stamp, timeline, timestamp
from .search import PermissionDenied, Search, read_scope


async def graph_rows(cur: Cursor, page: Row, grants: list[str], name: str, args: Row) -> list[Row]:
    direction = args.get("direction", "both") if name == "traverse_graph" else (
        "in" if name == "get_backlinks" else "out")
    if direction not in ("in","out","both"):
        raise ToolError("invalid_params")
    limit = 200 if name == "traverse_graph" else number(args.get("limit",500),1,500)
    offset = 0 if name == "traverse_graph" else number(args.get("offset",0),0)
    kind = args.get("type" if name == "get_backlinks" else "link_type")
    kind_clause = sql.SQL(" AND link_type=%s") if kind is not None else sql.SQL("")
    outgoing = sql.SQL("""SELECT f.slug AS from_slug,f.source_id AS from_source_id,l.to_slug,l.to_source_id,
        l.link_type,l.context,l.link_source,(t.id IS NOT NULL) AS resolved
        FROM (SELECT * FROM links WHERE from_page_id=%s {} ORDER BY to_slug,id LIMIT %s OFFSET %s) l
        JOIN pages f ON f.id=l.from_page_id
        LEFT JOIN pages t ON t.id=l.to_page_id AND t.deleted_at IS NULL AND t.source_id=l.to_source_id
        WHERE l.to_source_id=ANY(%s) ORDER BY l.to_slug,l.id""")
    incoming = sql.SQL("""SELECT f.slug AS from_slug,f.source_id AS from_source_id,l.to_slug,l.to_source_id,
        l.link_type,l.context,l.link_source,true AS resolved
        FROM (SELECT * FROM links WHERE to_page_id=%s {} ORDER BY from_page_id DESC,id LIMIT %s OFFSET %s) l
        JOIN pages f ON f.id=l.from_page_id
        WHERE f.deleted_at IS NULL AND f.source_id=ANY(%s) AND l.to_source_id=ANY(%s)
        ORDER BY l.from_page_id DESC,l.id""")
    result: list[Row] = []
    for way, query in (("in",incoming),("out",outgoing)):
        if direction not in (way,"both") or len(result) == limit:
            continue
        params = [page["id"], *([kind] if kind is not None else []), limit-len(result), offset, grants]
        if way == "in":
            params.append(grants)
        await cur.execute(query.format(kind_clause),params)
        for row in await cur.fetchall():
            row.update(origin_slug=None,origin_source_id=None,origin_field=None)
            if name == "get_backlinks":
                row.pop("resolved")
            if name == "traverse_graph":
                row["depth"] = 1
            result.append(row)
    return result


async def write_request(cur: Cursor, args: Row, sources: list[str]) -> Row:
    key = args.get("request_id")
    if not isinstance(key,str) or not key:
        raise ToolError("invalid_params")
    await cur.execute("""SELECT w.request_id,w.revision,w.receipt AS outcome,w.op AS operation,w.source_id,w.slug,
        w.created_at, s.pending_writes,
        EXISTS(SELECT 1 FROM chunks c WHERE c.page_id=p.id AND c.embedding IS NULL) AS missing
        FROM writes w JOIN sources s ON s.id=w.source_id
        LEFT JOIN pages p ON (p.source_id,p.slug)=(w.source_id,w.slug)
        WHERE w.request_id=%s AND w.source_id=ANY(%s)""",(key,sources))
    row = await cur.fetchone()
    if row is None:
        raise ToolError("not_found")
    missing, pending = row.pop("missing"), row.pop("pending_writes")
    row.update(state="committed",retry_after_ms=None,revision=str(row["revision"]) if row["revision"] else None,
               updated_at=stamp(row["created_at"]),created_at=stamp(row["created_at"]),
               effects=[{"kind":"embedding","state":"queued" if missing else "committed"},
                        {"kind":"git","state":"queued" if pending else "committed"}])
    return row


async def recall_facts(cur: Cursor, args: Row, sources: list[str]) -> Row:
    where: sql.Composable = sql.SQL("source_id=ANY(%s)")
    params: list[Any] = [sources]
    if not args.get("include_expired"):
        where += sql.SQL(" AND expired_at IS NULL AND (valid_until IS NULL OR valid_until > now())")
    if "entity" in args:
        where += sql.SQL(" AND entity_slug=%s")
        params.append(args["entity"])
    if "session_id" in args:
        where += sql.SQL(" AND source_session=%s")
        params.append(args["session_id"])
    if "since" in args:
        where += sql.SQL(" AND created_at >= %s")
        params.append(timestamp(args["since"],relative=True))
    if "grep" in args:
        where += sql.SQL(" AND fact ILIKE %s")
        params.append("%"+escaped(args["grep"])+"%")
    ranked = bool(args.get("question"))
    order: sql.Composable = sql.SQL("valid_from DESC,id DESC")
    if ranked:
        order = sql.SQL("""ts_rank(tsv, (SELECT string_agg(quote_literal(term),' | ')::tsquery
            FROM unnest(tsvector_to_array(to_tsvector('english',%s))) AS term)) DESC NULLS LAST, """) + order
        params.append(args["question"])
    params.append(number(args.get("limit",50),1,100))
    await cur.execute(sql.SQL("""SELECT id,id::text AS fact_id,fact,kind,entity_slug,source_id,valid_from,
        valid_until,expired_at,superseded_by,provenance AS source,provenance,source_session,
        source_page_slug,source_turn,source_quote,speaker,extractor_model,confidence,created_at
        FROM facts WHERE {} ORDER BY {} LIMIT %s""").format(where,order),params)
    candidates = await cur.fetchall()
    raw_budget = args.get("budget_tokens")
    budget = number(raw_budget,0) if raw_budget is not None else None
    facts = []
    used = 0
    for fact in candidates:
        length = len(fact["fact"])
        if budget is not None and used+length > budget*4:
            break
        used += length
        for field in ("valid_from","valid_until","expired_at","created_at"):
            if fact[field] is not None:
                fact[field] = stamp(fact[field])
        facts.append(fact)
    return dict(facts=facts,total=len(facts),facts_order="relevance" if ranked else "newest",protocol_version=1,
                results=[],budget_tokens=budget,budget_used=(used+3)//4,dropped_count=len(candidates)-len(facts))


async def read_tool(name: str, args: Row, principal: Row, config: Row,
                    conn: AsyncConnection[Any], search: Search) -> tuple[object, list[str]]:
    if "read" not in principal["scopes"]:
        raise ToolError("permission_denied")
    try:
        grants = principal["read_sources"]
        sources = read_scope(grants,args.get("source_id"),args.get("source_ids"))
        if name == "brief":
            return await brief(conn,search,args,sources),[]
        if name in ("search","query"):
            options = {k:args[k] for k in ("limit","offset","match","types","snippet_chars","return_unit",
                                           "token_budget") if k in args}
            if name == "query":
                options["match"] = "hybrid"
            query = args.get("query")
            if not isinstance(query,str):
                raise ToolError("invalid_params")
            hits,note = await search.search(conn,query,read_sources=sources,**options)
            return hits,[note] if note else []
        async with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            if name == "get_page":
                return await get_page(cur,args,sources),[]
            if name == "list_pages":
                return await list_pages(cur,args,sources)
            if name == "get_write_request":
                return await write_request(cur,args,sources),[]
            if name in ("get_backlinks","get_links","traverse_graph","get_timeline"):
                page = await lookup(cur,slug_arg(args),sources)
                if page is None:
                    return [],[]
                if name == "get_timeline":
                    return await timeline(cur,page["id"],args),[]
                return await graph_rows(cur,page,grants,name,args),[]
            if name != "recall":
                raise ToolError("not_found")
            result = await recall_facts(cur,args,sources)
        if args.get("query"):
            result["results"],note = await search.search(conn,args["query"],read_sources=sources,
                limit=min(number(args.get("limit",50),1,100),10))
            return result,[note] if note else []
        return result,[]
    except ToolError:
        raise
    except PermissionDenied:
        raise ToolError("permission_denied") from None
    except (ValueError,TypeError,OverflowError,AttributeError):
        raise ToolError("invalid_params") from None
