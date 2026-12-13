"""Read-only ranked search over page names, chunk text and local query vectors."""

import asyncio
import json
import re
from collections.abc import Sequence
from datetime import timezone
from typing import Any, NamedTuple

from psycopg import AsyncConnection, AsyncCursor, sql
from psycopg.rows import tuple_row

from .ai import Embeddings
from .markdown import normalize_slug

FALLBACK_NOTE = (
    "[brainlite] search mode=keyword-only: embedding endpoint unavailable; "
    "results are keyword and name matches only"
)
Params = dict[str, Any]
Cursor = AsyncCursor[tuple[Any, ...]]
Config = dict[str, Any]


class PermissionDenied(PermissionError):
    code = "permission_denied"


def read_scope(
    read_sources: Sequence[str], source_id: str | None, source_ids: Sequence[str] | None,
) -> list[str]:
    """Resolve both request filters inside the caller's trusted source grant."""
    allowed = list(dict.fromkeys(read_sources))
    if source_ids is not None and isinstance(source_ids, (str, bytes)):
        raise ValueError("source_ids must be a list of source ids")
    requested = list(dict.fromkeys(source_ids)) if source_ids is not None else allowed
    named = source_id is not None and source_id != "__all__"
    if (named and source_id not in allowed) or any(s not in allowed for s in requested):
        raise PermissionDenied(PermissionDenied.code)
    return [s for s in requested if not named or s == source_id]


def _filters(types: Sequence[str] | None, *, page: bool) -> sql.Composed:
    filters = [sql.SQL(" AND source_id = ANY(%(sources)s)")]
    if types is not None:
        filters.append(sql.SQL(" AND type = ANY(%(types)s)") if page else
                       sql.SQL(" AND page_type = ANY(%(types)s)"))
    return sql.SQL("").join(filters)


CHUNK_WORDS = sql.SQL("""
    SELECT c.id, c.page_id, c.ord
    FROM (SELECT %(english)s::tsquery AS q) q,
         LATERAL (SELECT id, page_id, ord, tsv FROM chunks WHERE tsv @@ q.q {}
                  LIMIT 2000) c
    ORDER BY ts_rank_cd(c.tsv, q.q, 32) DESC, c.id LIMIT 60
""")
NAMES = sql.SQL("""
    SELECT id FROM pages WHERE deleted_at IS NULL AND name_tsv @@ %(simple)s::tsquery {}
    ORDER BY ts_rank(name_tsv, %(simple)s::tsquery) DESC, updated_at DESC, id LIMIT 60
""")
ALIASES = sql.SQL("""
    SELECT p.id FROM pages p WHERE p.deleted_at IS NULL {} AND EXISTS (
        SELECT 1 FROM aliases a WHERE a.source_id=p.source_id AND a.page_id=p.id
        AND a.alias_norm=lower(btrim(%(q)s))) ORDER BY p.id LIMIT 60
""")
FUZZY = sql.SQL("""
    SELECT id FROM (SELECT id, slug, title FROM pages WHERE deleted_at IS NULL
         AND (%(q)s <%% slug OR %(q)s <%% title) {} LIMIT 300) p
    ORDER BY greatest(word_similarity(%(q)s, slug), word_similarity(%(q)s, title)) DESC, id LIMIT 60
""")
VECTOR = sql.SQL("""
    SELECT id, page_id, ord, embedding <=> %(v)s::vector AS distance FROM chunks
    WHERE source_id = {} AND embedding IS NOT NULL {}
    ORDER BY embedding <=> %(v)s::vector LIMIT 60
""")
DETAILS = """
    SELECT c.id, p.slug, p.source_id, p.title, p.type, c.heading, c.text, p.updated_at
    FROM chunks c JOIN pages p ON p.id=c.page_id
    WHERE c.id=ANY(%(ids)s) AND p.deleted_at IS NULL
      AND p.source_id=c.source_id AND p.source_id=ANY(%(sources)s)
"""
# A21 row 2: the value of superseded_by, or true for status: superseded, for marked pages only.
SUPERSEDED = """
    SELECT id, coalesce(frontmatter->'superseded_by', to_jsonb(true)) FROM pages
    WHERE id = ANY(%s) AND (frontmatter ? 'superseded_by' OR frontmatter->>'status' = 'superseded')
"""
# A whole-query match on title, slug or alias. Each branch has its own index.
EXACT = sql.SQL("""
    SELECT id, updated_at FROM pages WHERE deleted_at IS NULL {f}
        AND lower(left(title, 200)) = lower(btrim(%(q)s))
    UNION
    SELECT id, updated_at FROM pages WHERE deleted_at IS NULL {f} AND slug = %(slug)s
    UNION
    SELECT p.id, p.updated_at FROM pages p WHERE p.deleted_at IS NULL {f} AND EXISTS (
        SELECT 1 FROM aliases a WHERE a.source_id=p.source_id AND a.page_id=p.id
        AND a.alias_norm=lower(btrim(%(q)s)))
    ORDER BY updated_at DESC, id LIMIT 5
""")


def parse_query(query: str) -> list[list[tuple[str, str]]]:
    """Split balanced phrases and standalone uppercase OR outside phrases."""
    groups: list[list[tuple[str, str]]] = [[]]
    for part in re.split(r'("[^"]*")', query):
        if len(part) >= 2 and part[0] == part[-1] == '"':
            groups[-1].append(("phrase", part[1:-1]))
            continue
        for i, piece in enumerate(re.split(r"(?<!\S)OR(?!\S)", part)):
            if i:
                groups.append([])
            if piece.strip():
                groups[-1].append(("plain", piece))
    return [group for group in groups if group]


async def build_tsqueries(cur: Cursor, query: str) -> tuple[str, str]:
    """Evaluate both dictionaries together. Only the parser supplies query operators."""
    functions = {"plain": sql.SQL("plainto_tsquery(cfg, %s)"), "phrase": sql.SQL("phraseto_tsquery(cfg, %s)")}
    expressions = []
    texts = []
    for group in parse_query(query):
        terms = []
        for kind, text in group:
            terms.append(functions[kind])
            texts.append(text)
        expressions.append(sql.SQL("({})").format(sql.SQL(" && ").join(terms)))
    expr = sql.SQL(" || ").join(expressions) if expressions else sql.SQL("''::tsquery")
    await cur.execute(sql.SQL("""
        SELECT ({})::text FROM (VALUES (1,'english'::regconfig), (2,'simple'::regconfig)) AS configs(ord,cfg)
        ORDER BY ord""").format(expr), texts)
    english, simple = await cur.fetchall()
    return english[0], simple[0]


def _slug(query: str) -> str | None:
    try:
        return normalize_slug(query.strip())
    except ValueError:
        return None


class Hit(NamedTuple):
    chunk_id: int
    page_id: int
    ord: int


def _fuse(channels: dict[str, list[Hit]], by_chunk: bool) -> list[tuple[Hit, float, list[str]]]:
    scores: dict[Hit, float] = {}
    matched: dict[Hit, list[str]] = {}
    for channel, hits in channels.items():
        for rank, hit in enumerate(hits, 1):
            scores[hit] = scores.get(hit, 0.0) + 1 / (60 + rank)
            matched.setdefault(hit, []).append(channel)

    def sort_key(hit: Hit) -> tuple[float, bool, int, int]:
        lexical = "keyword" in matched[hit] or "name" in matched[hit]
        return -scores[hit], not lexical, hit.ord, hit.chunk_id

    seen: set[int] = set()
    ranked = []
    for hit in sorted(scores, key=sort_key):
        if by_chunk or hit.page_id not in seen:
            ranked.append((hit, scores[hit], matched[hit]))
            seen.add(hit.page_id)
    return ranked


def _snippet(text: str, size: int, words: re.Pattern[str] | None) -> tuple[str, bool]:
    if size == 0 or len(text) <= size:
        return text, False
    match = words.search(text) if words else None
    start = max(0, match.start() - 40) if match else 0
    return text[start:start + size], True


class Search:
    def __init__(self, config: Config, *, transport: Any = None):
        self.sources = list(config["sources"]["ids"])
        self.default_read = list(config["sources"]["default_read"])
        if not all(re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,31}", name) for name in self.sources):
            raise ValueError("invalid configured source id")
        self.vector_sql = {
            (source, filtered): VECTOR.format(
                sql.Literal(source), sql.SQL(" AND page_type=ANY(%(types)s)" if filtered else "")
            )
            for source in self.sources for filtered in (True, False)
        }
        self.ef_search = int(config["search"]["ef_search"])
        self.ai = Embeddings(config, transport=transport)

    async def aclose(self) -> None:
        await self.ai.aclose()

    async def _names(self, cur: Cursor, params: Params, filters: sql.Composed) -> tuple[list[Hit], bool, bool]:
        await cur.execute(ALIASES.format(filters), params)
        page_ids = [row[0] for row in await cur.fetchall()]
        await cur.execute(NAMES.format(filters), params)
        page_ids.extend(row[0] for row in await cur.fetchall())
        page_ids = list(dict.fromkeys(page_ids))
        fuzzy = len(page_ids) < 5
        if fuzzy:
            await cur.execute("SET LOCAL pg_trgm.word_similarity_threshold = 0.6")
            await cur.execute(FUZZY.format(filters), params)
            page_ids.extend(row[0] for row in await cur.fetchall())
        page_ids = list(dict.fromkeys(page_ids))
        may_have_more = len(page_ids) >= 60
        page_ids = page_ids[:60]
        await cur.execute(
            "SELECT id,page_id,ord FROM chunks WHERE ord=0 AND page_id=ANY(%s)", (page_ids,)
        )
        by_page = {row[1]: Hit(*row) for row in await cur.fetchall()}
        return [by_page[p] for p in page_ids if p in by_page], fuzzy, may_have_more

    async def _vectors(self, cur: Cursor, params: Params, sources: list[str]) -> list[Hit]:
        await cur.execute("SELECT set_config('hnsw.ef_search', %s, true)", (str(self.ef_search),))
        if params["types"] is not None:
            await cur.execute("SET LOCAL hnsw.iterative_scan = 'relaxed_order'")
        candidates = []
        for source in sources:
            statement = self.vector_sql.get((source, params["types"] is not None))
            if statement is not None:
                await cur.execute(statement, params)
                candidates.extend(await cur.fetchall())
        return [Hit(*row[:3]) for row in sorted(candidates, key=lambda r: (r[3], r[0]))[:60]]

    async def _exact_first(
        self, cur: Cursor, exact: list[int], head: list[tuple[Hit, float, list[str]]], by_chunk: bool,
    ) -> list[tuple[Hit, float, list[str]]]:
        best: dict[int, tuple[Hit, float, list[str]]] = {}
        for entry in head:
            best.setdefault(entry[0].page_id, entry)
        missing = [page for page in exact if page not in best]
        if missing:
            await cur.execute("SELECT id,page_id,ord FROM chunks WHERE ord=0 AND page_id=ANY(%s)", (missing,))
            for row in await cur.fetchall():
                best[row[1]] = (Hit(*row), 0.0, [])
        front = [(best[page][0], 1.0, ["exact", *best[page][2]]) for page in exact if page in best]
        chunks = {entry[0].chunk_id for entry in front}
        pages = {entry[0].page_id for entry in front}
        return front + [entry for entry in head
                        if (entry[0].chunk_id not in chunks if by_chunk else entry[0].page_id not in pages)]

    async def _keyword_tail(
        self, cur: Cursor, params: Params, page_filters: sql.Composed, chunk_filters: sql.Composed,
        fuzzy: bool, by_chunk: bool, head: list[tuple[Hit, float, list[str]]],
        channel_sizes: dict[str, int], offset: int, count: int,
    ) -> list[tuple[Hit, float, list[str]]]:
        # The bounded A/B candidates form the ranked head. Deep keyword requests
        # continue through actual matches, excluding every unit already in that head.
        unit = sql.SQL("id" if by_chunk else "page_id")
        hits: list[sql.Composable] = []
        names_cte: sql.Composable = sql.SQL("")
        if params["english"]:
            hits.append(sql.SQL("""SELECT id, page_id, ord, true AS kw, false AS nm FROM chunks
                WHERE tsv @@ %(english)s::tsquery {}""").format(chunk_filters))
        if params["simple"]:
            fuzzy_clause = sql.SQL(" OR %(q)s <%% slug OR %(q)s <%% title") if fuzzy else sql.SQL("")
            names_cte = sql.SQL("""matching_names AS MATERIALIZED (
                SELECT id FROM pages WHERE deleted_at IS NULL {pages} AND
                    (name_tsv @@ %(simple)s::tsquery {fuzzy})
                UNION
                SELECT id FROM pages p WHERE deleted_at IS NULL {pages} AND EXISTS (
                    SELECT 1 FROM aliases a WHERE a.source_id=p.source_id AND a.page_id=p.id
                    AND a.alias_norm=lower(btrim(%(q)s)))
            ),""").format(pages=page_filters, fuzzy=fuzzy_clause)
            hits.append(sql.SQL("""SELECT c.id,c.page_id,c.ord,false AS kw,true AS nm FROM matching_names p
                JOIN chunks c ON c.page_id=p.id AND c.ord=0"""))
        if not hits:
            return []
        statement = sql.SQL("""
            WITH {names} hits AS ({hits}), candidates AS (
                SELECT id, page_id, ord, bool_or(kw) AS kw, bool_or(nm) AS nm FROM hits
                WHERE {unit} <> ALL(%(seen)s::bigint[]) GROUP BY id,page_id,ord
            ), ranks AS (
                SELECT *, count(*) FILTER (WHERE kw) OVER (ORDER BY id) AS kw_rank,
                          count(*) FILTER (WHERE nm) OVER (ORDER BY id) AS nm_rank FROM candidates
            ), scored AS (
                SELECT *, (CASE WHEN kw THEN 1.0/(60+%(kw_start)s+kw_rank) ELSE 0 END +
                           CASE WHEN nm THEN 1.0/(60+%(nm_start)s+nm_rank) ELSE 0 END) AS score
                FROM ranks
            ), units AS (
                SELECT DISTINCT ON ({unit}) * FROM scored ORDER BY {unit}, score DESC, ord, id
            )
            SELECT id,page_id,ord,kw,nm,score FROM units
            ORDER BY score DESC, ord, id LIMIT %(count)s OFFSET %(tail_offset)s
        """).format(names=names_cte, hits=sql.SQL(" UNION ALL ").join(hits), unit=unit)
        await cur.execute(statement, {
            **params, "seen": [h.chunk_id if by_chunk else h.page_id for h, _, _ in head],
            "count": count, "tail_offset": offset,
            "kw_start": channel_sizes["keyword"], "nm_start": channel_sizes["name"],
        })
        tail = []
        for cid, pid, ordinal, keyword, name, score in await cur.fetchall():
            channels = [s for s, found in (("keyword", keyword), ("name", name)) if found]
            tail.append((Hit(cid, pid, ordinal), float(score), channels))
        return tail

    async def search(
        self, conn: AsyncConnection[Any], query: str, *, limit: int = 20, offset: int = 0,
        match: str = "hybrid", source_id: str | None = None, source_ids: Sequence[str] | None = None,
        types: Sequence[str] | None = None, snippet_chars: int = 300, return_unit: str = "page",
        token_budget: int | None = None, read_sources: Sequence[str] | None = None,
    ) -> tuple[list[dict[str, Any]], str | None]:
        if not isinstance(query, str) or not 1 <= len(query) <= 1000 or "\x00" in query:
            raise ValueError("query must contain 1 to 1000 characters without NUL")
        if match not in ("keyword", "hybrid") or offset < 0 or snippet_chars < 0 or limit < 1:
            raise ValueError("invalid search options")
        if token_budget is not None and token_budget < 0:
            raise ValueError("token budget must be nonnegative")
        limit = min(50, limit)
        grants = self.default_read if read_sources is None else read_sources
        sources = read_scope([s for s in grants if s in self.sources], source_id, source_ids)
        if not sources:
            return [], None
        params: Params = {"q": query, "slug": _slug(query),
                          "sources": sources, "types": None if types is None else list(types)}
        page_filters = _filters(types, page=True)
        chunk_filters = _filters(types, page=False)
        by_chunk = return_unit == "chunk"
        async with conn.transaction(), conn.cursor(row_factory=tuple_row) as cur:
            # Embedding and lexical lookup are independent. All DB work still uses one snapshot.
            embedding = asyncio.create_task(self.ai.query(query)) if match == "hybrid" else None
            try:
                await cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                params["english"], params["simple"] = await build_tsqueries(cur, query)
                channels: dict[str, list[Hit]] = {"keyword": [], "name": []}
                fuzzy = more_names = False
                if params["english"]:
                    await cur.execute(CHUNK_WORDS.format(chunk_filters), params)
                    channels["keyword"] = [Hit(*row) for row in await cur.fetchall()]
                if params["simple"]:
                    channels["name"], fuzzy, more_names = await self._names(cur, params, page_filters)
                await cur.execute(EXACT.format(f=page_filters), params)
                exact = [row[0] for row in await cur.fetchall()]
                vector = await embedding if embedding is not None else None
            except BaseException:
                if embedding is not None:
                    embedding.cancel()
                    await asyncio.gather(embedding, return_exceptions=True)
                raise
            mode = "keyword-only" if match == "hybrid" and vector is None else match
            if vector is not None:
                params["v"] = json.dumps(vector, separators=(",", ":"))
                channels["vector"] = await self._vectors(cur, params, sources)
            head = _fuse(channels, by_chunk)
            if exact:
                head = await self._exact_first(cur, exact, head, by_chunk)
            # A21 row 2: a page its writer marked superseded ranks after every current page.
            superseded = {}
            if head:
                await cur.execute(SUPERSEDED, ([hit.page_id for hit, _, _ in head],))
                superseded = {row[0]: row[1] for row in await cur.fetchall()}
            head = [e for e in head if e[0].page_id not in superseded] + [e for e in head if e[0].page_id in superseded]
            selected = head[offset:offset + limit]
            # A head shorter than 60 is exhaustive unless the other list hit its cap.
            may_have_more = len(channels["keyword"]) == 60 or more_names
            if match == "keyword" and may_have_more and len(selected) < limit:
                selected.extend(await self._keyword_tail(
                    cur, params, page_filters, chunk_filters, fuzzy, by_chunk, head,
                    {key: len(hits) for key, hits in channels.items()},
                    max(0, offset - len(head)), limit - len(selected),
                ))
                if selected:
                    await cur.execute(SUPERSEDED, ([hit.page_id for hit, _, _ in selected],))
                    superseded.update({row[0]: row[1] for row in await cur.fetchall()})
            records = {}
            if selected:
                await cur.execute(DETAILS, {"ids": [hit.chunk_id for hit, _, _ in selected],
                                            "sources": sources})
                records = {row[0]: row for row in await cur.fetchall()}
        terms = re.findall(r"\w+", query)
        words = re.compile("|".join(map(re.escape, terms)), re.IGNORECASE) if terms else None
        rows: list[dict[str, Any]] = []
        chars_used = 0
        for hit, score, matched in selected:
            if hit.chunk_id not in records:
                continue
            cid, slug, source, title, kind, heading, text, updated = records[hit.chunk_id]
            excerpt, truncated = _snippet(text, snippet_chars, words)
            if rows and token_budget is not None and chars_used + len(excerpt) > 4 * token_budget:
                break
            chars_used += len(excerpt)
            rows.append({
                "slug": slug, "source_id": source, "title": title, "type": kind, "chunk_id": cid,
                "heading": heading, "chunk_text": excerpt, "score": round(score, 4),
                "matched": matched, "mode": mode, "truncated": truncated, "superseded_by": superseded.get(hit.page_id),
                "updated_at": updated.astimezone(timezone.utc).isoformat(timespec="milliseconds")
                    .replace("+00:00", "Z"),
            })
        return rows, FALLBACK_NOTE if mode == "keyword-only" else None
