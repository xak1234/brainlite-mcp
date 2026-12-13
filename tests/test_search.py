"""Exercise the real SQL on temporary tables and the AI client on a loopback transport."""

import asyncio
import json
import random
import re
import runpy

import httpx2
import psycopg
import pytest
from psycopg import sql

from brainlite.config import load_config
from brainlite.ai import EmbeddingUnavailable, Embeddings, chunk_input
from brainlite.search import FALLBACK_NOTE, Hit, PermissionDenied, Search, _fuse, build_tsqueries, parse_query, read_scope

CONFIG = load_config()
AXIS = [1.0] + [0.0] * 1023


def test_embedding_batch_and_breaker():
    async def run():
        calls = []

        def server(req):
            data = json.loads(req.content)
            calls.append(data["input"])
            assert str(req.url) == CONFIG["ai"]["base_url"] + "/embeddings"
            assert data["model"] == "bge-m3"
            inputs = data["input"]
            if inputs == ["retry"] and calls.count(inputs) == 1:
                return httpx2.Response(503)
            if inputs == ["down"]:
                raise httpx2.ConnectError("closed")
            if inputs == ["bad"]:
                return httpx2.Response(200, json={"data": [{"index": 0, "embedding": [0]}]})
            rows = [{"index": i, "embedding": [i + 1.0] + AXIS[1:]} for i in range(len(inputs))]
            return httpx2.Response(200, json={"model": "bge-m3", "data": rows[::-1]})

        ai = Embeddings(CONFIG, transport=httpx2.MockTransport(server))
        try:
            assert [v[0] for v in await ai.embed_batch(["a", "b"])] == [1.0, 2.0]
            assert await ai.embed_batch(["retry"], attempts=2) == [AXIS]
            with pytest.raises(EmbeddingUnavailable):
                await ai.embed_batch(["bad"])
            with pytest.raises(ValueError):
                await ai.embed_batch(["x"] * 33)
            assert await ai.query("up") == AXIS
            assert await ai.query("up") == AXIS
            assert calls.count(["up"]) == 1
            assert await ai.query("down") is None
            assert await ai.query("not called") is None
            assert ["not called"] not in calls
        finally:
            await ai.aclose()

    asyncio.run(run())
    assert chunk_input("T", "H", "z" * 9000) == "T\nH\n\n" + "z" * 7995


def test_rrf_ties():
    a, b, c = Hit(5, 9, 1), Hit(6, 9, 0), Hit(7, 10, 0)
    ranked = _fuse({"keyword": [a, c], "name": [b, c]}, False)
    assert [r[0] for r in ranked] == [c, b]
    assert ranked[0][1] == 2 / 62


@pytest.mark.parametrize("by_chunk", [False, True], ids=["page", "chunk"])
@pytest.mark.parametrize("lexical_channel", ["keyword", "name"])
def test_fusion_prefers_lexical_hit_at_equal_score(by_chunk, lexical_channel):
    vector_hit = Hit(chunk_id=1, page_id=8, ord=0)
    lexical_hit = Hit(chunk_id=12, page_id=9, ord=4)
    ranked = _fuse({"vector": [vector_hit], lexical_channel: [lexical_hit]}, by_chunk)
    assert ranked == [(lexical_hit, 1 / 61, [lexical_channel]), (vector_hit, 1 / 61, ["vector"])]


def test_fusion_chooses_lexical_chunk_before_page_deduplication():
    vector_hit = Hit(chunk_id=1, page_id=8, ord=0)
    keyword_hit = Hit(chunk_id=12, page_id=8, ord=4)
    name_hit = Hit(chunk_id=10, page_id=9, ord=4)
    channels = {"vector": [vector_hit], "keyword": [keyword_hit], "name": [name_hit]}
    # Both lexical hits have the same score and ord, so the smaller ID wins.
    assert [hit for hit, _, _ in _fuse(channels, True)] == [name_hit, keyword_hit, vector_hit]
    assert [hit for hit, _, _ in _fuse(channels, False)] == [name_hit, keyword_hit]
    # With earlier ord the keyword hit leads despite its larger ID.
    earlier = Hit(chunk_id=12, page_id=8, ord=2)
    assert [hit for hit, _, _ in _fuse({**channels, "keyword": [earlier]}, False)] == [earlier, name_hit]


@pytest.mark.parametrize(("query", "groups"), [
    ("wiki - index", [[("plain", "wiki - index")]]),
    ("walrus (or) axolotl", [[("plain", "walrus (or) axolotl")]]),
    ("-backups", [[("plain", "-backups")]]),
    ("or", [[("plain", "or")]]),
    ("OR", []),
    ('"disk floor" OR "10 GB"', [[("phrase", "disk floor")], [("phrase", "10 GB")]]),
    ('walrus (OR) axolotl', [[("plain", "walrus (OR) axolotl")]]),
    ('"inside OR phrase"', [[("phrase", "inside OR phrase")]]),
    ('a "b', [[("plain", 'a "b')]]),
])
def test_parse_query(query, groups):
    assert parse_query(query) == groups


def test_composed_query_against_reference_and_random_operator_bounds():
    # The architect's corpus and seed are part of the host's versioned design.
    reference = runpy.run_path("/srv/brainlite/docs/verify/keyword_query_fuzz.py")
    rng = random.Random(20261124)
    examples = ["".join(rng.choice(reference["ATOMS"]) for _ in range(rng.randint(1, 9))) for _ in range(2000)]

    async def run():
        async with await psycopg.AsyncConnection.connect(CONFIG["db"]["dsn"]) as db, db.cursor() as cur:
            await cur.execute("SET TRANSACTION READ ONLY")
            await cur.execute("SET LOCAL client_min_messages = error")
            for query, expected in reference["FIXED"].items():
                _, simple = await build_tsqueries(cur, query)
                assert simple == expected, query
            for query in examples:
                allowed = len(re.findall(r"(?<!\S)OR(?!\S)", re.sub(r'"[^"]*"', '""', query)))
                groups = reference["parse_query"](query)
                assert parse_query(query) == groups
                expr, texts = reference["tsquery_sql"](groups)
                built_pair = await build_tsqueries(cur, query)
                for cfg, built in zip(("english", "simple"), built_pair, strict=True):
                    await cur.execute(sql.SQL("SELECT ({})::text").format(expr),
                                      [value for text in texts for value in (cfg, text)])
                    assert await cur.fetchone() == (built,), (cfg, query)
                    operators = re.sub(r"'(?:[^']|'')*'", "", built)
                    assert "!" not in operators and operators.count("|") <= allowed, (query, built)
    asyncio.run(run())


@pytest.mark.parametrize(("single", "multiple"), [
    ("crypt", None), (None, ["default", "crypt"]), ("default", ["crypt"]),
    ("crypt", ["default"]), ("__all__", ["crypt"]), (None, ["__all__"]),
])
def test_foreign_source_denied(single, multiple):
    with pytest.raises(PermissionDenied, match="^permission_denied$"):
        read_scope(["default"], single, multiple)


def test_read_source_intersections():
    assert read_scope([], "__all__", None) == []
    assert read_scope(["default", "crypt"], None, []) == []
    assert read_scope(["default", "crypt"], "__all__", ["crypt", "crypt"]) == ["crypt"]
    assert read_scope(["default", "crypt"], "default", ["crypt"]) == []
    assert read_scope(["crypt", "default"], "__all__", None) == ["crypt", "default"]


async def create_search_tables(db):
    await db.execute("""
        CREATE TEMP TABLE pages AS SELECT id,source_id,slug,title,type,updated_at,
            deleted_at,name_tsv,frontmatter FROM public.pages WITH NO DATA;
        CREATE TEMP TABLE chunks AS SELECT id,page_id,source_id,page_type,ord,text,heading,
            tsv,embedding FROM public.chunks WITH NO DATA;
        CREATE TEMP TABLE aliases AS SELECT source_id,page_id,alias_norm
            FROM public.aliases WITH NO DATA;
    """)


def test_search_sql():
    async def run():
        seen = []

        def server(req):
            seen.append(json.loads(req.content)["input"])
            if seen[-1] == ["unavailable"]:
                return httpx2.Response(503)
            return httpx2.Response(200, json={"data": [{"index": 0, "embedding": AXIS}]})

        engine = Search(CONFIG, transport=httpx2.MockTransport(server))
        try:
            async with await psycopg.AsyncConnection.connect(CONFIG["db"]["dsn"], autocommit=True) as db:
                await create_search_tables(db)
                await db.execute("""
                    INSERT INTO pages SELECT i, CASE WHEN i<=149 THEN 'default' ELSE 'crypt' END,
                        'topic/'||i, 'title '||i, CASE WHEN i=1 THEN 'project' ELSE 'note' END,
                        now(), NULL, to_tsvector('simple','title '||i) FROM generate_series(1,150) i
                """)
                await db.execute("""
                    INSERT INTO chunks SELECT id, id, source_id, type, 0,
                        repeat('z', 100)||' token and result', 'heading',
                        to_tsvector('english','token and result'), %s::vector FROM pages
                """, (json.dumps(AXIS),))
                await db.execute("INSERT INTO aliases VALUES ('default',1,'nickname')")
                rows, note = await engine.search(db, "nickname", match="keyword")
                assert (rows[0]["slug"], rows[0]["matched"], note) == ("topic/1", ["exact", "name"], None)
                rows, note = await engine.search(db, "token", match="keyword", types=["project"])
                assert [(r["slug"], r["mode"]) for r in rows] == [("topic/1", "keyword")]
                assert seen == []
                rows, _ = await engine.search(db, "token", match="keyword", snippet_chars=50, token_budget=0)
                assert rows[0]["chunk_text"] == ("z" * 39 + " token and ") and len(rows) == 1
                assert rows[0]["truncated"] is True
                observed: list[int] = []
                for offset in range(0, 200, 25):
                    rows, _ = await engine.search(db, "token", match="keyword", offset=offset,
                                                  source_id="__all__", limit=25)
                    observed.extend(row["chunk_id"] for row in rows)
                assert len(observed) == len(set(observed)) == 150
                rows, note = await engine.search(db, "other", source_id="crypt")
                assert note is None and rows[0]["matched"] == ["vector"]
                assert rows[0]["mode"] == "hybrid" and rows[0]["slug"] == "topic/150"
                # No selector, __all__, and a named selector across A/B/C and the keyword tail.
                grants = ["default"]
                for selector in [None, "__all__"]:
                    rows, _ = await engine.search(db, "token", read_sources=grants, source_id=selector,
                                                  match="keyword", offset=148, limit=5)
                    assert [r["source_id"] for r in rows] == ["default"]
                    rows, _ = await engine.search(db, "other", read_sources=["crypt"], source_id=selector)
                    assert [r["source_id"] for r in rows] == ["crypt"]
                    rows, _ = await engine.search(db, "nickname", match="keyword",
                                                  read_sources=["crypt"], source_id=selector)
                    assert rows == []
                    rows, _ = await engine.search(db, "title", match="keyword", limit=50,
                                                  read_sources=["crypt"], source_id=selector)
                    assert [r["source_id"] for r in rows] == ["crypt"]
                for match in ["hybrid", "keyword"]:
                    with pytest.raises(PermissionDenied):
                        await engine.search(db, "must not embed", match=match, read_sources=grants,
                                            source_id="__all__", source_ids=["default", "crypt"])
                    assert await engine.search(db, "no grants", match=match, read_sources=[],
                                               source_id="__all__") == ([], None)
                assert seen == [["other"]]
                rows, note = await engine.search(db, "OR", source_id="crypt")
                assert seen[-1] == ["OR"] and note is None
                assert rows and all(r["matched"] == ["vector"] for r in rows)
                rows, note = await engine.search(db, "unavailable", source_id="__all__")
                assert rows == [] and note == FALLBACK_NOTE
                rows, note = await engine.search(db, "token", source_id="crypt")
                assert rows[0]["mode"] == "keyword-only" and note == FALLBACK_NOTE
                rows, _ = await engine.search(db, "token", read_sources=["crypt"], source_id="__all__")
                assert [(r["source_id"], r["mode"]) for r in rows] == [("crypt", "keyword-only")]
                assert len(seen) == 3
                # Query syntax: a leading hyphen and a lowercase "or" are plain text; OR still works.
                rows, _ = await engine.search(db, "token -result", match="keyword", limit=5)
                assert len(rows) == 5
                assert await engine.search(db, "token or missingword", match="keyword") == ([], None)
                rows, _ = await engine.search(db, "token OR missingword", match="keyword", limit=5)
                assert len(rows) == 5
                # Exact first: a whole-query match on title or slug leads, once, in both units.
                for unit in ["page", "chunk"]:
                    rows, _ = await engine.search(db, " TITLE 7 ", match="keyword", return_unit=unit)
                    assert (rows[0]["slug"], rows[0]["matched"], rows[0]["score"]) == (
                        "topic/7", ["exact", "name"], 1.0)
                    assert [r["slug"] for r in rows].count("topic/7") == 1
                    rows, _ = await engine.search(db, "topic/9", match="keyword", limit=50, return_unit=unit)
                    assert (rows[0]["slug"], rows[0]["matched"][0]) == ("topic/9", "exact")
                    assert [r["slug"] for r in rows].count("topic/9") == 1 and len(rows) > 1
                rows, _ = await engine.search(db, "topic/9", match="keyword", offset=1, limit=50)
                assert "topic/9" not in [r["slug"] for r in rows]
                # The type filter and the source boundary apply to the exact match too.
                for type_filter, read_grant in ((["project"], None), (None, ["crypt"])):
                    rows, _ = await engine.search(db, "title 7", match="keyword",
                                                  types=type_filter, read_sources=read_grant)
                    assert all(r["slug"] != "topic/7" and "exact" not in r["matched"] for r in rows)
                assert len(seen) == 3
        finally:
            await engine.aclose()

    asyncio.run(run())


def test_keyword_syntax_and_empty_channel_execution():
    async def run():
        statements = []

        class RecordingCursor(psycopg.AsyncCursor):
            async def execute(self, query, params=None, **kwargs):
                statement = query if isinstance(query, str) else query.as_string(self.connection)
                statements.append(" ".join(statement.lower().split()))
                return await super().execute(query, params, **kwargs)

        engine = Search(CONFIG)
        try:
            async with await psycopg.AsyncConnection.connect(
                CONFIG["db"]["dsn"], autocommit=True, cursor_factory=RecordingCursor,
            ) as db:
                await create_search_tables(db)
                titles = ["order form", "binder", "reference — guide", "animals", "solo", "solo",
                          "notes", "notes", "notes", "notes"]
                content = ["ordinary", "wiki index verify backups nightly trusted or reviewed", "ordinary",
                           "walrus observes axolotl", "walrus", "axolotl", "disk floor maintenance",
                           "10 GB free", "floor beneath the disk", "10 enormous GB"]
                await db.execute("""INSERT INTO pages
                    SELECT i,'default','item/'||i,title,'note',now(),NULL,to_tsvector('simple',title)
                    FROM unnest(%s::text[]) WITH ORDINALITY AS t(title,i)""", (titles,))
                await db.execute("""INSERT INTO chunks SELECT i,i,'default','note',0,body,'',
                    to_tsvector('english',body),NULL FROM unnest(%s::text[]) WITH ORDINALITY AS t(body,i)""", (content,))
                for query, slug in [("wiki - index", "item/2"), ("trusted or reviewed", "item/2"),
                                    ("verify -backups nightly", "item/2"), ('wiki "index', "item/2"),
                                    ("reference — guide", "item/3")]:
                    rows, _ = await engine.search(db, query, match="keyword")
                    assert rows[0]["slug"] == slug, query

                for query in ("walrus (or) axolotl", "walrus (-axolotl)"):
                    rows, _ = await engine.search(db, query, match="keyword")
                    assert [r["slug"] for r in rows] == ["item/4"]
                rows, _ = await engine.search(db, '"disk floor" OR "10 GB"', match="keyword")
                assert {r["slug"] for r in rows} == {"item/7", "item/8"}

                for query in ("OR", "---", '"'):
                    for offset in (0, 65):
                        statements.clear()
                        assert await engine.search(db, query, match="keyword", offset=offset) == ([], None)
                        exact = [s for s in statements if "lower(left(title" in s]
                        assert len(exact) == 1
                        # Exact title/slug/alias is independent of the skipped lexical candidates.
                        other = [s for s in statements if s != exact[0]]
                        assert not any(re.search(r"\b(?:pages|chunks|aliases|word_similarity)\b", s)
                                       for s in other), query

                await db.execute("INSERT INTO aliases VALUES ('default',1,'---')")
                rows, _ = await engine.search(db, "---", match="keyword")
                assert [(r["slug"], r["matched"]) for r in rows] == [("item/1", ["exact"])]

                # "the" is empty in English but indexes literally in simple. Force name pagination.
                await db.execute("""INSERT INTO pages SELECT i,'default','stop/'||i,
                    'the file '||i,'note',now(),NULL,to_tsvector('simple','the file '||i)
                    FROM generate_series(11,80) i;
                    INSERT INTO chunks SELECT id,id,'default','note',0,'other','',
                    to_tsvector('english','other'),NULL FROM pages WHERE id>=11""")
                statements.clear()
                rows, _ = await engine.search(db, "the", match="keyword", offset=65, limit=5)
                assert len(rows) == 5 and all(row["matched"] == ["name"] for row in rows)
                assert any("matching_names" in s for s in statements)
                assert not any(re.search(r"\btsv\s*@@", s) for s in statements)
        finally:
            await engine.aclose()

    asyncio.run(run())


def test_shared_exact_title_and_multi_chunk_pagination():
    async def run():
        engine = Search(CONFIG)
        try:
            async with await psycopg.AsyncConnection.connect(CONFIG["db"]["dsn"], autocommit=True) as db:
                await create_search_tables(db)
                await db.execute("""INSERT INTO pages SELECT i,'default','manual/'||i,'tidal compass',
                    'note',now()+i*interval '1 second',NULL,to_tsvector('simple','tidal compass')
                    FROM generate_series(1,12) i;
                    INSERT INTO chunks SELECT id*10+ord,id,'default','note',ord,'tidal compass','',
                    to_tsvector('english','tidal compass'),NULL FROM pages CROSS JOIN generate_series(0,1) ord""")
                for unit, expected_total in (("page", 12), ("chunk", 24)):
                    rows, _ = await engine.search(db, "tidal compass", match="keyword", return_unit=unit, limit=50)
                    assert [r["slug"] for r in rows[:5]] == [f"manual/{i}" for i in range(12, 7, -1)]
                    assert all("exact" in r["matched"] for r in rows[:5])
                    assert all("exact" not in r["matched"] for r in rows[5:])
                    assert len(rows) == len({r["chunk_id"] for r in rows}) == expected_total
                    assert {r["slug"] for r in rows} == {f"manual/{i}" for i in range(1, 13)}
                    rest, _ = await engine.search(db, "tidal compass", match="keyword",
                                                  return_unit=unit, offset=5, limit=50)
                    assert rest == rows[5:]
                    if unit == "chunk":
                        for promoted in rows[:5]:
                            others = [r for r in rest if r["slug"] == promoted["slug"]]
                            assert len(others) == 1 and others[0]["chunk_id"] != promoted["chunk_id"]
                    else:
                        assert {r["slug"] for r in rows[:5]}.isdisjoint(r["slug"] for r in rest)
        finally:
            await engine.aclose()

    asyncio.run(run())
