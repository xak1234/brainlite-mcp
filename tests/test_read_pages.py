"""Regression checks for projections that can diverge from stored Markdown."""
import asyncio
from pathlib import Path

import psycopg
import pytest
import yaml

from brainlite.config import load_config
from brainlite.errors import ToolError
from brainlite.read_pages import byte_window, grep_view, section_view
from brainlite.reads import read_tool
from brainlite.search import Search


def test_read_windows_round_trip_utf8_and_crlf() -> None:
    content = "α\nβeta\r\n東京東亰abcdefgh\nlast"
    encoded = content.encode()
    offset = 0
    received = []
    while offset < len(encoded):
        value, following = byte_window(encoded, offset, 7)
        received.append(value)
        offset += len(value.encode())
        assert following == (str(offset) if offset < len(encoded) else None)
    assert "".join(received) == content
    with pytest.raises(ToolError, match="boundary"):
        byte_window(encoded, 1, 5)


def test_section_and_grep_preserve_paragraphs() -> None:
    content = "---\ntitle: test\n---\n\n# Title\n~~~\n## target\n~~~\n## Target\none\nline\n\nline two\n# Next\n"
    assert section_view(content, "TARGET") == (["Title", "Target"], "## Target\none\nline\n\nline two\n")
    total, matches = grep_view("One\r\nLINE\r\n\r\nLine two", "line")
    assert total == 2
    assert matches == [{"line":1, "text":"One\r\nLINE"}, {"line":4, "text":"Line two"}]


def test_imported_get_page_tags_match_checked_out_markdown() -> None:
    async def run() -> None:
        config = load_config()
        principal = {"scopes":["read"], "read_sources":config["sources"]["ids"]}
        search = Search(config)
        try:
            async with await psycopg.AsyncConnection.connect(config["db"]["dsn"],autocommit=True) as db:
                await db.execute("SET default_transaction_read_only=on")
                c = await db.execute("""SELECT source_id,slug FROM pages WHERE deleted_at IS NULL
                    AND jsonb_typeof(frontmatter->'tags')='array' AND cardinality(tags)>=2
                    ORDER BY (to_jsonb(tags)<>frontmatter->'tags') DESC,id LIMIT 8""")
                examples = await c.fetchall()
                assert examples, "The imported-data test requires pages with multiple tags"
                for source, slug in examples:
                    page, _ = await read_tool("get_page",{"slug":slug,"source_id":source,"body":"none"},
                                              principal,config,db,search)
                    path = Path(config["storage"]["repos_dir"])/source/(slug+".md")
                    frontmatter = yaml.safe_load(path.read_bytes().decode().split("---\n",2)[1])
                    assert isinstance(page,dict)
                    assert page["tags"] == frontmatter["tags"] == sorted(frontmatter["tags"])
        finally:
            await search.aclose()
    asyncio.run(run())
