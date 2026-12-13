"""Write-index regressions in the isolated stage 2 fixture."""
from __future__ import annotations

import asyncio
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest

from brainlite.config import load_config
from brainlite.errors import ToolError
from brainlite.writes import write_tool

CONFIG = Path("/srv/brainlite/stage2-test/brainlite.toml")


def test_reorder_keeps_chunk_vector_and_aliases_follow_content() -> None:
    if not CONFIG.is_file():
        pytest.skip("Requires the private stage 2 live clone")

    async def exercise() -> None:
        cfg = load_config(CONFIG)
        assert cfg["server"]["mode"] == "live"
        assert Path(cfg["storage"]["repos_dir"]).resolve() == CONFIG.parent / "repos"
        key = uuid4().hex
        slug = f"write-index-test/{key}"
        original = "## First\n" + ("first word " * 40) + "\n"
        second = "## Second\n" + ("another word " * 40) + "\n"
        token = dict(name="index-test",client_id="index-test",auth="token",write_source="benchtmp",
                     read_sources=["benchtmp"],scopes=["read","write"])
        async with await psycopg.AsyncConnection.connect(cfg["db"]["dsn"],autocommit=True) as conn:
            assert await (await conn.execute("SELECT current_database()")).fetchone() == ("brainlite_s2test",)
            initial = await write_tool("put_page",{"slug":slug,"content":f"---\naliases: [{key}]\n---\n"+original+second},
                                       token,cfg,conn)
            row = await (await conn.execute("""SELECT c.id FROM chunks c JOIN pages p ON c.page_id=p.id
                WHERE p.source_id='benchtmp' AND p.slug=%s AND c.text=%s""",(slug,original))).fetchone()
            assert row is not None
            cid = row[0]
            vector = "[" + ",".join(["1"] + ["0"] * 1023) + "]"
            await conn.execute("UPDATE chunks SET embedding=%s::vector,embedding_model='bge-m3' WHERE id=%s", (vector,cid))
            args = {"slug":slug,"content":second+original,"expected_revision":initial["revision"],"request_id":key}
            result = await write_tool("put_page",args,token,cfg,conn)
            assert result["chunks"] == 2
            stored = await (await conn.execute("""SELECT ord,embedding=%s::vector FROM chunks WHERE id=%s""",
                                               (vector,cid))).fetchone()
            assert stored == (1,True)
            alias = await (await conn.execute("SELECT 1 FROM aliases WHERE source_id='benchtmp' AND alias_norm=%s",(key,))).fetchone()
            assert alias is None
            # Reusing a known id as a different principal cannot retrieve its receipt.
            with pytest.raises(ToolError) as denied:
                await write_tool("put_page",args,token|{"client_id":"second-test"},cfg,conn)
            assert denied.value.code == "permission_denied"

    asyncio.run(exercise())
