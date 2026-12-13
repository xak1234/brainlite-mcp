"""Live HTTP writes, the real worker loop and Git using isolated PostgreSQL and loopback HTTP."""
from __future__ import annotations

import asyncio
import hashlib
import json
import secrets
import subprocess
import threading
import time
from collections.abc import Callable
from contextlib import suppress
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from uuid import uuid4

import httpx2
import pytest

from brainlite.ai import Embeddings

from brainlite.config import load_config
from brainlite.setup import initialize_repos
from brainlite.worker import maintenance
from test_auth import CONFIG, instance
from test_security import call


def fixture_vector(text: str) -> list[int]:
    """Every input has a distinct, exactly representable response in our private test endpoint."""
    return list(hashlib.sha256(text.encode()).digest()) + [0] * (1024 - 32)


class ModelHTTP(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: object) -> None:
        pass

    def respond(self, body: object) -> None:
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:
        if self.path != "/v1/models":
            self.send_error(404)
            return
        self.respond({"data": [{"id": "bge-m3"}]})

    def do_POST(self) -> None:
        if self.path != "/v1/embeddings":
            self.send_error(404)
            return
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if data["model"] != "bge-m3" or not 1 <= len(data["input"]) <= 32:
            self.send_error(400)
            return
        self.respond({"model": "bge-m3", "data": [
            {"index": index, "embedding": fixture_vector(text)} for index, text in enumerate(data["input"])
        ]})


def test_live_writes_git_while_ai_down_and_embed_after_recovery(
    record_property: Callable[[str, object], None],
) -> None:
    if not CONFIG.is_file():
        pytest.skip("Requires the disposable auth database from tests/full-suite")

    async def exercise(model: HTTPServer) -> None:
        config = load_config(CONFIG)
        repo_root = Path(config["storage"]["repos_dir"]).resolve()
        assert repo_root == CONFIG.parent / "repos" and config["server"]["mode"] == "live"
        assert config["storage"]["git_batch_seconds"] == 30
        async with instance() as (http, db, _):
            assert db.info.dbname == "brainlite_s2auth" and db.info.user == "brainlite"
            initialize_repos(config)
            source = "claude"
            repo = repo_root / source
            run_id = uuid4().hex
            token = secrets.token_urlsafe(32)
            await db.execute("""INSERT INTO api_tokens(token_hash,name,scopes,write_source,read_sources)
                VALUES(%s,%s,ARRAY['read','write'],%s,%s)""",
                (hashlib.sha256(token.encode()).hexdigest(), run_id, source, [source]))
            refused = asyncio.Event()
            submitted: list[str] = []

            class LocalModel(httpx2.AsyncHTTPTransport):
                async def handle_async_request(self, request: httpx2.Request) -> httpx2.Response:
                    assert str(request.url) in (config["ai"]["base_url"] + "/models", config["ai"]["base_url"] + "/embeddings")
                    request.url = request.url.copy_with(port=model.server_port)
                    if request.method == "POST":
                        submitted.extend(json.loads(request.content)["input"])
                    try:
                        return await super().handle_async_request(request)
                    except httpx2.ConnectError:
                        refused.set()
                        raise

            worker = asyncio.create_task(maintenance(config, endpoint=Embeddings(
                config, transport=LocalModel(trust_env=False, retries=0))))
            serving = None

            async def put(label: str) -> tuple[int, str, bytes, int]:
                marker = await (await db.execute("SELECT coalesce(max(id),0) FROM jobs")).fetchone()
                assert marker
                slug = "worker-test/" + run_id + "/" + label
                raw = ("# Queue " + label + "\r\n\r\n## One\r\n\r\n" + ("Alpine weather report. " * 100)
                       + "\r\n\r\n## Two\r\n\r\n" + ("Harbour forecast. " * 110) + " Ω").encode()
                started = time.monotonic()
                receipt = await call(http, token, "put_page", {
                    "slug": slug, "content": raw.decode(), "request_id": run_id + "-" + label,
                })
                record_property(label + "_write_ack_ms", round(1000 * (time.monotonic() - started), 3))
                assert receipt["persistence"]["file_written"] and receipt["chunks"] >= 2
                assert (repo / (slug + ".md")).read_bytes() == raw
                page = await (await db.execute("SELECT id FROM pages WHERE source_id=%s AND slug=%s",
                                               (source, slug))).fetchone()
                assert page
                return page[0], slug, raw, marker[0]

            async def done(kind: str, pid: int, marker: int, timeout: float) -> float:
                key = source if kind == "git_commit" else str(pid)
                async with asyncio.timeout(timeout):
                    while True:
                        if worker.done():
                            worker.result()
                            pytest.fail("Worker terminated while a job was outstanding")
                        rows = await (await db.execute("""SELECT status,attempts,extract(epoch FROM run_after-created_at),
                            extract(epoch FROM finished_at-created_at) FROM jobs
                            WHERE id>%s AND type=%s AND dedupe_key=%s""", (marker, kind, key))).fetchall()
                        assert len(rows) == 1
                        status, attempts, scheduled, elapsed = rows[0]
                        assert status in ("queued", "running", "done")
                        if status == "done":
                            assert attempts == 1 and elapsed is not None
                            if kind == "git_commit":
                                assert scheduled == 30 and 30 <= elapsed < 150
                            return float(elapsed)
                        await asyncio.sleep(.15)

            async def effects(label: str) -> dict[str, str]:
                receipt = await call(http, token, "get_write_request", {"request_id": run_id + "-" + label})
                assert receipt["state"] == "committed"
                return {item["kind"]: item["state"] for item in receipt["effects"]}

            def check_git(slug: str, raw: bytes) -> None:
                history = subprocess.check_output(["git", "-C", repo, "log", "--format=%H", "--", slug + ".md"],
                                                  timeout=5).splitlines()
                assert len(history) == 1
                blob = subprocess.check_output(["git", "-C", repo, "show", history[0].decode() + ":" + slug + ".md"],
                                               timeout=5)
                assert blob == raw

            async def check_vectors(pid: int) -> None:
                rows = await (await db.execute("""SELECT p.title,c.heading,c.text,c.embedding::text,c.embedding_model,
                    c.embedded_at IS NOT NULL FROM chunks c JOIN pages p ON p.id=c.page_id
                    WHERE c.page_id=%s ORDER BY c.ord""", (pid,))).fetchall()
                assert len(rows) >= 2
                for title, heading, text, stored, model_name, dated in rows:
                    model_input = (title + "\n" + heading + "\n\n" + text)[:8000]
                    assert submitted.count(model_input) == 1
                    assert model_name == "bge-m3" and dated
                    assert json.loads(stored) == fixture_vector(model_input)

            try:
                await asyncio.wait_for(refused.wait(), 8)
                pid, slug, raw, marker = await put("offline")
                elapsed = await done("git_commit", pid, marker, 150)
                record_property("offline_git_seconds", round(elapsed, 3))
                check_git(slug, raw)
                assert await (await db.execute("""SELECT status,attempts FROM jobs WHERE id>%s
                    AND type='embed_chunks' AND dedupe_key=%s""", (marker, str(pid)))).fetchall() == [("queued", 0)]
                count = await (await db.execute("""SELECT count(*) FROM chunks WHERE page_id=%s
                    AND embedding IS NULL""", (pid,))).fetchone()
                assert count and count[0] >= 2 and not submitted
                assert await effects("offline") == {"git": "committed", "embedding": "queued"}

                # The same reserved port now accepts real HTTP. The running worker must recover by itself.
                recovered = time.monotonic()
                model.server_activate()
                serving = threading.Thread(target=model.serve_forever, daemon=True)
                serving.start()
                await done("embed_chunks", pid, marker, 122)  # 60-second probe cadence + one 60-second batch
                await check_vectors(pid)
                assert await effects("offline") == {"git": "committed", "embedding": "committed"}
                record_property("recovery_embedding_seconds", round(time.monotonic() - recovered, 3))

                pid, slug, raw, marker = await put("online")
                elapsed = await done("embed_chunks", pid, marker, 62)
                assert elapsed < 62
                record_property("online_embedding_seconds", round(elapsed, 3))
                await check_vectors(pid)
                elapsed = await done("git_commit", pid, marker, 150)
                record_property("online_git_seconds", round(elapsed, 3))
                check_git(slug, raw)
                assert await effects("online") == {"git": "committed", "embedding": "committed"}
            finally:
                worker.cancel()
                try:
                    with suppress(asyncio.CancelledError):
                        await worker
                finally:
                    if serving is not None:
                        model.shutdown()
                        serving.join(timeout=3)
                    await db.execute("DELETE FROM api_tokens WHERE name=%s", (run_id,))

    with HTTPServer(("127.0.0.1", 0), ModelHTTP, bind_and_activate=False) as endpoint:
        endpoint.server_bind()  # Refuses TCP connects until server_activate().
        asyncio.run(exercise(endpoint))
