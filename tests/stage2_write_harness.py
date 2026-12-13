"""Private local MCP harness. All mutations target the dedicated live test clone."""

from __future__ import annotations

import hashlib
import itertools
import json
import os
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx2
import psycopg

from brainlite.config import load_config

ROOT = Path("/srv/brainlite/stage2-test")
CONFIG = ROOT / "brainlite.toml"
REPOS = ROOT / "repos"
SOURCE = "benchtmp"
URL = "http://127.0.0.1:13005"
TESTS = Path(__file__).resolve().parent


def digest(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def atomic_json(path: Path, data: object) -> None:
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False, mode="w") as stream:
        json.dump(data, stream, indent=2)
        stream.flush()
        os.fsync(stream.fileno())
        temp = Path(stream.name)
    temp.replace(path)


class Harness:
    def __init__(self) -> None:
        import fcntl

        self.config = load_config(CONFIG)
        config = self.config
        if (
            config["server"]["mode"] != "live"
            or config["server"]["host"] != "127.0.0.1"
            or config["server"]["port"] != 13005
            or Path(config["storage"]["repos_dir"]).resolve() != REPOS
        ):
            raise RuntimeError("Expected the private live write-test clone")
        self.lock = (ROOT / ".write-tests.lock").open("a")
        fcntl.flock(self.lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        self.db: psycopg.Connection[Any] = psycopg.connect(config["db"]["dsn"], autocommit=True)
        identity = self.db.execute("SELECT current_database(),current_user").fetchone()
        if identity != ("brainlite_s2test", "brainlite"):
            raise RuntimeError("Unexpected write-test database")
        self.token = secrets.token_urlsafe(48)
        self.token_hash = digest(self.token.encode())
        self.run_id = uuid4().hex
        self.prefix = f"durability-test/{self.run_id}"
        self.tmpdir = tempfile.TemporaryDirectory(dir=ROOT, prefix="fault-controls-")
        self.control = Path(self.tmpdir.name)
        self.proc: subprocess.Popen[bytes] | None = None
        self.ids = itertools.count(1)
        self.db.execute(
            """INSERT INTO api_tokens(token_hash,name,scopes,write_source,read_sources)
            VALUES (%s,%s,%s,%s,%s)""",
            (self.token_hash, "write-tests-" + self.run_id, ["read", "write"], SOURCE, [SOURCE]),
        )
        self.client = httpx2.Client(
            base_url=URL,
            trust_env=False,
            timeout=30,
            headers={
                "Authorization": "Bearer " + self.token,
                "Accept": "application/json, text/event-stream",
                "MCP-Protocol-Version": "2025-06-18",
            },
        )

    def start(self, faults: bool = False) -> None:
        if self.proc is not None:
            raise RuntimeError("Test server is already owned")
        with socket.socket() as sock:
            if sock.connect_ex(("127.0.0.1", 13005)) == 0:
                raise RuntimeError("Port 13005 is occupied by another process")
        args = (
            [sys.executable, str(TESTS / "stage2_fault_server.py"), str(self.control)]
            if faults
            else [
                sys.executable,
                "-m",
                "uvicorn",
                "brainlite.app:app",
                "--host",
                "127.0.0.1",
                "--port",
                "13005",
                "--no-access-log",
                "--no-proxy-headers",
                "--log-level",
                "warning",
            ]
        )
        env = dict(os.environ, BRAINLITE_CONFIG=str(CONFIG))
        self.proc = subprocess.Popen(
            args,
            env=env,
            cwd=TESTS.parent,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"Isolated test API exited with code {self.proc.returncode}")
            try:
                if self.client.get("/health", timeout=0.5).status_code == 200:
                    return
            except httpx2.TransportError:
                pass
            time.sleep(0.05)
        raise RuntimeError("Isolated test API did not become ready")

    def stop(self, kill: bool = False) -> None:
        if self.proc is not None:
            if self.proc.poll() is None:
                self.proc.send_signal(signal.SIGKILL if kill else signal.SIGTERM)
            self.proc.wait(timeout=15)
            self.proc = None

    def close(self) -> None:
        try:
            self.stop()
        finally:
            self.client.close()
            self.db.execute("DELETE FROM api_tokens WHERE token_hash=%s", (self.token_hash,))
            self.db.close()
            self.tmpdir.cleanup()
            self.lock.close()

    def call_result(self, name: str, **arguments: Any) -> tuple[bool, Any]:
        response = self.client.post(
            "/mcp",
            json={
                "jsonrpc": "2.0",
                "id": next(self.ids),
                "method": "tools/call",
                "params": {"name": name, "arguments": arguments},
            },
        )
        if response.status_code != 200:
            raise RuntimeError(f"{name} returned HTTP {response.status_code}")
        if response.headers.get("content-type", "").startswith("text/event-stream"):
            lines = [line[6:] for line in response.text.splitlines() if line.startswith("data: ")]
            document = json.loads(lines[-1])
        else:
            document = response.json()
        if "result" not in document:
            raise RuntimeError(f"{name} returned JSON-RPC error {document.get('error', {}).get('code')}")
        result = document["result"]
        return not bool(result.get("isError")), json.loads(result["content"][0]["text"])

    def call(self, name: str, **arguments: Any) -> Any:
        success, data = self.call_result(name, **arguments)
        if not success:
            code = data.get("code") if isinstance(data, dict) else "invalid_document"
            raise AssertionError(f"{name} returned tool error {code}")
        return data

    def put(self, slug: str, content: str, **arguments: Any) -> dict[str, Any]:
        return self.call("put_page", slug=slug, content=content, **arguments)

    def assert_bytes(self, slug: str, raw: bytes, revision: str) -> None:
        row = self.db.execute(
            """SELECT content,content_sha256,revision::text,file_synced FROM pages
                            WHERE source_id=%s AND slug=%s AND deleted_at IS NULL""",
            (SOURCE, slug),
        ).fetchone()
        assert row is not None
        expected = digest(raw)
        assert digest(row[0].encode()) == row[1] == expected
        assert row[2] == revision and row[3]
        assert digest((REPOS / SOURCE / (slug + ".md")).read_bytes()) == expected

    def set_fault(self, slug: str, mode: str) -> None:
        self.clear_fault()
        atomic_json(self.control / "command.json", {"slug": slug, "mode": mode})

    def clear_fault(self) -> None:
        for name in ("command.json", "attempts", "reached"):
            (self.control / name).unlink(missing_ok=True)

    def await_barrier(self) -> None:
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline:
            if (self.control / "reached").exists():
                return
            time.sleep(0.005)
        raise RuntimeError("Write did not reach the selected persistence phase")
