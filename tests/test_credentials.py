"""Exercise the CLI, exclusive files, source grants, and the complete isolated DB dump."""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import stat
import tempfile
from collections.abc import Iterator
import subprocess
from pathlib import Path

import psycopg
import pytest

from brainlite.config import load_config

CONFIG = Path("/srv/brainlite/stage2-auth/brainlite.toml")
CLI = "/srv/brainlite/venv/bin/brainlite"


def _cli(*argv: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [CLI, *argv],
        capture_output=True,
        text=True,
        timeout=15,
        env={**os.environ, "BRAINLITE_CONFIG": str(CONFIG)},
    )


def _db() -> psycopg.Connection:
    cfg = load_config(CONFIG)
    db = psycopg.connect(cfg["db"]["dsn"], autocommit=True)
    if db.execute("SELECT current_database()").fetchone() != ("brainlite_s2auth",):
        db.close()
        pytest.fail("Credential tests require the isolated stage 2 auth database")
    return db


@pytest.fixture
def credential_dir() -> Iterator[Path]:
    with tempfile.TemporaryDirectory(dir=CONFIG.parent, prefix="credential-test-") as folder:
        yield Path(folder)


@pytest.mark.parametrize(
    "family,action,table", [("token", "add", "api_tokens"), ("client", "add-service", "oauth_clients")]
)
def test_cli_credential_output_permissions_and_hash(
    credential_dir: Path, family: str, action: str, table: str
) -> None:
    name = "ops2-" + secrets.token_hex(8)
    second = name + "-again"
    path = credential_dir / "issued"
    with _db() as db:
        try:
            result = _cli(family, action, name, "--out", str(path), "--scopes", "read", "--read-sources", "crypt")
            assert result.returncode == 0
            assert result.stdout.strip() == str(path)
            assert stat.S_IMODE(path.stat().st_mode) == 0o600
            raw = path.read_bytes().rstrip(b"\n")
            assert len(raw) >= 43
            if family == "token":
                assert raw.startswith(b"bl_")
                select = "SELECT token_hash,scopes,read_sources FROM api_tokens WHERE name=%s"
            else:
                select = "SELECT client_secret_hash,scopes,read_sources FROM oauth_clients WHERE client_id=%s"
            row = db.execute(select, (name,)).fetchone()
            if not row or row != (hashlib.sha256(raw).hexdigest(), ["read"], ["crypt"]):
                pytest.fail("Database digest or grants differ from issued credential")
            listed = _cli(family, "list")
            if (
                listed.returncode
                or raw in listed.stdout.encode()
                or raw in (result.stdout + result.stderr).encode()
            ):
                pytest.fail("Credential listing or creation disclosed the secret or failed")
            entries = json.loads(listed.stdout)
            assert any(entry.get("name", entry.get("client_name")) == name for entry in entries)
            denied = _cli(family, action, second, "--out", str(path))
            assert denied.returncode != 0
            assert db.execute(select, (second,)).fetchone() is None
            if path.read_bytes().rstrip(b"\n") != raw:
                pytest.fail("An existing credential file was overwritten")
            bad = _cli(family, "set-sources", name, "ghost")
            assert bad.returncode != 0
            assert _cli(family, "set-sources", name, "claude").returncode == 0
            updated = db.execute(select, (name,)).fetchone()
            assert updated is not None and updated[2] == ["claude"]
            dump = subprocess.run(
                ["pg_dump", "--no-owner", "--no-privileges", "--data-only", "brainlite_s2auth"],
                capture_output=True,
                timeout=30,
            )
            if dump.returncode or raw in dump.stdout:
                pytest.fail("Complete isolated DB dump failed or contains the original credential")
            assert _cli(family, "revoke", name).returncode == 0
            query = (
                "SELECT revoked_at IS NOT NULL FROM api_tokens WHERE name=%s"
                if table == "api_tokens"
                else "SELECT revoked_at IS NOT NULL FROM oauth_clients WHERE client_id=%s"
            )
            assert db.execute(query, (name,)).fetchone() == (True,)
        finally:
            cleanup = (
                "DELETE FROM api_tokens WHERE name=ANY(%s)"
                if table == "api_tokens"
                else "DELETE FROM oauth_clients WHERE client_id=ANY(%s)"
            )
            db.execute(cleanup, ([name, second],))


def test_owner_password_is_hidden_and_other_env_values_survive(credential_dir: Path) -> None:
    import pty
    import selectors
    import sys
    import time
    from argon2 import PasswordHasher

    destination = credential_dir / "test.env"
    other = "OTHER_SETTING=local-fixture"
    destination.write_text(other + "\n")
    destination.chmod(0o600)
    clear = secrets.token_urlsafe(32)
    master, slave = pty.openpty()
    try:
        child = subprocess.Popen(
            [
                sys.executable,
                "-c",
                "from brainlite.credentials import _password;from pathlib import Path;"
                "import sys;_password(Path(sys.argv[1]))",
                str(destination),
            ],
            stdin=slave,
            stdout=slave,
            stderr=slave,
            start_new_session=True,
        )
        try:
            transcript = bytearray()
            with selectors.DefaultSelector() as selector:
                selector.register(master, selectors.EVENT_READ)
                for marker in (b"New brainlite owner password: ", b"Confirm password: "):
                    deadline = time.monotonic() + 8
                    while marker not in transcript:
                        if not selector.select(max(0, deadline - time.monotonic())):
                            pytest.fail("Timed out waiting for the password prompt")
                        transcript.extend(os.read(master, 1024))
                    os.write(master, clear.encode() + b"\n")
                assert child.wait(timeout=8) == 0
                while selector.select(0):
                    transcript.extend(os.read(master, 1024))
            lines = destination.read_text().splitlines()
            if clear.encode() in transcript or any(clear in line for line in lines):
                pytest.fail("A clear owner password reached the terminal or config file")
            assert lines[0] == other
            key, _, value = lines[1].partition("=")
            assert key == "BRAINLITE_OWNER_PASSWORD_HASH" and value.startswith("$argon2id$")
            assert PasswordHasher().verify(value, clear)
            assert stat.S_IMODE(destination.stat().st_mode) == 0o600
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()
    finally:
        os.close(slave)
        os.close(master)


def test_revoke_client_tokens_preserves_registration_and_other_clients() -> None:
    owner, other = ("revoke-" + secrets.token_hex(8) for _ in range(2))
    with _db() as db:
        try:
            for client in (owner, other):
                db.execute("""INSERT INTO oauth_clients(client_id,client_name,kind,scopes,write_source,read_sources)
                    VALUES (%s,%s,'dcr','{read}','default','{default}')""", (client, client))
                for kind in ("access", "refresh"):
                    db.execute("""INSERT INTO oauth_tokens(token_hash,kind,client_id,scopes,family,expires_at)
                        VALUES (%s,%s,%s,'{read}',gen_random_uuid(),now()+interval '1 day')""",
                               (secrets.token_hex(32), kind, client))
            assert _cli("client", "revoke-tokens", "--", owner).returncode == 0
            assert db.execute("SELECT revoked_at FROM oauth_clients WHERE client_id=%s", (owner,)).fetchone() == (None,)
            assert db.execute("SELECT count(*) FROM oauth_tokens WHERE client_id=%s AND revoked_at IS NOT NULL",
                              (owner,)).fetchone() == (2,)
            assert db.execute("SELECT count(*) FROM oauth_tokens WHERE client_id=%s AND revoked_at IS NULL",
                              (other,)).fetchone() == (2,)
            assert _cli("client", "revoke-tokens", "--", "absent-" + owner).returncode != 0
        finally:
            db.execute("DELETE FROM oauth_clients WHERE client_id=ANY(%s)", ([owner, other],))
