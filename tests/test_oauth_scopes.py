"""Exercise connector discovery and consent against the real MCP transport."""
import asyncio
import secrets
from pathlib import Path
from uuid import uuid4

import pytest
from argon2 import PasswordHasher

from brainlite.auth import digest
from test_auth import consent, exchange_fields, instance, mcp_status, register, require
from test_security import call


def test_advertised_oauth_scopes_enable_writes_and_preserve_read_only_access(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    password = secrets.token_urlsafe(32)
    monkeypatch.setenv("BRAINLITE_OWNER_PASSWORD_HASH", PasswordHasher().hash(password))
    (tmp_path / "default").mkdir()

    async def run() -> None:
        async with instance(repos=tmp_path) as (http, db, url):
            discovery = await http.get("/.well-known/oauth-protected-resource/mcp")
            assert discovery.status_code == 200
            metadata = discovery.json()
            assert metadata["resource"] == url + "/mcp"
            assert metadata["scopes_supported"] == ["read", "write"]
            client = await register(http)
            client_id = client["client_id"]
            scope = " ".join(metadata["scopes_supported"])
            code, verifier = await consent(http, client_id, password, scope=scope)
            exchange = await http.post("/token", data=exchange_fields({"client_id": client_id}, code, verifier))
            require(exchange.status_code == 200, "Public PKCE exchange failed")
            tokens = exchange.json()
            require(set(tokens["scope"].split()) == {"read", "write"}, "Incomplete token scope")
            access = tokens["access_token"]
            identity = await call(http, access, "whoami", {})
            assert set(identity["scopes"]) == {"read", "write"}
            prefix = "discovery-" + uuid4().hex
            for tool in ("put_page", "capture"):
                slug = prefix + "/" + tool
                receipt = await call(http, access, tool, {"slug": slug, "content": "OAuth test"})
                assert receipt["slug"] == slug and receipt["persistence"]["file_written"]
                assert (tmp_path / "default" / (slug + ".md")).is_file()

            for grant in ("read", "write"):
                bearer = secrets.token_urlsafe(32)
                await db.execute("""INSERT INTO api_tokens(token_hash,name,scopes,write_source,read_sources)
                    VALUES(%s,%s,%s,'default',ARRAY['default'])""", (digest(bearer), prefix + grant, [grant]))
                if grant == "write":
                    require(await mcp_status(http, bearer) == 403, "Transport accepted bearer without read")
                else:
                    assert (await call(http, bearer, "whoami", {}))["scopes"] == ["read"]
                    denial = await call(http, bearer, "put_page", {"slug": prefix, "content": "denied"}, data=False)
                    assert denial["code"] == "permission_denied"

    asyncio.run(run())
