"""Wire and storage checks for SDK authentication using the isolated stage-2 database."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import secrets
import socket
import subprocess
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

import httpx2
import psycopg
import pytest
import uvicorn
from argon2 import PasswordHasher
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from brainlite.auth import Provider, digest
from brainlite.config import load_config
from brainlite.credentials import list_query
from brainlite.tools import wire_json

CONFIG = Path("/srv/brainlite/stage2-auth/brainlite.toml")
REDIRECT = "http://127.0.0.1:49000/callback"
TEST_IP = "198.51.100.73"


def require(condition: bool, message: str) -> None:
    # Test failures can run under journald; only emit a fixed diagnostic.
    if not condition:
        raise AssertionError(message)


@asynccontextmanager
async def instance(*, repos: Path | None = None, mirror: bool = False) -> AsyncIterator[tuple[httpx2.AsyncClient, psycopg.AsyncConnection[Any], str]]:
    from brainlite.app import create_app

    config = load_config(CONFIG)
    if repos is not None:
        config["storage"]["repos_dir"] = str(repos)
    if mirror:
        config["server"]["mode"] = "mirror"
    async with await psycopg.AsyncConnection.connect(config["db"]["dsn"],autocommit=True) as db:
        test_db = await (await db.execute("SELECT current_database()")).fetchone()
        require(test_db == ("brainlite_s2auth",), "auth tests require the dedicated database")
        with socket.socket() as sock:
            sock.bind(("127.0.0.1",0))
            sock.listen()
            port = sock.getsockname()[1]
            url = f"http://127.0.0.1:{port}"
            config["server"].update(port=port,public_url=url)
            server = uvicorn.Server(uvicorn.Config(create_app(config), log_level="critical",
                                                    access_log=False,log_config=None))
            task = asyncio.create_task(server.serve(sockets=[sock]))
            try:
                async with asyncio.timeout(10):
                    while not server.started:
                        if task.done():
                            raise RuntimeError("isolated auth app did not start")
                        await asyncio.sleep(.02)
                async with httpx2.AsyncClient(base_url=url,trust_env=False,
                                               headers={"CF-Connecting-IP":TEST_IP}) as http:
                    yield http,db,url
            finally:
                server.should_exit = True
                await task


async def mcp_status(http: httpx2.AsyncClient, token: str | None = None) -> int:
    headers = {"Accept":"application/json, text/event-stream"}
    if token:
        headers["Authorization"] = "Bearer " + token
    res = await http.post("/mcp",headers=headers, json={"jsonrpc":"2.0","id":1,"method":"initialize",
        "params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"auth-test","version":"1"}}})
    return res.status_code


async def register(http: httpx2.AsyncClient, redirects: tuple[str, ...] = (REDIRECT,)) -> dict[str,str]:
    res = await http.post("/register", json={"redirect_uris":list(redirects),"client_name":"auth-wire-test",
        "grant_types":["authorization_code","refresh_token"],"token_endpoint_auth_method":"client_secret_post"})
    require(res.status_code == 201, "DCR failed")
    obj = res.json()
    require(bool(obj.get("client_secret")), "SDK did not generate a client secret")
    return {"client_id":obj["client_id"],"client_secret":obj["client_secret"]}


async def authorization(http: httpx2.AsyncClient, cid: str, redirect: str = REDIRECT, *,
                        scope: str = "read write") -> tuple[str,str]:
    verifier = secrets.token_urlsafe(64)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")
    res = await http.get("/authorize", params={"client_id":cid,"response_type":"code","redirect_uri":redirect,
        "scope":scope,"state":"auth-test-state","code_challenge_method":"S256","code_challenge":challenge})
    require(res.status_code == 302, "authorization did not redirect")
    return res.headers["location"], verifier


def login_page(response: httpx2.Response, status: int, origin: str | None = None) -> str:
    require(response.status_code == status, "unexpected login page status")
    require(response.headers.get("content-type", "").startswith("text/html"), "login needs an HTML response")
    require(response.headers.get("cache-control") == "no-store" and response.headers.get("x-frame-options") == "DENY",
            "login page lost its cache or frame protection")
    policy = [part.strip() for part in response.headers.get("content-security-policy", "").split(";")]
    action = "form-action 'self'" + (" " + origin if origin else "")
    if origin and origin.startswith("https://"):
        action += " https:"
    require(policy.count(action) == 1 and sum(p.startswith("form-action ") for p in policy) == 1
            and "default-src 'none'" in policy and "style-src 'unsafe-inline'" in policy,
            "unexpected login content security policy")
    body = response.text.lower()
    if status in (200, 401):
        require('<form method="post"' in body and 'type="password"' in body and 'name="password"' in body,
                "login page lacks a usable password form")
    else:
        require(bool(body.strip()) and "<form" not in body, "terminal login page must show guidance")
    return body


async def consent(http: httpx2.AsyncClient, cid: str, password: str, *, scope: str = "read write") -> tuple[str,str]:
    location, verifier = await authorization(http,cid,scope=scope)
    form = await http.get(location)
    require(form.status_code == 200 and "auth-wire-test" in form.text and "127.0.0.1" in form.text,
            "owner consent form missing expected client or host")
    login_page(form, 200, "http://127.0.0.1:49000")
    done = await http.post(location,data={"password":password})
    require(done.status_code == 302, "owner login failed")
    query = parse_qs(urlsplit(done.headers["location"]).query)
    require(query.get("state")==["auth-test-state"], "state did not round-trip")
    return query["code"][0], verifier


def exchange_fields(client: dict[str,str],code: str,verifier: str) -> dict[str,str]:
    return client | dict(grant_type="authorization_code",code=code,code_verifier=verifier,redirect_uri=REDIRECT)


def test_no_stored_client_secret_pkce_rotation_and_family_replay(monkeypatch: pytest.MonkeyPatch) -> None:
    password = secrets.token_urlsafe(32)
    monkeypatch.setenv("BRAINLITE_OWNER_PASSWORD_HASH",PasswordHasher().hash(password))

    async def run() -> None:
        async with instance() as (http,db,url):
            require(await mcp_status(http)==401, "missing bearer was accepted")
            meta = await http.get("/.well-known/oauth-authorization-server")
            require(meta.status_code==200 and "client_credentials" in meta.json()["grant_types_supported"],
                    "service grant missing in metadata")
            methods = meta.json()["token_endpoint_auth_methods_supported"]
            require({"none", "client_secret_post", "client_secret_basic"}.issubset(methods),
                    "supported client authentication methods missing in metadata")
            client = await register(http)
            try:
                row = await (await db.execute("SELECT info,client_secret_hash FROM oauth_clients WHERE client_id=%s",
                                              (client["client_id"],))).fetchone()
                require(bool(row and row[1] is None and "client_secret" not in row[0]
                             and row[0].get("token_endpoint_auth_method")=="none"), "unsafe DCR registration")
                code, verifier = await consent(http,client["client_id"],password)
                fields = exchange_fields(client,code,verifier)
                denied = await http.post("/token",data=fields|{"code_verifier":secrets.token_urlsafe(48)})
                require(denied.status_code==400 and denied.json().get("error")=="invalid_grant",
                        "incorrect PKCE verifier was accepted")
                success = await http.post("/token",data=fields)
                require(success.status_code==200, "SDK rejected the originally issued client secret")
                tokens = success.json()
                cid = client["client_id"]
                # Even malformed tracking metadata in a historical registration must not break authentication.
                await db.execute("""UPDATE oauth_clients SET info=jsonb_set(info,'{_brainlite_last_used_at}',
                                    '"legacy value"'::jsonb) WHERE client_id=%s""", (cid,))
                require(await mcp_status(http,tokens["access_token"])==200, "issued access token rejected")
                async with db.cursor(row_factory=dict_row) as cur:
                    await cur.execute(list_query(False))
                    listed = next(item for item in await cur.fetchall() if item["client_id"] == cid)
                require(listed["live_tokens"] == 2 and isinstance(listed["last_used_at"], datetime)
                        and abs((datetime.now(timezone.utc) - listed["last_used_at"]).total_seconds()) < 10,
                        "first successful OAuth bearer use or live grant count was not recorded")
                config = load_config(CONFIG)
                async with AsyncConnectionPool(config["db"]["dsn"], open=False) as pool:
                    visible = await Provider(config, pool).get_client(cid)
                    require(visible is not None and "_brainlite_last_used_at" not in visible.model_dump(),
                            "private usage data was returned in SDK registration metadata")
                refresh = client|dict(grant_type="refresh_token",refresh_token=tokens["refresh_token"])
                renewed = await http.post("/token",data=refresh)
                require(renewed.status_code==200, "refresh with the originally issued secret failed")
                rotated = renewed.json()
                require(rotated["refresh_token"]!=tokens["refresh_token"], "refresh token did not rotate")
                require(await mcp_status(http,rotated["access_token"])==200, "rotated access rejected")
                async with db.cursor(row_factory=dict_row) as cur:
                    await cur.execute(list_query(False))
                    again = next(item for item in await cur.fetchall() if item["client_id"] == cid)
                require(again["last_used_at"] == listed["last_used_at"], "last use was written twice within an hour")
                dump = subprocess.run(["pg_dump","-Fp","--no-owner","--no-privileges","brainlite_s2auth"],
                                      capture_output=True,timeout=30,check=True).stdout
                clear = [password,client["client_secret"],code,verifier,tokens["access_token"],
                         tokens["refresh_token"],rotated["access_token"],rotated["refresh_token"]]
                require(all(s.encode() not in dump for s in clear), "database dump contains a clear credential")
                replay = await http.post("/token",data=refresh)
                require(replay.status_code==400, "used refresh token accepted")
                require(await mcp_status(http,rotated["access_token"])==401, "refresh replay did not revoke family")
                code2, verifier2 = await consent(http,client["client_id"],password)
                fields2 = exchange_fields(client,code2,verifier2)
                good = await http.post("/token",data=fields2)
                require(good.status_code==200, "second authorization exchange failed")
                require((await http.post("/token",data=fields2)).status_code==400,"used code accepted")
                require(await mcp_status(http,good.json()["access_token"])==401, "code replay did not revoke family")
                code3, verifier3 = await consent(http,client["client_id"],password)
                public = {"client_id": client["client_id"]}
                current = await http.post("/token",data=exchange_fields(public,code3,verifier3))
                require(current.status_code==200, "public client PKCE exchange without a secret failed")
                token3 = current.json()["access_token"]
                require(await mcp_status(http,token3)==200, "access before revocation was rejected")
                revoked = await http.post("/revoke",data=client|{"token":token3,"token_type_hint":"access_token"})
                require(revoked.status_code==200 and await mcp_status(http,token3)==401,
                        "OAuth revocation endpoint did not invalidate a cached token")
            finally:
                await db.execute("DELETE FROM oauth_clients WHERE client_id=%s",(client["client_id"],))
                await db.execute("DELETE FROM oauth_codes WHERE client_id=%s",(client["client_id"],))
                await db.execute("DELETE FROM oauth_pending WHERE client_id=%s",(client["client_id"],))

    asyncio.run(run())


def test_login_transaction_origin_retry_and_actionable_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    password = secrets.token_urlsafe(32)
    incorrect = secrets.token_urlsafe(32)
    monkeypatch.setenv("BRAINLITE_OWNER_PASSWORD_HASH", PasswordHasher().hash(password))
    origin = "https://connector.example:8443"
    redirect = origin + "/oauth/return?destination=account"

    async def run() -> None:
        async with instance() as (http, db, _url):
            client = await register(http, (REDIRECT, redirect))
            cid = client["client_id"]
            try:
                first, _ = await authorization(http, cid, redirect)
                second, _ = await authorization(http, cid)
                # Visit in reverse order; each policy must come from its own pending transaction.
                login_page(await http.get(second), 200, "http://127.0.0.1:49000")
                login_page(await http.get(first), 200, origin)
                malformed = login_page(await http.post(first, content=b"password=a&password=b"), 400)
                require("new sign-in" in malformed, "malformed sign-in form lacks restart instructions")
                retry = await http.post(first, data={"password": incorrect})
                body = login_page(retry, 401, origin)
                require("password" in body and "try again" in body and incorrect not in retry.text,
                        "wrong password did not produce a safe retry message")
                success = await http.post(first, data={"password": password})
                completed = login_page(success, 302, origin)
                require("return" in completed and "connector" in completed, "login success lacks return instructions")
                dest = urlsplit(success.headers["location"])
                args = parse_qs(dest.query)
                require(dest.scheme + "://" + dest.netloc == origin and dest.path == "/oauth/return"
                        and args.get("destination") == ["account"] and args.get("state") == ["auth-test-state"]
                        and bool(args.get("code")), "retry did not return to the registered callback")
                require(password not in success.text and args["code"][0] not in success.text,
                        "login response body reflected credentials")

                monkeypatch.delenv("BRAINLITE_OWNER_PASSWORD_HASH")
                unavailable = login_page(await http.post(second, data={"password": password}), 503,
                                         "http://127.0.0.1:49000")
                require("password" in unavailable and ("configure" in unavailable or "set " in unavailable),
                        "missing-password page lacks setup instructions")
                await db.execute("UPDATE oauth_pending SET expires_at=now()-interval '1 second' WHERE client_id=%s",
                                 (cid,))
                for invalid in (first, second, "/login?txn=invalid"):
                    for response in (await http.get(invalid), await http.post(invalid, data={"password": password})):
                        body = login_page(response, 400)
                        require("new sign-in" in body and password not in response.text,
                                "invalid, used or expired login needs restart instructions")
            finally:
                await db.execute("DELETE FROM login_failures WHERE ip=%s", (TEST_IP,))
                await db.execute("DELETE FROM oauth_codes WHERE client_id=%s", (cid,))
                await db.execute("DELETE FROM oauth_pending WHERE client_id=%s", (cid,))
                await db.execute("DELETE FROM oauth_clients WHERE client_id=%s", (cid,))

    asyncio.run(run())


def test_login_five_failures_then_429(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BRAINLITE_OWNER_PASSWORD_HASH",PasswordHasher().hash(secrets.token_urlsafe(32)))

    async def run() -> None:
        async with instance() as (http,db,_url):
            await db.execute("DELETE FROM login_failures WHERE ip=%s",(TEST_IP,))
            client = await register(http)
            try:
                location,_ = await authorization(http,client["client_id"])
                for _ in range(5):
                    login_page(await http.post(location, data={"password": "incorrect"}), 401,
                               "http://127.0.0.1:49000")
                body = login_page(await http.post(location, data={"password": "incorrect"}), 429,
                                  "http://127.0.0.1:49000")
                require("wait" in body and "sign-in" in body, "login rate-limit page lacks retry instructions")
            finally:
                await db.execute("DELETE FROM login_failures WHERE ip=%s",(TEST_IP,))
                await db.execute("DELETE FROM oauth_pending WHERE client_id=%s",(client["client_id"],))
                await db.execute("DELETE FROM oauth_clients WHERE client_id=%s",(client["client_id"],))

    asyncio.run(run())


def test_service_grants_and_static_cache_revocation() -> None:
    async def run() -> None:
        async with instance() as (http,db,_url):
            cid = "auth-check-" + secrets.token_hex(5)
            secret, bearer = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
            await db.execute("""INSERT INTO oauth_clients(client_id,client_name,kind,client_secret_hash,
                scopes,write_source,read_sources) VALUES(%s,%s,'service',%s,ARRAY['read'],'default',ARRAY['default'])""",
                (cid,cid,digest(secret)))
            await db.execute("""INSERT INTO api_tokens(token_hash,name,scopes,write_source,read_sources)
                VALUES(%s,%s,ARRAY['read'],'default',ARRAY['default'])""",(digest(bearer),cid))
            try:
                basic = base64.b64encode((cid+":"+secret).encode()).decode()
                request = dict(grant_type="client_credentials",client_id=cid,client_secret=secret)
                form = await http.post("/token",data=request)
                require(form.status_code==200 and "refresh_token" not in form.json(),
                        "service grant by form failed")
                require(await mcp_status(http,form.json()["access_token"])==200,"service access token rejected")
                auth = await http.post("/token",data={"grant_type":"client_credentials"},
                                       headers={"Authorization":"Basic "+basic})
                require(auth.status_code==200, "service grant by HTTP Basic failed")
                invalid = await http.post("/token",data=request|dict(client_secret="wrong"))
                require(invalid.status_code==401 and invalid.json().get("error")=="invalid_client",
                        "wrong service secret accepted")
                denied = await http.post("/token",data=request|dict(scope="write"))
                require(denied.status_code==400 and denied.json().get("error")=="invalid_scope","scope widened")
                foreign = await http.post("/token",data=request|dict(resource="http://127.0.0.1/foreign"))
                require(foreign.status_code==400 and foreign.json().get("error")=="invalid_target",
                        "service token with a foreign resource was issued")
                large = await http.post("/token",content=b"x"*8193)
                require(large.status_code==413, "token body limit not enforced")
                require(await mcp_status(http,bearer)==200, "valid static token rejected")
                await db.execute("UPDATE api_tokens SET revoked_at=now() WHERE name=%s",(cid,))
                started = time.monotonic()
                await asyncio.sleep(60)
                require(await mcp_status(http,bearer)==401, "revoked bearer accepted after cache TTL")
                require(time.monotonic()-started<63,"revocation check exceeded scheduling tolerance")
            finally:
                await db.execute("DELETE FROM api_tokens WHERE name=%s",(cid,))
                await db.execute("DELETE FROM oauth_clients WHERE client_id=%s",(cid,))

    asyncio.run(run())


def test_mirror_rejects_all_seven_writes_without_mutation() -> None:
    from brainlite.tools import WRITES

    def database_digest() -> bytes:
        # Data, sequence positions and grants across every table in the isolated DB.
        data = subprocess.run(["pg_dump", "--data-only", "--no-owner", "--no-privileges",
                               "brainlite_s2auth"], capture_output=True, check=True, timeout=20).stdout
        rows = [line for line in data.splitlines() if not line.startswith((b"\\restrict ", b"\\unrestrict "))]
        return hashlib.sha256(b"\n".join(rows)).digest()

    async def run(repos: Path) -> None:
        started = datetime.now(timezone.utc)
        async with instance(repos=repos, mirror=True) as (http, db, _url):
            name = "mirror-" + uuid4().hex
            secret = "bl_" + secrets.token_urlsafe(32)
            revision = uuid4()
            content = "# Mirror fixture\n"
            repo = repos / "default"
            repo.mkdir()
            page = repo / (name + ".md")
            page.write_bytes(content.encode())
            job_id = None
            try:
                await db.execute("""INSERT INTO api_tokens(token_hash,name,scopes,write_source,read_sources)
                    VALUES(%s,%s,ARRAY['read','write'],'default',ARRAY['default'])""", (digest(secret), name))
                await db.execute("""INSERT INTO pages(source_id,slug,title,content,content_sha256,content_bytes,
                    revision,file_synced) VALUES('default',%s,%s,%s,%s,%s,%s,true)""",
                    (name, name, content, digest(content), len(content.encode()), revision))
                job = await (await db.execute("""INSERT INTO jobs(type,dedupe_key,payload,status,attempts)
                    VALUES('reindex',%s,'{"source_id":"default"}','failed',3) RETURNING id""", (name,))).fetchone()
                require(job is not None, "missing seeded job")
                job_id = job[0] if job else None
                headers = {"Authorization":"Bearer " + secret, "Accept":"application/json, text/event-stream",
                           "MCP-Protocol-Version":"2025-06-18"}

                async def call(tool: str, args: dict[str, Any]) -> tuple[bool, dict[str, Any]]:
                    resp = await http.post("/mcp",headers=headers,json={"jsonrpc":"2.0","id":1,
                        "method":"tools/call","params":{"name":tool,"arguments":args}})
                    require(resp.status_code == 200, "mirror MCP call HTTP failure: " + tool)
                    result = wire_json(resp)["result"]
                    return result.get("isError", False), json.loads(result["content"][0]["text"])

                is_error, identity = await call("whoami", {})
                require(not is_error and identity["mode"] == "mirror" and identity["write_source"] == "default"
                        and set(identity["scopes"]) == {"read", "write"}, "mirror fixture grants or mode invalid")
                # Startup statistics and the first authentication update are outside the measured calls.
                async with asyncio.timeout(10):
                    while not (await (await db.execute("""SELECT 1 FROM meta WHERE key='stats'
                            AND (value->>'computed_at')::timestamptz >= %s - interval '1 ms'""", (started,))).fetchone()):
                        await asyncio.sleep(.02)
                calls: dict[str, dict[str, Any]] = {
                    "put_page": {"slug":name, "content":"# Replacement\n", "expected_revision":str(revision)},
                    "capture": {"slug":name + "-capture", "content":"Mirror capture"},
                    "append_page": {"slug":name, "text":"Mirror append", "request_id":str(uuid4())},
                    "add_timeline_entry": {"slug":name, "date":"2026-11-23", "summary":"Mirror timeline"},
                    "delete_page": {"slug":name, "expected_revision":str(revision)},
                    "remember": {"fact":"Mirror fixture fact", "provenance":name},
                    "retry_job": {"id":job_id},
                }
                require(calls.keys() == WRITES.keys(), "mirror test does not cover every write tool")
                before = database_digest()
                for tool, args in calls.items():
                    for source, expected in (("default","read_only_mirror"), ("crypt","permission_denied")):
                        failed, reply = await call(tool, args | {"source_id":source})
                        require(failed and reply.get("code") == expected, "incorrect mirror gate: " + tool)
                require(database_digest() == before, "mirror calls changed the database")
                require(list(repo.iterdir()) == [page] and page.read_bytes() == content.encode(),
                        "mirror calls changed repository files")
            finally:
                await db.execute("DELETE FROM api_tokens WHERE name=%s",(name,))
                await db.execute("DELETE FROM jobs WHERE id=%s",(job_id,))
                await db.execute("DELETE FROM pages WHERE source_id='default' AND slug=%s",(name,))

    with TemporaryDirectory(dir=CONFIG.parent / "repos") as private:
        asyncio.run(run(Path(private)))


def test_registration_limit_counts_only_recent_dcr_and_serializes_requests() -> None:
    async def run() -> None:
        async with instance() as (http, db, _):
            name = "registration-limit-" + uuid4().hex
            payload = {"client_name": name, "redirect_uris": [REDIRECT], "token_endpoint_auth_method": "none"}
            try:
                # Twenty recent dynamic clients, one recent service client and one older DCR.
                await db.execute("""INSERT INTO oauth_clients
                    (client_id,client_name,kind,scopes,write_source,read_sources,created_at)
                    SELECT %s||i, %s, CASE WHEN i=21 THEN 'service' ELSE 'dcr' END,
                           ARRAY['read'], 'default', ARRAY['default'],
                           CASE WHEN i=22 THEN now()-interval '61 minutes' ELSE now() END
                    FROM generate_series(1,22) i""", (name, name))
                responses = await asyncio.gather(*(http.post("/register", json=payload) for _ in range(3)))
                assert sorted(r.status_code for r in responses) == [201, 429, 429]
                row = await (await db.execute("SELECT count(*) FROM oauth_clients WHERE client_name=%s", (name,))).fetchone()
                assert row == (23,)
                await db.execute("UPDATE oauth_clients SET created_at=now()-interval '61 minutes' WHERE client_id=%s",
                                 (name + "1",))
                assert (await http.post("/register", json=payload)).status_code == 201
            finally:
                await db.execute("DELETE FROM oauth_clients WHERE client_name=%s", (name,))

    asyncio.run(run())
