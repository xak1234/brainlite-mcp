"""Check the stage-2 HTTP process with disposable credentials and non-production data."""

from __future__ import annotations

import ast
import asyncio
import base64
import hashlib
import json
import os
import re
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import httpx2
import psycopg
from argon2 import PasswordHasher

from brainlite.config import load_config
from brainlite.tools import wire_json
from test_auth import CONFIG, consent, exchange_fields, register, require


APP = Path(__file__).resolve().parents[1]


def test_outbound_clients_lock_and_sql_composition() -> None:
    deps = set(re.findall(r"^([\w-]+)(?:\[[^]]+\])?==", (APP / "requirements.lock").read_text(), re.M))
    forbidden = ("openai", "anthropic", "boto", "google-cloud", "azure-", "cohere", "mistralai",
                 "litellm", "huggingface", "opentelemetry-exporter", "opentelemetry-sdk")
    require(bool(deps) and not any(p.lower().startswith(forbidden) for p in deps), "Unexpected cloud dependency")
    network: set[tuple[str, str]] = set()
    for path in (APP / "brainlite").glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                names = [a.name for a in node.names] if isinstance(node, ast.Import) else [node.module or ""]
                for name in names:
                    if name.split(".")[0] in ("httpx", "httpx2", "requests", "aiohttp", "socket", "ftplib", "smtplib") or name in (
                        "http.client", "urllib.request", "asyncio.streams",
                    ):
                        network.add((path.name, name))
            # Test the actual SQL text. psycopg.sql composed expressions have typed
            # SQL/Identifier/Literal operands, not Python string interpolation.
            literals: list[ast.expr] = []
            if isinstance(node, ast.JoinedStr):
                literals = list(node.values)
            elif isinstance(node, ast.BinOp) and isinstance(node.op, (ast.Mod, ast.Add)):
                literals = [node.left, node.right]
            elif isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "format":
                literals = [node.func.value]
            for part in literals:
                if isinstance(part, ast.Constant) and isinstance(part.value, str):
                    require(not re.match(r"^\s*(SELECT|INSERT|DELETE|UPDATE|WITH|CREATE|DROP|ALTER)\s", part.value, re.I),
                            "Interpolated SQL text in " + path.name)
    # The metrics one-shot probes only the loopback API health route.
    require(network == {("ai.py", "httpx2"), ("metrics.py", "httpx2"), ("install.py", "socket")}, "Unexpected network client import")
    for module, url in (("ai.py", None), ("metrics.py", "http://127.0.0.1:")):
        nodes = list(ast.walk(ast.parse((APP / "brainlite" / module).read_text())))
        urls = {n.value for n in nodes if isinstance(n, ast.Constant) and isinstance(n.value, str)
                and n.value.startswith(("http://", "https://"))}
        require(urls == ({url} if url is not None else set()), "Unexpected HTTP destination")
        clients = [n for n in nodes if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
                   and n.func.attr in ("Client", "AsyncClient")]
        require(len(clients) == 1 and all(any(k.arg == key and isinstance(k.value, ast.Constant) and k.value.value is False
                    for k in clients[0].keywords) for key in ("trust_env", "follow_redirects")),
                "Local client permits redirects or environment proxies")

    installer = ast.parse((APP / "brainlite/install.py").read_text())
    probes = [node for node in ast.walk(installer) if isinstance(node, ast.Call)
              and isinstance(node.func, ast.Attribute) and isinstance(node.func.value, ast.Name)
              and node.func.value.id == "sock"]
    methods = [call.func.attr for call in probes if isinstance(call.func, ast.Attribute)]
    bindings = [call for call in probes if isinstance(call.func, ast.Attribute) and call.func.attr == "bind"]
    require(len(bindings) == 1 and sorted(methods) == ["bind", "setsockopt"]
            and isinstance(bindings[0].args[0], ast.Tuple)
            and isinstance(bindings[0].args[0].elts[0], ast.Constant)
            and bindings[0].args[0].elts[0].value == "127.0.0.1", "Installer must probe ports on loopback")
    from brainlite.config import private_endpoint
    for allowed in ("http://127.0.0.1:11434/v1", "http://192.168.1.5/v1"):
        require(private_endpoint(allowed) == allowed, "Configured local endpoint rejected")
    for invalid in ("https://api.example.org/v1", "http://8.8.8.8/v1"):
        try:
            private_endpoint(invalid)
        except ValueError:
            continue
        raise AssertionError("External embedding endpoint accepted")

    # The operational CLI also executes these benchmark drivers as the local service user.
    # Dynamic ports used for private fallback servers still have a fixed loopback host.
    for filename in ("bench_http.py", "bench_server.py", "stage1_perf.py"):
        for node in ast.walk(ast.parse((APP / "tests" / filename).read_text())):
            if isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value.startswith(("http://", "https://")):
                require(node.value.startswith("http://127.0.0.1:"), "Benchmark declares a non-loopback HTTP URL")
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                    and node.func.attr in ("Client", "AsyncClient")):
                require(all(any(kw.arg == name and isinstance(kw.value, ast.Constant) and kw.value.value is False
                                for kw in node.keywords) for name in ("trust_env", "follow_redirects")),
                        "Benchmark HTTP client permits environment proxies or redirects")


def check_filter() -> None:
    # Contact the host itself on a non-loopback interface. No packet leaves
    # for a third party even if the operator accidentally omitted the filter.
    interfaces = json.loads(subprocess.check_output(["ip", "-j", "-4", "address", "show", "scope", "global"]))
    address = next(a["local"] for i in interfaces for a in i["addr_info"] if a["family"] == "inet")
    with socket.socket() as server:
        server.bind((address, 0))
        server.listen()
        with socket.socket() as client:
            client.settimeout(.3)
            require(client.connect_ex(server.getsockname()) != 0, "Non-loopback TCP connection succeeded")


async def call(http: httpx2.AsyncClient, token: str, tool: str, args: dict[str, Any],
               *, data: bool = True) -> Any:
    r = await http.post("/mcp", headers={"Authorization": "Bearer " + token, "Accept": "application/json, text/event-stream",
                        "MCP-Protocol-Version": "2025-06-18"}, json={"id": 1, "method": "tools/call",
                        "jsonrpc": "2.0", "params": {"name": tool, "arguments": args}})
    require(r.status_code == 200 and "result" in wire_json(r), "Malformed MCP response for " + tool)
    reply = wire_json(r)["result"]
    payload = json.loads(reply["content"][0]["text"])
    if reply.get("isError"):
        require(not data and payload.get("code") in ("invalid_params", "not_found", "page_not_found", "slug_invalid",
                "permission_denied", "revision_required", "revision_conflict"), "Unexpected failure for " + tool)
    return payload


async def check_literals(http: httpx2.AsyncClient, token: str, mark: str) -> None:
    from brainlite.tools import OPS, READS, WRITES, _TYPES

    literal = "o'brien; (50%_off) " + mark
    slug = "audit/" + literal
    stored = "---\ntitle: " + literal + "\ntags: [" + json.dumps(literal) + "]\n---\n\n# " + literal + "\n"
    saved = await call(http, token, "put_page", dict(slug=slug, content=stored, request_id=literal))
    require(saved["slug"] == slug and saved["request_id"] == literal, "Literal slug or receipt ID changed")
    page = await call(http, token, "get_page", dict(slug=slug, include_content=True))
    require(page["content"] == stored and page["title"] == literal and page["tags"] == [literal], "Literal content changed")
    rows = await call(http, token, "list_pages", dict(tag=literal, slug_prefix=slug))
    require([p["slug"] for p in rows] == [slug], "Literal tag or prefix mismatch")
    await call(http, token, "append_page", dict(slug=slug, text=literal, request_id="append-" + literal))
    rows = await call(http, token, "get_page", dict(slug=slug, grep=literal))
    require(any(m["text"] == literal for m in rows["matches"]), "Literal appended paragraph changed")
    await call(http, token, "add_timeline_entry", dict(slug=slug, date="2026-11-23", source=literal, summary=literal, detail=literal))
    history = await call(http, token, "get_timeline", dict(slug=slug))
    require(all(history[0][field] == literal for field in ("source", "summary", "detail")), "Literal timeline text changed")
    fact = await call(http, token, "remember", dict(fact=literal, entity=slug, provenance=literal))
    facts = await call(http, token, "recall", dict(entity=slug, grep=literal, question=literal))
    require(any(f["fact_id"] == fact["id"] and f["fact"] == literal and f["provenance"] == literal
                for f in facts["facts"]), "Literal fact or provenance changed")

    # Each registered text/list-of-text argument gets harmless punctuation.
    # Enum/date/identifier fields can legitimately reject it at validation.
    defaults: dict[str, Any] = dict(slug=slug, content=stored, date="2026-11-23", summary="entry", text="part",
                                    id=1, query=mark, fact="entry", provenance=mark, force=True)
    for tool, (_, spec) in {**READS, **WRITES, **OPS}.items():
        prep = {k[:-1]: defaults[k[:-1]] for k in spec.split() if k.endswith("*") and k[:-1] in defaults}
        if tool == "remember":
            prep.update(fact=mark, provenance=mark)
        if tool in WRITES:
            prep["request_id"] = secrets.token_hex(16)
            if tool in ("put_page", "capture", "delete_page"):
                prep["force"] = True
        for field in [s.rstrip("*") for s in spec.split()] + (["source_id"] if tool in WRITES else ["source_id", "source_ids"]):
            typ = _TYPES.get(field, str)
            if typ not in (str, list[str]):
                continue
            # Do not delete our main fixture when a non-key field is ignored.
            args = dict(prep)
            if tool == "delete_page":
                args["slug"] = "audit/absent"
            if tool in WRITES and "request_id" in args:
                args["request_id"] = secrets.token_hex(16)
            args[field] = literal if typ is str else [literal]
            await call(http, token, tool, args, data=False)


def test_real_http_logs_redact_secrets_and_treat_text_as_data() -> None:
    audit = os.environ.get("BRAINLITE_SECURITY_AUDIT") == "1"
    if audit:
        check_filter()
    config = load_config(CONFIG)
    password, token, marker = secrets.token_urlsafe(32), secrets.token_urlsafe(32), secrets.token_hex(16)
    run = secrets.token_hex(6)
    source = "audit-" + run
    principal = "security-" + run
    markers = [password, token, marker]
    with psycopg.connect(config["db"]["dsn"], autocommit=True) as db, \
            tempfile.TemporaryDirectory(dir=CONFIG.parent) as workspace, tempfile.TemporaryFile() as log, socket.socket() as sock:
        require(db.info.dbname == "brainlite_s2auth", "Isolated security database required")
        folder = Path(workspace)
        (folder / "repos" / source).mkdir(parents=True)
        sock.bind(("127.0.0.1", 0))
        sock.listen()
        url = "http://127.0.0.1:" + str(sock.getsockname()[1])
        original = CONFIG.read_text()
        modified = original.replace("13007", str(sock.getsockname()[1])).replace(json.dumps(config["storage"]["root"]),
                   json.dumps(str(folder))).replace('ids = ["default"', 'ids = [' + json.dumps(source) + ', "default"')
        config_file = folder / "server.toml"
        config_file.write_text(modified)
        actual = load_config(config_file)
        require(actual["server"]["public_url"] == url and actual["storage"]["repos_dir"] == str(folder / "repos")
                and source in actual["sources"]["ids"] and actual["server"]["mode"] == "live", "Unsafe test configuration")
        db.execute("INSERT INTO sources(id,name) VALUES(%s,%s)", (source, source))
        db.execute("INSERT INTO api_tokens(token_hash,name,scopes,write_source,read_sources) VALUES(%s,%s,%s,%s,%s)",
                   (hashlib.sha256(token.encode()).hexdigest(), principal, ["read", "write"], source, [source]))
        service_id = "service-" + run
        service_secret = secrets.token_urlsafe(32)
        basic = base64.b64encode((service_id + ":" + service_secret).encode()).decode()
        cid = [service_id]
        markers.extend((service_secret, basic))
        try:
            db.execute("""INSERT INTO oauth_clients(client_id,client_name,kind,client_secret_hash,scopes,write_source,read_sources)
                       VALUES(%s,%s,'service',%s,%s,%s,%s)""", (service_id, service_id,
                       hashlib.sha256(service_secret.encode()).hexdigest(), ["read"], source, [source]))
            env = dict(os.environ, BRAINLITE_CONFIG=str(config_file), BRAINLITE_OWNER_PASSWORD_HASH=PasswordHasher().hash(password))
            target = None if audit else log
            server = subprocess.Popen([sys.executable, "-m", "uvicorn", "brainlite.app:app", "--fd", str(sock.fileno()),
                                      "--no-access-log", "--no-proxy-headers"], pass_fds=[sock.fileno()],
                                     cwd=APP, stdout=target, stderr=target, env=env)
            try:
                async def exercise() -> None:
                    async with httpx2.AsyncClient(base_url=url, trust_env=False,
                                                  headers={"CF-Connecting-IP": "198.51.100.74"}) as http:
                        deadline = time.monotonic() + 12
                        while time.monotonic() < deadline:
                            require(server.poll() is None, "Private audit server exited")
                            try:
                                if (await http.get("/health", timeout=.2)).status_code == 200:
                                    break
                            except httpx2.TransportError:
                                pass
                            await asyncio.sleep(.04)
                        else:
                            raise AssertionError("Private audit server did not start")
                        client = await register(http)
                        cid.append(client["client_id"])
                        code, verifier = await consent(http, client["client_id"], password)
                        exchange = await http.post("/token", data=exchange_fields(client, code, verifier))
                        require(exchange.status_code == 200, "Audit OAuth exchange failed")
                        auth = exchange.json()
                        markers.extend((client["client_secret"], code, verifier, auth["access_token"], auth["refresh_token"]))
                        await call(http, auth["access_token"], "whoami", {})
                        got = await http.post("/token", headers={"Authorization": "Basic " + basic},
                                              data={"grant_type": "client_credentials"})
                        require(got.status_code == 200, "Audit Basic credential exchange failed")
                        service_access = got.json()["access_token"]
                        markers.append(service_access)
                        await call(http, service_access, "whoami", {})
                        await check_literals(http, token, marker)
                        await call(http, token, "whoami", {})
                asyncio.run(exercise())
            finally:
                server.terminate()
                server.wait(timeout=12)
            if audit:
                invocation = os.environ.get("INVOCATION_ID", "")
                require(bool(re.fullmatch("[a-f0-9]{32}", invocation)), "Missing systemd invocation ID")
                for _ in range(20):
                    transcript = subprocess.check_output(["journalctl", "--quiet", "--no-pager", "-o", "cat",
                                                         "_SYSTEMD_INVOCATION_ID=" + invocation])
                    if b'"tool": "whoami", "principal": "' + principal.encode() in transcript:
                        break
                    time.sleep(.1)
            else:
                log.seek(0)
                transcript = log.read()
            require(all(value.encode() not in transcript for value in markers), "Credential or private content appeared in logs")
            events = [json.loads(row) for row in transcript.splitlines() if row.startswith(b'{"ts":')]
            required = {"ts", "tool", "principal", "ms", "ok", "error", "bytes_out"}
            require(all(set(ev) == required for ev in events), "Unexpected audit field")
            require(any(ev["tool"] == "whoami" and ev["principal"] == principal and ev["ok"] for ev in events)
                    and any(ev["tool"] == "put_page" and ev["ok"] for ev in events)
                    and any(ev["tool"] == "list_jobs" and not ev["ok"] for ev in events), "Missing successful or denied audit record")
        finally:
            for client_id in cid:
                for stmt in ("DELETE FROM oauth_clients WHERE client_id=%s", "DELETE FROM oauth_codes WHERE client_id=%s",
                             "DELETE FROM oauth_pending WHERE client_id=%s"):
                    db.execute(stmt, (client_id,))
            db.execute("DELETE FROM api_tokens WHERE name=%s", (principal,))
            db.execute("DELETE FROM writes WHERE source_id=%s", (source,))
            db.execute("DELETE FROM jobs WHERE payload->>'source_id'=%s", (source,))
            db.execute("DELETE FROM facts WHERE source_id=%s", (source,))
            db.execute("DELETE FROM pages WHERE source_id=%s", (source,))
            db.execute("DELETE FROM sources WHERE id=%s", (source,))
