"""Exercise the panel HTTP boundary with an unavailable test database and recorded commands."""

from __future__ import annotations

import asyncio
import json
import os
import secrets
import sys
from dataclasses import dataclass
from html.parser import HTMLParser
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import httpx2
import psycopg
import pytest
from argon2 import PasswordHasher
from psycopg.conninfo import conninfo_to_dict
from starlette.applications import Starlette

from brainlite import panel
from brainlite import panel_views as views
from brainlite.config import PACKAGE, load_config

BASE = "http://localhost:13016"
LOGIN = "/panel/login"
COOKIE = "brainlite_panel"
SYSTEMCTL = ("/usr/bin/systemctl", "--user") if os.environ.get("BRAINLITE_CONFIG", "/etc/brainlite.toml") != "/etc/brainlite.toml" else ("/usr/bin/systemctl",)
CLI = str(Path(sys.executable).with_name("brainlite"))
CLIENT = 'test "service"'
REASON = "Recover pending test work"


def require(condition: bool, message: str) -> None:
    # Keep credentials, cookies, intent values and CSRF fields out of assertion diagnostics.
    if not condition:
        pytest.fail(message)


class Inputs(HTMLParser):
    def __init__(self, body: str) -> None:
        super().__init__()
        self.values: dict[str, set[str]] = {}
        self.feed(body)

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attributes = dict(attrs)
        name, value = attributes.get("name"), attributes.get("value")
        if tag == "input" and name and value is not None:
            self.values.setdefault(name, set()).add(value)

    def single(self, name: str) -> str:
        values = self.values.get(name, set())
        require(
            len(values) == 1 and "" not in values,
            f"Expected a single populated {name} field",
        )
        return next(iter(values))


@dataclass
class Fixture:
    app: Starlette
    config: dict[str, Any]
    password: str
    calls: list[tuple[str, ...]]
    soak: Path

    def browser(self, ip: str = "127.0.0.1") -> httpx2.AsyncClient:
        return httpx2.AsyncClient(
            base_url=BASE,
            transport=httpx2.ASGITransport(self.app, client=(ip, 12345)),
            follow_redirects=False,
            trust_env=False,
        )


@pytest.fixture
def site(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Fixture:
    config = load_config(PACKAGE / "brainlite.toml")
    config["panel"]["port"] = 13016
    config["server"]["mode"] = "live"
    # No system socket directory, existing database, operator password or host checkout is used.
    config["db"]["dsn"] = f"dbname=panel_fixture host={tmp_path} connect_timeout=1"
    for section, key in (("storage", "repos_dir"), ("backup", "dir")):
        directory = tmp_path / section
        directory.mkdir()
        config[section][key] = str(directory)
    password = secrets.token_urlsafe(32)
    monkeypatch.setenv(
        "BRAINLITE_OWNER_PASSWORD_HASH",
        PasswordHasher(time_cost=1, memory_cost=8192).hash(password),
    )
    calls: list[tuple[str, ...]] = []

    async def record(argv: tuple[str, ...]) -> int:
        calls.append(tuple(argv))
        return 0

    unit = {
        "Id": "brainlite.service",
        "ActiveState": "active",
        "SubState": "running",
        "StateChangeTimestamp": "Mon 2026-11-23 08:31:00 UTC",
        "Result": "success",
        "NextElapseUSecRealtime": "",
    }
    monkeypatch.setattr(views, "unit_states", lambda: [unit])
    monkeypatch.setattr(
        views,
        "_journal",
        AsyncMock(return_value=[("08:33", "brainlite.service", "<fixture-note>")]),
    )
    monkeypatch.setattr(panel, "_run_command", record)
    soak = tmp_path / "reports" / "soak.md"
    soak.parent.mkdir()
    return Fixture(panel.create_panel(config), config, password, calls, soak)


async def login(http: httpx2.AsyncClient, password: str) -> str:
    preauth = await http.get(LOGIN)
    assert preauth.status_code == 200
    old_cookie = http.cookies.get(COOKIE)
    old_csrf = Inputs(preauth.text).single("csrf")
    signed = await http.post(LOGIN, data={"csrf": old_csrf, "password": password})
    assert signed.status_code in (302, 303)
    cookie = signed.headers.get("set-cookie", "").lower()
    require(
        all(part in cookie for part in ("httponly", "samesite=strict", "max-age=43200")),
        "Unsafe session cookie",
    )
    require(
        bool(old_cookie and http.cookies.get(COOKIE) != old_cookie),
        "Login did not rotate the session cookie",
    )
    page = await http.get("/panel")
    assert page.status_code == 200
    csrf = Inputs(page.text).single("csrf")
    require(csrf != old_csrf, "Login did not rotate the form token")
    return csrf


def test_panel_routes_require_owner_session_and_post_token(site: Fixture) -> None:
    async def run() -> None:
        async with site.browser() as http, site.browser() as other:
            for path in ("/", *(views.section_url(name) for name in views.SECTIONS)):
                response = await http.get(path, follow_redirects=True)
                assert response.url.path == LOGIN
                require(
                    not Inputs(response.text).values.get("action"),
                    "Anonymous client reached controls",
                )
            for path in ("/panel/confirm", "/panel/action", "/panel/logout"):
                assert (await http.post(path)).status_code == 403
                assert (await http.get(path)).status_code in (403, 405)
            pre = Inputs((await http.get(LOGIN)).text).single("csrf")
            foreign = Inputs((await other.get(LOGIN)).text).single("csrf")
            require(pre != foreign, "Anonymous sessions share a form token")
            for fields in ({}, {"csrf": foreign}):
                assert (await http.post(LOGIN, data={"password": site.password, **fields})).status_code == 403
            csrf = await login(http, site.password)
            second = await login(other, site.password)
            require(csrf != second, "Authenticated sessions share a form token")
            for path in ("/panel/confirm", "/panel/action", "/panel/logout"):
                for fields in ({}, {"csrf": second}, {"csrf": pre}):
                    assert (await http.post(path, data={"action": "doctor", **fields})).status_code == 403
            assert (await http.post("/panel/action", data={"csrf": csrf, "action": "doctor"})).status_code >= 400
            assert not site.calls
            cookie = http.cookies.get(COOKIE)
            assert (await http.post("/panel/logout", data={"csrf": csrf})).status_code in (302, 303)
            stale = await http.get(
                "/panel",
                headers={"Cookie": f"{COOKIE}={cookie}"},
                follow_redirects=True,
            )
            assert stale.url.path == LOGIN

    asyncio.run(run())


def test_host_is_local_with_exact_configured_port_even_before_login(
    site: Fixture,
) -> None:
    async def run() -> None:
        async with site.browser() as http:
            for host in ("127.0.0.1:13016", "localhost:13016"):
                assert (await http.get(LOGIN, headers={"Host": host})).status_code == 200
            for host in (
                "localhost",
                "127.0.0.1:3005",
                "example.org:13016",
                "localhost.example.org:13016",
            ):
                res = await http.get(LOGIN, headers={"Host": host})
                assert res.status_code in (400, 403)
                require(not res.headers.get("set-cookie"), "Invalid Host reached sign-in")
            res = await http.get(
                LOGIN,
                headers=[("Host", "localhost:13016"), ("Host", "example.org:13016")],
            )
            assert res.status_code in (400, 403)
            csrf = await login(http, site.password)
            res = await http.post(
                "/panel/confirm",
                data={"csrf": csrf, "action": "doctor"},
                headers={"Host": "example.org:13016"},
            )
            assert res.status_code in (400, 403)
            assert not site.calls

    asyncio.run(run())


def test_postgres_outage_renders_units_disk_and_escaped_journal(site: Fixture) -> None:
    async def run() -> None:
        async with site.browser() as http:
            await login(http, site.password)
            for name, values in {
                "overview": ("Database unreachable",), "status": ("brainlite.service", "active", "running", "08:31:00"),
                "health": ("Database unreachable", "&lt;fixture-note&gt;"), "storage": ("Database unreachable", "GiB free, floor"),
                "clients": ("Database unreachable",), "activity": ("No samples",),
                "config": ("Effective configuration",), "controls": ("Services",),
            }.items():
                page = await http.get(views.section_url(name))
                assert page.status_code == 200
                for value in values:
                    require(value.lower() in page.text.lower(), f"{name} lacks {value}")
                require("<fixture-note>" not in page.text and site.config["db"]["dsn"] not in page.text,
                        "Private data or unescaped markup appeared on the panel")

    asyncio.run(run())


def test_session_expires_server_side_after_twelve_hours(site: Fixture, monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        clock = 100_000.0
        monkeypatch.setattr(panel, "monotonic", lambda: clock)
        async with site.browser() as http:
            await login(http, site.password)
            clock += 43_199
            assert (await http.get("/panel")).status_code == 200
            clock += 2
            expired = await http.get("/panel", follow_redirects=True)
            assert expired.url.path == LOGIN

    asyncio.run(run())


UNIT_COMMANDS = [
    (
        f"{verb}-{process}",
        "",
        (*SYSTEMCTL, "--no-ask-password", verb, unit),
        True,
    )
    for verb in ("start", "stop", "restart")
    for process, unit in (
        ("api", "brainlite.service"),
        ("worker", "brainlite-worker.service"),
    )
]
CONTROL_CASES = UNIT_COMMANDS + [
    (
        "doctor",
        "",
        (
            *SYSTEMCTL,
            "--no-ask-password",
            "--no-block",
            "start",
            "brainlite-doctor.service",
        ),
        False,
    ),
    (
        "backup",
        "",
        (
            *SYSTEMCTL,
            "--no-ask-password",
            "--no-block",
            "start",
            "brainlite-backup.service",
        ),
        False,
    ),
    ("retry-all", "", (CLI, "jobs", "retry", "--failed"), True),
    ("retry-one", "72", (CLI, "jobs", "retry", "--id", "72"), True),
    ("embed-missing", "", (CLI, "reindex", "--embed-missing"), True),
    ("publish", "", (CLI, "git", "commit-now"), True),
    ("repair", "", (CLI, "repair", "files"), True),
    ("revoke-client", CLIENT, (CLI, "client", "revoke", "--", CLIENT), False),
    (
        "revoke-client-tokens",
        CLIENT,
        (CLI, "client", "revoke-tokens", "--", CLIENT),
        False,
    ),
    ("revoke-token", CLIENT, (CLI, "token", "revoke", "--", CLIENT), False),
]


@pytest.mark.parametrize("action,target,argv,manual", CONTROL_CASES, ids=[case[0] for case in CONTROL_CASES])
def test_each_control_confirms_exact_command_and_records_action(
    site: Fixture,
    capsys: pytest.CaptureFixture[str],
    action: str,
    target: str,
    argv: tuple[str, ...],
    manual: bool,
) -> None:
    async def run() -> None:
        async with site.browser() as http:
            csrf = await login(http, site.password)
            if manual:
                missing_reason = await http.post(
                    "/panel/confirm", data={"csrf": csrf, "action": action, "target": target}
                )
                assert missing_reason.status_code == 400
                assert not site.calls and not site.soak.exists()
            preview = await http.post(
                "/panel/confirm",
                data={
                    "csrf": csrf,
                    "action": action,
                    "target": target,
                    "reason": REASON if manual else "",
                },
            )
            assert preview.status_code == 200
            assert not site.calls and not site.soak.exists()
            fields = Inputs(preview.text)
            data = {"csrf": fields.single("csrf"), "intent": fields.single("intent")}
            response = await http.post("/panel/action", data=data)
            assert response.status_code in (200, 302, 303)
            assert site.calls == [argv]
            assert (await http.post("/panel/action", data=data)).status_code >= 400
            assert site.calls == [argv]
            output = capsys.readouterr()
            audit = f"panel:{action}"
            events = [line for line in (output.out + output.err).splitlines() if audit + " " in line]
            if target:
                audit += " target=" + json.dumps(target, ensure_ascii=False)
            assert len(events) == 2
            assert events[0].endswith(audit + " confirmed")
            assert events[1].endswith(audit + " exit=0")
            if manual:
                lines = site.soak.read_text().splitlines()
                assert sum(REASON in line and action in line for line in lines) == 1
            else:
                assert not site.soak.exists()

    asyncio.run(run())


def test_confirmed_intent_is_bound_to_owner_session(site: Fixture) -> None:
    async def run() -> None:
        async with site.browser() as owner, site.browser() as other:
            csrf = await login(owner, site.password)
            other_csrf = await login(other, site.password)
            preview = await owner.post("/panel/confirm", data={"csrf": csrf, "action": "doctor"})
            assert preview.status_code == 200
            intent = Inputs(preview.text).single("intent")
            assert (await other.post("/panel/action", data={"csrf": other_csrf, "intent": intent})).status_code >= 400
            assert not site.calls
            # Even if the browser resends editable controls, the confirmed command is authoritative.
            res = await owner.post(
                "/panel/action",
                data={
                    "csrf": csrf,
                    "intent": intent,
                    "action": "backup",
                    "target": "brainlite-backup.service",
                },
            )
            if res.status_code < 400:
                assert site.calls == [
                    (
                        *SYSTEMCTL,
                        "--no-ask-password",
                        "--no-block",
                        "start",
                        "brainlite-doctor.service",
                    )
                ]
            else:
                assert not site.calls

    asyncio.run(run())


def test_panel_rejects_unlisted_actions_units_bad_job_ids_and_empty_fix_reason(
    site: Fixture,
) -> None:
    async def run() -> None:
        async with site.browser() as http:
            csrf = await login(http, site.password)
            for action, target, reason in (
                ("configure", "", ""),
                ("import-gbrain", "", ""),
                ("migrate", "", ""),
                ("set-password", "", ""),
                ("start-api", "other.service", ""),
                ("retry-one", "0", REASON),
                ("retry-one", "9223372036854775808", REASON),
                ("restart-worker", "", "   "),
                ("revoke-client", "", ""),
            ):
                res = await http.post(
                    "/panel/confirm",
                    data={
                        "csrf": csrf,
                        "action": action,
                        "target": target,
                        "reason": reason,
                    },
                )
                assert res.status_code >= 400, action
            assert not site.calls
            assert not site.soak.exists()

    asyncio.run(run())


def test_manual_fix_requires_writable_soak_report(site: Fixture) -> None:
    async def run() -> None:
        site.soak.mkdir()  # The configured report cannot be opened for append.
        async with site.browser() as http:
            csrf = await login(http, site.password)
            preview = await http.post(
                "/panel/confirm",
                data={"action": "publish", "csrf": csrf, "reason": REASON},
            )
            assert preview.status_code == 200
            res = await http.post(
                "/panel/action",
                data={"csrf": csrf, "intent": Inputs(preview.text).single("intent")},
            )
            assert res.status_code >= 400
            assert not site.calls

    asyncio.run(run())


def test_rate_limits_survive_database_outage(site: Fixture, monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        clock = 100_000.0
        monkeypatch.setattr(panel, "monotonic", lambda: clock)
        for n in range(4):
            async with site.browser(f"127.0.0.{n + 1}") as http:
                csrf = Inputs((await http.get(LOGIN)).text).single("csrf")
                for _attempt in range(5):
                    assert (await http.post(LOGIN, data={"csrf": csrf, "password": "incorrect"})).status_code == 401
                assert (await http.post(LOGIN, data={"csrf": csrf, "password": site.password})).status_code == 429
        async with site.browser("127.0.0.5") as http:
            csrf = Inputs((await http.get(LOGIN)).text).single("csrf")
            assert (await http.post(LOGIN, data={"csrf": csrf, "password": site.password})).status_code == 429
            clock += 3601
            await login(http, site.password)

    asyncio.run(run())


def test_panel_routes_absent_on_api(site: Fixture) -> None:
    from brainlite.app import create_app

    async def run() -> None:
        # Exercise the real API router without starting its lifespan or touching a live database.
        transport = httpx2.ASGITransport(create_app(site.config))
        async with httpx2.AsyncClient(base_url="http://127.0.0.1:3005", transport=transport, trust_env=False) as http:
            for path in (
                *(views.section_url(name) for name in views.SECTIONS),
                LOGIN,
                "/panel/confirm",
                "/panel/action",
                "/panel/logout",
            ):
                for method in ("GET", "POST"):
                    assert (await http.request(method, path)).status_code == 404, (
                        method,
                        path,
                    )

    asyncio.run(run())


def auth_fixture_dsn() -> str:
    fixture = Path("/srv/brainlite/stage2-auth/brainlite.toml")
    if os.environ.get("BRAINLITE_STAGE2_CONTRACT") != "1" or not fixture.exists():
        pytest.skip("Requires the dedicated auth fixture from tests/full-suite")
    dsn = load_config(fixture)["db"]["dsn"]
    options = conninfo_to_dict(dsn)
    require(
        options.get("dbname") == "brainlite_s2auth" and options.get("host") == "/var/run/postgresql",
        "Expected a local isolated database",
    )
    return dsn


def test_panel_shows_clone_credentials_and_isolates_oauth_failure_ledger(
    site: Fixture,
) -> None:
    dsn = auth_fixture_dsn()
    ip = "127.47.32.19"
    name = "panel-fixture-" + secrets.token_hex(6)
    site.config["db"]["dsn"] = dsn
    site.app = panel.create_panel(site.config)

    async def run() -> None:
        async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as db:
            require(
                await (await db.execute("SELECT current_database()")).fetchone() == ("brainlite_s2auth",),
                "Expected the dedicated auth database",
            )
            try:
                await db.execute(
                    "INSERT INTO api_tokens(token_hash,name,scopes,write_source,read_sources,last_used_at) "
                    "VALUES(%s,%s,ARRAY['read'],'default',ARRAY['crypt'],'2026-11-11 05:09:07+00')",
                    (secrets.token_hex(32), name),
                )
                await db.execute(
                    "INSERT INTO login_failures(ip) SELECT %s FROM generate_series(1,20)",
                    (ip,),
                )
                async with site.browser(ip) as http:
                    preauth = Inputs((await http.get(LOGIN)).text).single("csrf")
                    wrong = await http.post(LOGIN, data={"csrf": preauth, "password": "incorrect"})
                    assert wrong.status_code == 401
                    await login(http, site.password)
                    storage = await http.get("/panel/storage?show=sources")
                    assert storage.status_code == 200 and "Superseded pages" in storage.text and ">Superseded<" in storage.text
                    page = await http.get("/panel/clients?show=clients")
                    assert page.status_code == 200
                    require(
                        "Database unreachable" not in page.text and name in page.text,
                        "Healthy client list missing",
                    )
                    row = next((row for row in page.text.split("</tr>") if f"<td>{name}</td>" in row), "")
                    for value in (
                        "<td>static</td>",
                        "<td>read</td>",
                        "<td>crypt</td>",
                        '<td class="num">1</td>',
                        'title="2026-11-11 05:09:07+00:00">11 Nov 05:09</time>',
                    ):
                        require(value in row, f"Credential row lacks {value}")
                ledger = await (await db.execute("SELECT count(*) FROM login_failures WHERE ip=%s", (ip,))).fetchone()
                assert ledger == (20,)
            finally:
                await db.execute("DELETE FROM login_failures WHERE ip=%s", (ip,))
                await db.execute("DELETE FROM api_tokens WHERE name=%s", (name,))

    asyncio.run(run())


def test_storage_counts_only_live_superseded_pages_per_source() -> None:
    from brainlite.operations_cli import database_storage

    dsn = auth_fixture_dsn()

    async def run() -> None:
        async with await psycopg.AsyncConnection.connect(dsn) as db:
            await db.execute("CREATE TEMP TABLE sources (id text, pending_writes int)")
            await db.execute("CREATE TEMP TABLE pages (id int, source_id text, frontmatter jsonb, content_bytes int, deleted_at timestamptz)")
            await db.execute("INSERT INTO sources VALUES ('one',0),('two',0),('empty',0)")
            await db.execute("""INSERT INTO pages VALUES
                (1,'one','{"superseded_by":"other"}',1,NULL), (2,'one','{"status":"superseded"}',1,NULL),
                (3,'one','{"status":"superseded","superseded_by":"other"}',1,NULL),
                (4,'two','{"status":"current"}',1,NULL), (5,'two','{"status":"superseded"}',1,now())""")
            rows = (await database_storage(db, all_relations=True))["sources"]
            assert {row["id"]: row["superseded"] for row in rows} == {"one": 3, "two": 0, "empty": 0}

    asyncio.run(run())
