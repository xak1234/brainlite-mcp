"""Owner control panel served only on its own loopback port."""
from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from hmac import compare_digest
from pathlib import Path
from secrets import token_urlsafe
from time import monotonic
from typing import Any

import uvicorn
from starlette.applications import Starlette
from starlette.exceptions import HTTPException
from starlette.middleware import Middleware
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import HTMLResponse, RedirectResponse, Response
from starlette.routing import Route

from .auth import login_limited, owner_password_status
from .auth_http import form_values, limited_body
from .host import systemctl
from .metrics import RANGES
from .operations_cli import reports_dir
from .panel_dials import STYLE as DIAL_STYLE
from .panel_views import DETAILS, SECTIONS, STYLE, View, esc, render_view, section_url

PANEL_COOKIE = "brainlite_panel"


@dataclass(slots=True)
class Session:
    sid: str
    csrf: str
    authenticated: bool
    expires: float
    pending: tuple[str, str, str, str] | None = None

    def set_cookie(self, response: Response) -> None:
        response.set_cookie(PANEL_COOKIE, self.sid, path="/panel", httponly=True, samesite="strict",
                            max_age=43200 if self.authenticated else 600)


class PanelAuth:
    def __init__(self) -> None:
        self.sessions: dict[str, Session] = {}
        self.verifying = asyncio.Lock()
        self.failures: list[tuple[str, float]] = []

    def new(self, authenticated: bool = False) -> Session:
        now = monotonic()
        for key in [s.sid for s in self.sessions.values() if s.expires <= now]:
            del self.sessions[key]
        if len(self.sessions) >= 256:
            oldest = next((s for s in self.sessions.values() if not s.authenticated), None)
            if oldest is None:
                raise HTTPException(429, "Too many sessions. Try again later.")
            self.drop(oldest)
        session = Session(token_urlsafe(32), token_urlsafe(32), authenticated,
                          now + (43200 if authenticated else 600))
        self.sessions[session.sid] = session
        return session

    def get(self, request: Request) -> Session | None:
        session = self.sessions.get(request.cookies.get(PANEL_COOKIE, ""))
        if session and session.expires <= monotonic():
            self.drop(session)
            return None
        return session

    def drop(self, session: Session) -> None:
        session.expires = 0
        self.sessions.pop(session.sid, None)

    async def check_password(self, password: str, ip: str = "127.0.0.1") -> int:
        async with self.verifying:
            now = monotonic()
            self.failures = [(addr, at) for addr, at in self.failures if now - at < 3600]
            if login_limited(self.failures, ip, now):
                return 429
            status = await owner_password_status(password)
            if status == 401:
                self.failures.append((ip, now))
            return status

def host_allowed(request: Request, port: int) -> bool:
    hosts = request.headers.getlist("host")
    return len(hosts) == 1 and hosts[0].lower() in {f"localhost:{port}", f"127.0.0.1:{port}"}

async def post_fields(request: Request, session: Session | None) -> dict[str, str]:
    if session is None:
        raise HTTPException(403, "Sign in to continue.")
    try:
        fields = form_values(await limited_body(request))
    except ValueError:
        raise HTTPException(400, "Invalid form.") from None
    token = fields.pop("csrf", "")
    if session.expires <= monotonic() or not token.isascii() or not compare_digest(session.csrf, token):
        raise HTTPException(403, "Invalid form token.")
    return fields


# Confirmed actions have one fixed executable and argument list. Targets are always data.
CLI = str(Path(sys.executable).with_name("brainlite"))
SYSTEMCTL = (*systemctl(), "--no-ask-password")
ACTIONS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    f"{verb}-{role}": (f"{verb.title()} {title}", "", (*SYSTEMCTL, verb, unit))
    for verb in ("start", "stop", "restart")
    for role, title, unit in (("api", "API", "brainlite.service"), ("worker", "worker", "brainlite-worker.service"))
}
ACTIONS.update({
    "doctor": ("Run doctor", "", (*SYSTEMCTL, "--no-block", "start", "brainlite-doctor.service")),
    "backup": ("Run backup", "", (*SYSTEMCTL, "--no-block", "start", "brainlite-backup.service")),
    "retry-all": ("Retry all failed jobs", "", (CLI, "jobs", "retry", "--failed")),
    "retry-one": ("Retry one failed job", "Job ID", (CLI, "jobs", "retry", "--id")),
    "embed-missing": ("Queue missing embeddings", "", (CLI, "reindex", "--embed-missing")),
    "publish": ("Publish pending writes", "", (CLI, "git", "commit-now")),
    "repair": ("Repair files", "", (CLI, "repair", "files")),
    "revoke-client": ("Revoke a client", "Client ID", (CLI, "client", "revoke", "--")),
    "revoke-client-tokens": ("Revoke a client's tokens", "Client ID", (CLI, "client", "revoke-tokens", "--")),
    "revoke-token": ("Revoke a static token", "Token name", (CLI, "token", "revoke", "--")),
})
MANUAL = {"start-api", "stop-api", "restart-api", "start-worker", "stop-worker", "restart-worker", "retry-all", "retry-one", "embed-missing", "publish", "repair"}

def action_argv(action: str, target: str) -> tuple[str, ...]:
    if action not in ACTIONS:
        raise ValueError("Unknown control.")
    _, field, argv = ACTIONS[action]
    if field:
        if not target.strip() or len(target) > 512 or not target.isprintable():
            raise ValueError(f"Enter a valid {field.lower()}.")
        if action == "retry-one" and (not target.isascii() or not target.isdecimal()
                                      or len(target) > 19 or not 0 < int(target) <= 2**63 - 1):
            raise ValueError("Enter a positive job ID.")
        return (*argv, target)
    if target:
        raise ValueError("This control takes no target.")
    return argv

async def _run_command(argv: tuple[str, ...]) -> int:
    proc = await asyncio.create_subprocess_exec(*argv, stdin=asyncio.subprocess.DEVNULL,
                                                stdout=asyncio.subprocess.DEVNULL,
                                                stderr=asyncio.subprocess.DEVNULL, start_new_session=True)
    try:
        return await asyncio.wait_for(proc.wait(), 300)
    finally:
        if proc.returncode is None:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            await proc.wait()

def action_reason(action: str, reason: str) -> str:
    if action in MANUAL and (not reason.strip() or len(reason) > 240 or not reason.isprintable()):
        raise ValueError("Enter a single-line reason (up to 240 characters) for the manual-fix log.")
    return reason.strip() if action in MANUAL else ""

def append_soak(path: Path, entry: str) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "a", encoding="utf-8") as report:
        report.write(entry)
        report.flush()
        os.fsync(report.fileno())

async def execute_action(config: dict[str, Any], action: str, target: str, reason: str) -> int:
    argv = action_argv(action, target)
    reason = action_reason(action, reason)
    stamp = datetime.now(UTC).isoformat(timespec="seconds")
    event = f"panel:{action}" + (f" target={json.dumps(target, ensure_ascii=False)}" if target else "")
    print(f"{stamp} {event} confirmed", flush=True)
    try:
        if action in MANUAL:
            entry = f"- {stamp} | panel:{action}{' ' + target if action == 'retry-one' else ''} | {reason}\n"
            await asyncio.to_thread(append_soak, reports_dir(config) / "soak.md", entry)
        code = await _run_command(argv)
    except TimeoutError:
        code = 124
    except OSError:
        code = 1
    print(f"{datetime.now(UTC).isoformat(timespec='seconds')} {event} exit={code}", flush=True)
    return code

def token_field(session: Session) -> str:
    return f'<input type="hidden" name="csrf" value="{session.csrf}">'

def screen(title: str, body: str, status: int = 200, session: Session | None = None, nav: str = "", refresh: int = 0) -> HTMLResponse:
    logout = (f'<form method="post" action="/panel/logout">{token_field(session)}<button>Sign out</button></form>'
              if session and session.authenticated else "")
    meta = f'<meta http-equiv="refresh" content="{refresh}">' if refresh else ""
    return HTMLResponse(f'<!doctype html><html lang="en"><head><meta charset="utf-8">'
                        f'<meta name="viewport" content="width=device-width,initial-scale=1">{meta}<title>{esc(title)} · brainlite</title>'
                        f'<style>{STYLE}{DIAL_STYLE}</style></head><body><header><a class="brand" href="/panel">brainlite</a>{nav}{logout}</header>'
                        f'<main><h1>{esc(title)}</h1>{body}</main></body></html>', status_code=status)

CONTROL_GROUPS = {
    "services": tuple(name for name in ACTIONS if name.endswith(("-api", "-worker"))),
    "jobs": ("retry-one", "retry-all", "embed-missing"),
    "maintenance": ("doctor", "backup", "repair", "publish"),
    "credentials": ("revoke-client", "revoke-client-tokens", "revoke-token"),
}

def controls(session: Session, group: str) -> str:
    forms = []
    for action in CONTROL_GROUPS[group]:
        label, field, _ = ACTIONS[action]
        target = f'<label>{esc(field)}<input name="target" required maxlength="512"></label>' if field else ""
        reason = '<label>Reason for the manual-fix log<input name="reason" required maxlength="240"></label>' if action in MANUAL else ""
        forms.append(f'<form class="action" method="post" action="/panel/confirm" id="control-{action}">{token_field(session)}'
                     f'<input type="hidden" name="action" value="{action}">{target}{reason}<button>{esc(label)}…</button></form>')
    links = "".join(f'<a href="?group={name}"' + (' aria-current="true"' if name == group else '') +
                    f'>{name.title()}</a>' for name in CONTROL_GROUPS)
    return (f'<nav class="selector" aria-label="Control group">{links}</nav><article class="reading wide"><h3>{group.title()}</h3>'
            f'<div class="actions">{"".join(forms)}</div></article>')

def create_panel(config: dict[str, Any]) -> Starlette:
    auth = PanelAuth()
    rendering = asyncio.Lock()
    async def guard(request: Request, call_next: RequestResponseEndpoint) -> Response:
        response = await call_next(request) if host_allowed(request, config["panel"]["port"]) else Response("Invalid Host.", 403, media_type="text/plain")
        response.headers.update({"Cache-Control": "no-store", "X-Frame-Options": "DENY", "X-Content-Type-Options": "nosniff",
                                 "Referrer-Policy": "no-referrer", "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'"})
        return response

    async def login(request: Request) -> Response:
        session = auth.get(request)
        status, message = 200, ""
        if request.method == "POST":
            fields = await post_fields(request, session)
            if session is None or session.authenticated or set(fields) != {"password"}:
                raise HTTPException(400, "Invalid sign-in form.")
            status = await auth.check_password(fields["password"], request.client.host if request.client else "127.0.0.1")
            if auth.get(request) is not session:
                raise HTTPException(403, "Reopen the sign-in form.")
            if status == 200:
                auth.drop(session)
                response = RedirectResponse("/panel", 303)
                auth.new(authenticated=True).set_cookie(response)
                return response
            message = {401: "Incorrect password. Try again.", 429: "Too many attempts. Try again later.",
                       503: "Set the owner password from the CLI before signing in."}[status]
        if session and session.authenticated:
            return RedirectResponse("/panel", 303)
        session = session or auth.new()
        body = (f'<div class="login"><p role="status" class="notice">{message}</p><form method="post" action="/panel/login">{token_field(session)}'
                '<label>Owner password<input type="password" name="password" autocomplete="current-password" required autofocus></label>'
                '<button>Sign in</button></form></div>')
        page = screen("Owner sign-in", body, status)
        session.set_cookie(page)
        return page

    async def home(request: Request) -> Response:
        if request.url.path == "/":
            return RedirectResponse("/panel", 303)
        session = auth.get(request)
        if not session or not session.authenticated:
            return RedirectResponse("/panel/login", 303)

        span = request.query_params.get("range", "24h")
        if span not in RANGES:
            raise HTTPException(400, "Choose 24h, 7d, 30d or 1y.")
        name = request.url.path.rsplit("/", 1)[-1]
        name = "overview" if name == "panel" else name
        show = request.query_params.get("show", "")
        if "show" in request.query_params and (len(request.query_params.getlist("show")) != 1 or show not in DETAILS.get(name, set())):
            raise HTTPException(400, "Unknown detail.")
        group = request.query_params.get("group", "services")
        if name == "controls" and group not in CONTROL_GROUPS:
            raise HTTPException(400, "Unknown control group.")
        tabs = "".join(f'<a href="{section_url(key)}"' + (' aria-current="page"' if key == name else '') +
                       f'>{label}</a>' for key, label in SECTIONS.items())
        view = View(name, span, show, "history" if name == "activity" or "range" in request.query_params or show == "comparison" else "now")
        async with rendering:
            if name == "controls":
                view.cards.append(controls(session, group))
            else:
                await render_view(view, config)
        return screen(SECTIONS[name], view.html(), session=session, nav=f'<nav class="tabs" aria-label="Sections">{tabs}</nav>',
                      refresh=15 if name == "status" and not show else 0)

    async def control(request: Request) -> Response:
        session = auth.get(request)
        if not session or not session.authenticated:
            raise HTTPException(403, "Sign in to continue.")
        fields = await post_fields(request, session)
        path = request.url.path
        if path == "/panel/logout":
            auth.drop(session)
            response = RedirectResponse("/panel/login", 303)
            response.delete_cookie(PANEL_COOKIE, path="/panel", httponly=True, samesite="strict")
            return response
        back = '<p><a href="/panel/controls">Return to controls</a></p>'
        if path == "/panel/confirm":
            if set(fields) - {"action", "target", "reason"}:
                raise HTTPException(400, "Unexpected form field.")
            action, target = fields.get("action", ""), fields.get("target", "")
            try:
                action_argv(action, target)
                reason = action_reason(action, fields.get("reason", ""))
            except ValueError as exc:
                raise HTTPException(400, str(exc)) from None
            intent = token_urlsafe(32)
            session.pending = (action, target, reason, intent)
            facts = "".join(f"<div><dt>{k}</dt><dd>{esc(v)}</dd></div>" for k, v in (("Target", target), ("Reason", reason)) if v)
            form = ('<div class="login"><p>Runs on the server as soon as you confirm.</p>' + (f'<dl class="kv">{facts}</dl>' if facts else "") +
                    f'<form method="post" action="/panel/action">{token_field(session)}<input type="hidden" name="intent" value="{intent}">'
                    f'<button>Confirm {esc(ACTIONS[action][0].lower())}</button></form>{back}</div>')
            return screen(ACTIONS[action][0], form, session=session)
        pending, intent = session.pending, fields.get("intent", "")
        if set(fields) != {"intent"} or not pending or not intent.isascii() or not compare_digest(pending[3], intent):
            raise HTTPException(403, "Confirm this action first.")
        session.pending = None
        action, target, reason, _ = pending
        code = await execute_action(config, action, target, reason)
        result = "Requested" if action in {"doctor", "backup"} else "Completed"
        if code:
            result = "Timed out. Check the unit or job for its outcome" if code == 124 else f"Failed (exit {code})"
        return screen(ACTIONS[action][0], f'<div class="login"><p role="status">{result}.</p>{back}</div>', 502 if code else 200, session)

    routes = [Route("/", home), Route("/panel", home), Route("/panel/login", login, methods=["GET", "POST"])]
    routes.extend(Route(section_url(name), home) for name in SECTIONS if name != "overview")
    routes.extend(Route("/panel/" + name, control, methods=["POST"]) for name in ("logout", "confirm", "action"))
    return Starlette(routes=routes, middleware=[Middleware(BaseHTTPMiddleware, dispatch=guard)], max_body_size=16384)

def serve(config: dict[str, Any]) -> None:
    uvicorn.run(create_panel(config), host="127.0.0.1", port=config["panel"]["port"], proxy_headers=False, access_log=False)
