"""ASGI adapter for service client credentials and the OAuth metadata extension."""
from __future__ import annotations

import base64
import binascii
import json
from typing import TYPE_CHECKING
from urllib.parse import parse_qsl, unquote_plus

from mcp.server.auth.provider import TokenError
from starlette.datastructures import MutableHeaders
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.types import ASGIApp, Message, Receive, Scope, Send

if TYPE_CHECKING:
    from .auth import Provider


async def limited_body(request: Request) -> bytes:
    body = bytearray()
    async for part in request.stream():
        if len(part) + len(body) > 8192:
            raise ValueError("form exceeds maximum size")
        body.extend(part)
    return bytes(body)


def form_values(body: bytes) -> dict[str, str]:
    fields = parse_qsl(body.decode("utf-8"), keep_blank_values=True, max_num_fields=64)
    values = dict(fields)
    if len(values) != len(fields):
        raise ValueError("duplicate form fields")
    return values


def _basic(header: str) -> tuple[str, str]:
    method, _, text = header.partition(" ")
    if method.lower() != "basic":
        raise ValueError("invalid credentials")
    raw = base64.b64decode(text, validate=True).decode("utf-8")
    cid, separator, secret = raw.partition(":")
    if not separator:
        raise ValueError("invalid credentials")
    return unquote_plus(cid), unquote_plus(secret)


class ServiceTokenMiddleware:
    def __init__(self, app: ASGIApp, provider: Provider):
        self.app = app
        self.provider = provider

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        path, method = scope["path"], scope["method"]
        if path == "/.well-known/oauth-authorization-server" and method == "GET":
            start: Message = {}
            body = bytearray()

            async def extend(message: Message) -> None:
                if message["type"] == "http.response.start":
                    start.update(message)
                    return
                body.extend(message.get("body", b""))
                if not message.get("more_body"):
                    if start["status"] == 200:
                        data = json.loads(body)
                        for field, value in (("grant_types_supported", "client_credentials"),
                                             ("token_endpoint_auth_methods_supported", "none")):
                            supported = data.setdefault(field, [])
                            if value not in supported:
                                supported.append(value)
                        updated = json.dumps(data, separators=(",", ":")).encode()
                    else:
                        updated = bytes(body)
                    MutableHeaders(scope=start)["content-length"] = str(len(updated))
                    await send(start)
                    await send({"type": "http.response.body", "body": updated})

            await self.app(scope, receive, extend)
            return
        if path != "/token" or method != "POST":
            await self.app(scope, receive, send)
            return
        req = Request(scope, receive=receive)
        try:
            body_bytes = await limited_body(req)
        except ValueError:
            await Response(status_code=413)(scope, receive, send)
            return
        fields = parse_qsl(body_bytes.decode("utf-8", errors="replace"), keep_blank_values=True)
        if ("grant_type", "client_credentials") not in fields:
            sent = False
            async def replay() -> Message:
                nonlocal sent
                if sent:
                    return await receive()
                sent = True
                return {"type": "http.request", "body": body_bytes, "more_body": False}

            await self.app(scope, replay, send)
            return
        headers = {"Cache-Control": "no-store", "Pragma": "no-cache"}
        form = dict(fields)
        if len(form) != len(fields):
            await JSONResponse({"error": "invalid_request"}, status_code=400, headers=headers)(scope, receive, send)
            return
        try:
            cid, secret = form.get("client_id", ""), form.get("client_secret", "")
            auth = req.headers.get("authorization")
            if auth:
                basic_cid, basic_secret = _basic(auth)
                if secret or (cid and cid != basic_cid):
                    raise ValueError("invalid credentials")
                cid, secret = basic_cid, basic_secret
            token = await self.provider.service_token(cid, secret, form.get("scope"), form.get("resource"))
            if not token:
                raise ValueError("invalid credentials")
            response = JSONResponse(token.model_dump(mode="json", exclude_none=True), headers=headers)
        except (ValueError, binascii.Error):
            response = JSONResponse({"error": "invalid_client"}, status_code=401, headers=headers)
        except TokenError as exc:
            response = JSONResponse({"error": exc.error}, status_code=400, headers=headers)
        await response(scope, receive, send)
