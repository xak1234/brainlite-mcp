"""OAuth provider for the pinned MCP SDK and database-backed bearer verification."""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import os
import re
import secrets
import time
import uuid
from collections import OrderedDict
from html import escape
from typing import Any
from urllib.parse import SplitResult, quote, urlsplit

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError
from mcp.server.auth.provider import (
    AccessToken, AuthorizationCode, AuthorizationParams, AuthorizeError, OAuthAuthorizationServerProvider,
    RefreshToken, TokenError, construct_redirect_uri,
)
from mcp.shared.auth import OAuthClientInformationFull, OAuthToken
from psycopg import AsyncConnection
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool
from starlette.exceptions import HTTPException
from starlette.requests import Request
from starlette.responses import HTMLResponse, Response

from .auth_http import ServiceTokenMiddleware as ServiceTokenMiddleware
from .auth_http import form_values, limited_body

Client = OAuthClientInformationFull
LOGIN_HEADERS = {
    "Cache-Control": "no-store", "X-Frame-Options": "DENY",
    "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'",
}
LOGIN_PAGE = "<!doctype html><meta charset=utf-8><title>brainlite login</title>"
EXPIRED_LOGIN = "This sign-in link has expired or has already been used. Start a new sign-in from your connector."


def _login_message(status: int, message: str, headers: dict[str, str] = LOGIN_HEADERS) -> HTMLResponse:
    return HTMLResponse(LOGIN_PAGE + f"<p>{escape(message)}</p>", status_code=status, headers=headers)


def _login_headers(redirect: SplitResult) -> dict[str, str]:
    authority = redirect.netloc.rpartition("@")[2].lower()
    headers = LOGIN_HEADERS.copy()
    # A registered URI can use a native app scheme. Only a literal host and port
    # may become a CSP source. Opaque callbacks have no origin to add.
    if redirect.scheme and re.fullmatch(r"(?:[a-z0-9.-]+|\[[0-9a-f:.]+\])(?::[0-9]+)?", authority):
        headers["Content-Security-Policy"] += f" {redirect.scheme}://{authority}"
        # Browsers apply form-action to every redirect after the POST. Relays such as
        # Google's oauth-redirect host forward the code on to another https origin.
        if redirect.scheme == "https":
            headers["Content-Security-Policy"] += " https:"
    return headers


def _login_form(name: str, host: str, headers: dict[str, str], *, wrong_password: bool = False) -> HTMLResponse:
    message = "<p>Incorrect password. Try again.</p>" if wrong_password else ""
    return HTMLResponse(
        LOGIN_PAGE + f"<h1>Authorize {escape(name)}</h1><p>Return to {escape(host)}</p>{message}"
        '<form method="post"><label>Owner password '
        '<input type="password" name="password" autocomplete="current-password" required></label> '
        '<button type="submit">Authorize</button></form>', status_code=401 if wrong_password else 200, headers=headers)


def digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def login_limited(last_hour: list[tuple[str, float]], ip: str, now: float) -> bool:
    return len(last_hour) >= 20 or sum(addr == ip and now - at < 900 for addr, at in last_hour) >= 5


async def owner_password_status(password: str) -> int:
    from .config import env_value
    encoded = env_value("BRAINLITE_OWNER_PASSWORD_HASH")
    if not encoded.startswith("$argon2id$"):
        return 503
    try:
        valid = bool(password) and await asyncio.to_thread(PasswordHasher().verify, encoded, password)
    except (VerificationError, InvalidHashError):
        valid = False
    return 200 if valid else 401


async def owner_login_status(db: AsyncConnection[Any], ip: str, password: str) -> int:
    await db.execute("SELECT pg_advisory_xact_lock(102958381, 4)")
    rows = await (await db.execute("""SELECT ip, extract(epoch FROM now()-at)::float8
        FROM login_failures WHERE at>now()-interval '1 hour' ORDER BY at DESC LIMIT 20""")).fetchall()
    now = time.monotonic()
    recent = [(addr, now - age) for addr, age in rows]
    if login_limited(recent, ip, now):
        return 429
    status = await owner_password_status(password)
    if status == 401:
        await db.execute("INSERT INTO login_failures(ip) VALUES(%s)", (ip,))
    return status


class Provider(OAuthAuthorizationServerProvider[AuthorizationCode, RefreshToken, AccessToken]):
    def __init__(self, config: dict[str, Any], pool: AsyncConnectionPool[Any]):
        self.config = config
        self.pool = pool
        self.public_url = config["server"]["public_url"].rstrip("/")
        self.resource = self.public_url + "/mcp"
        self.cache: OrderedDict[str, tuple[float, AccessToken]] = OrderedDict()

    async def register_client(self, client_info: Client) -> None:
        info = client_info.model_dump(mode="json", exclude={"client_secret"})
        info.pop("_brainlite_last_used_at", None)
        info["token_endpoint_auth_method"] = "none"
        name = client_info.client_name or client_info.client_id
        defaults = self.config["sources"]
        grant = self.config["auth"]["client_read_sources"].get(name, defaults["default_read"])
        async with self.pool.connection() as db, db.transaction():
            # Take the registration lock before the INSERT obtains its read snapshot.
            await db.execute("SELECT pg_advisory_xact_lock(102958381, 5)")
            inserted = await db.execute("""
                INSERT INTO oauth_clients(client_id,client_name,kind,info,scopes,write_source,read_sources)
                SELECT %s,%s,'dcr',%s,%s,%s,%s WHERE NOT EXISTS (
                    SELECT 1 FROM oauth_clients WHERE kind='dcr' AND created_at>now()-interval '1 hour'
                    OFFSET 20 LIMIT 1)
            """, (client_info.client_id, name, Jsonb(info), ["read", "write"], defaults["default_write"], grant))
            if not inserted.rowcount:
                raise HTTPException(429, "Registration limit reached. Try again later.")

    async def get_client(self, client_id: str) -> Client | None:
        async with self.pool.connection() as db:
            row = await (await db.execute(
                "SELECT info - '_brainlite_last_used_at' FROM oauth_clients WHERE client_id=%s AND kind='dcr' AND revoked_at IS NULL",
                (client_id,))).fetchone()
        return Client.model_validate(row[0]) if row else None

    async def authorize(self, client: Client, params: AuthorizationParams) -> str:
        if params.resource is not None and params.resource != self.resource:
            raise AuthorizeError("invalid_target", "Unknown resource")
        txn = secrets.token_urlsafe(32)
        async with self.pool.connection() as db:
            # The client may have been retired since the SDK looked it up.
            pending = await db.execute("""INSERT INTO oauth_pending(txn,client_id,params,expires_at)
                SELECT %s,client_id,%s,now()+interval '10 minutes' FROM oauth_clients
                WHERE client_id=%s AND kind='dcr' AND revoked_at IS NULL FOR KEY SHARE""",
                (txn, Jsonb(params.model_dump(mode="json")), client.client_id))
            if not pending.rowcount:
                raise AuthorizeError("unauthorized_client", "Client registration has expired")
        return self.public_url + "/login?txn=" + txn

    async def login(self, request: Request) -> Response:
        txn = request.query_params.get("txn", "")
        if not re.fullmatch(r"[A-Za-z0-9_-]{43}", txn):
            return _login_message(400, EXPIRED_LOGIN)
        ip = request.client.host if request.client else ""
        if ip == "127.0.0.1":
            ip = request.headers.get("CF-Connecting-IP", ip)[:128]
        is_post = request.method == "POST"
        password = ""
        if is_post:
            try:
                password = form_values(await limited_body(request)).get("password", "")
            except ValueError:
                return _login_message(
                    400, "The sign-in form could not be read. Open a new sign-in from your connector.")
        async with self.pool.connection() as db, db.transaction():
            result = await db.execute("""
                SELECT p.client_id,c.client_name,p.params FROM oauth_pending p
                JOIN oauth_clients c ON c.client_id=p.client_id AND c.revoked_at IS NULL
                WHERE p.txn=%s AND p.expires_at>now() FOR UPDATE OF p FOR KEY SHARE OF c
            """, (txn,))
            row = await result.fetchone()
            if not row:
                return _login_message(400, EXPIRED_LOGIN)
            cid, name, payload = row
            redirect = urlsplit(payload["redirect_uri"])
            headers = _login_headers(redirect)
            host = redirect.hostname or ""
            if not is_post:
                return _login_form(name, host, headers)
            status = await owner_login_status(db, ip, password)
            if status == 429:
                return _login_message(
                    429, "Too many sign-in attempts. Wait and start a new sign-in from your connector.", headers)
            if status == 503:
                return _login_message(
                    503, "The owner password is not set. Ask the administrator to configure it and try again.", headers)
            if status == 401:
                return _login_form(name, host, headers, wrong_password=True)
            code = secrets.token_urlsafe(32)
            payload["family"] = str(uuid.uuid4())
            await db.execute("DELETE FROM oauth_pending WHERE txn=%s", (txn,))
            await db.execute("""INSERT INTO oauth_codes(code_hash,client_id,params,expires_at)
                VALUES(%s,%s,%s,now()+interval '5 minutes')""", (digest(code), cid, Jsonb(payload)))
            dest = construct_redirect_uri(payload["redirect_uri"], code=code, state=payload.get("state"))
        response = _login_message(302, "Sign-in complete. Return to your connector.", headers)
        response.headers["Location"] = quote(dest, safe=":/%#?=@[]!$&'()*+,;")
        return response

    @staticmethod
    async def _lock_client_grants(db: AsyncConnection[Any], cid: str) -> None:
        # A family revocation must observe every concurrent rotation that committed.
        await db.execute("SELECT client_id FROM oauth_clients WHERE client_id=%s FOR NO KEY UPDATE", (cid,))

    async def _revoke_family(self, db: AsyncConnection[Any], family: str | uuid.UUID) -> None:
        await db.execute("""UPDATE oauth_tokens SET revoked_at=now()
                         WHERE family=%s AND revoked_at IS NULL""", (family,))
        self.cache.clear()

    async def load_authorization_code(self, client: Client, authorization_code: str) -> AuthorizationCode | None:
        async with self.pool.connection() as db, db.transaction():
            row = await (await db.execute("""SELECT params,extract(epoch FROM expires_at),used_at
                FROM oauth_codes WHERE code_hash=%s AND client_id=%s""",
                (digest(authorization_code), client.client_id))).fetchone()
            if not row:
                return None
            params, expiry, used = row
            if used:
                await self._lock_client_grants(db, str(client.client_id))
                await self._revoke_family(db, params["family"])
                return None
        return AuthorizationCode(code=authorization_code, client_id=str(client.client_id),
            expires_at=float(expiry), code_challenge=params["code_challenge"], scopes=params.get("scopes") or [],
            redirect_uri=params["redirect_uri"],
            redirect_uri_provided_explicitly=params["redirect_uri_provided_explicitly"],
            resource=params.get("resource"))

    async def _issue(self, db: AsyncConnection[Any], cid: str, scopes: list[str], family: str | uuid.UUID,
                     refresh: bool) -> OAuthToken:
        access = secrets.token_urlsafe(32)
        await db.execute("""INSERT INTO oauth_tokens(token_hash,kind,client_id,scopes,family,expires_at)
            VALUES(%s,'access',%s,%s,%s,now()+interval '1 hour')""", (digest(access), cid, scopes, family))
        renewal = None
        if refresh:
            renewal = secrets.token_urlsafe(32)
            await db.execute("""INSERT INTO oauth_tokens(token_hash,kind,client_id,scopes,family,expires_at)
                VALUES(%s,'refresh',%s,%s,%s,now()+interval '30 days')""", (digest(renewal), cid, scopes, family))
        return OAuthToken(access_token=access, refresh_token=renewal, scope=" ".join(scopes), expires_in=3600)

    async def exchange_authorization_code(self, client: Client, authorization_code: AuthorizationCode) -> OAuthToken:
        key = digest(authorization_code.code)
        async with self.pool.connection() as db, db.transaction():
            await self._lock_client_grants(db, str(client.client_id))
            row = await (await db.execute("""SELECT params->>'family',used_at FROM oauth_codes
                WHERE code_hash=%s AND client_id=%s AND expires_at>now() FOR UPDATE""",
                (key, client.client_id))).fetchone()
            if row:
                family, used = row
                if used is None:
                    await db.execute("UPDATE oauth_codes SET used_at=now() WHERE code_hash=%s", (key,))
                    return await self._issue(db, str(client.client_id), authorization_code.scopes, family, True)
                await self._revoke_family(db, family)
        raise TokenError("invalid_grant", "Code is no longer valid")

    async def load_refresh_token(self, client: Client, refresh_token: str) -> RefreshToken | None:
        async with self.pool.connection() as db, db.transaction():
            row = await (await db.execute("""SELECT scopes,extract(epoch FROM expires_at),revoked_at,family
                FROM oauth_tokens WHERE kind='refresh' AND token_hash=%s AND client_id=%s""",
                (digest(refresh_token), client.client_id))).fetchone()
            if not row:
                return None
            scopes, expiry, revoked, family = row
            if revoked:
                await self._lock_client_grants(db, str(client.client_id))
                await self._revoke_family(db, family)
                return None
        return RefreshToken(token=refresh_token, client_id=str(client.client_id), scopes=scopes,
                            expires_at=int(expiry), resource=self.resource)

    async def exchange_refresh_token(self, client: Client, refresh_token: RefreshToken, scopes: list[str]) -> OAuthToken:
        key = digest(refresh_token.token)
        async with self.pool.connection() as db, db.transaction():
            await self._lock_client_grants(db, str(client.client_id))
            row = await (await db.execute("""SELECT family,revoked_at FROM oauth_tokens
                WHERE kind='refresh' AND token_hash=%s AND client_id=%s AND expires_at>now() FOR UPDATE""",
                (key, client.client_id))).fetchone()
            if row:
                family, revoked = row
                if revoked is None:
                    await db.execute("UPDATE oauth_tokens SET revoked_at=now() WHERE token_hash=%s", (key,))
                    return await self._issue(db, str(client.client_id), scopes, family, True)
                await self._revoke_family(db, family)
        raise TokenError("invalid_grant", "Refresh token is no longer valid")

    async def load_access_token(self, token: str) -> AccessToken | None:
        key = digest(token)
        now = time.monotonic()
        cached = self.cache.get(key)
        if cached and cached[0] > now:
            self.cache.move_to_end(key)
            return cached[1].model_copy(update={"token": token})
        async with self.pool.connection() as db, db.transaction():
            row = await (await db.execute("""SELECT name,scopes,write_source,read_sources
                FROM api_tokens WHERE token_hash=%s AND revoked_at IS NULL""", (key,))).fetchone()
            if row:
                cid, scopes, write_source, read_sources = row
                name, kind, expires = cid, "token", None
                await db.execute("""UPDATE api_tokens SET last_used_at=now() WHERE token_hash=%s
                    AND (last_used_at IS NULL OR last_used_at<now()-interval '1 hour')""", (key,))
            else:
                row = await (await db.execute("""SELECT c.client_id,c.client_name,t.scopes,c.write_source,
                       c.read_sources,floor(extract(epoch FROM t.expires_at))::bigint
                    FROM oauth_tokens t JOIN oauth_clients c USING(client_id)
                    WHERE t.kind='access' AND t.token_hash=%s AND t.revoked_at IS NULL
                    AND c.revoked_at IS NULL AND t.expires_at>now()""", (key,))).fetchone()
                if not row:
                    return None
                cid, name, scopes, write_source, read_sources, expires = row
                await db.execute("""UPDATE oauth_clients SET info=jsonb_set(info, '{_brainlite_last_used_at}',
                      to_jsonb(extract(epoch FROM now())))
                    WHERE client_id=%s AND revoked_at IS NULL AND (info->'_brainlite_last_used_at'
                      BETWEEN to_jsonb(extract(epoch FROM now()-interval '1 hour'))
                          AND to_jsonb(extract(epoch FROM now()))) IS NOT TRUE""", (cid,))
                kind = "oauth"
        result = AccessToken(token="", client_id=cid, scopes=scopes, expires_at=expires, resource=self.resource,
            claims=dict(name=name, auth=kind, write_source=write_source, read_sources=read_sources))
        ttl = min(60.0, expires-time.time()) if expires is not None else 60.0
        self.cache[key] = (now + ttl, result)
        self.cache.move_to_end(key)
        if len(self.cache) > 1000:
            self.cache.popitem(last=False)
        return result.model_copy(update={"token": token})

    async def revoke_token(self, token: AccessToken | RefreshToken) -> None:
        async with self.pool.connection() as db, db.transaction():
            row = await (await db.execute("""SELECT family FROM oauth_tokens
                WHERE token_hash=%s AND client_id=%s""", (digest(token.token), token.client_id))).fetchone()
            if row:
                await self._lock_client_grants(db, token.client_id)
                await self._revoke_family(db, row[0])

    async def service_token(self, cid: str, secret: str, scope: str | None, resource: str | None) -> OAuthToken | None:
        async with self.pool.connection() as db, db.transaction():
            row = await (await db.execute("""SELECT client_secret_hash,scopes FROM oauth_clients
                WHERE client_id=%s AND kind='service' AND revoked_at IS NULL""", (cid,))).fetchone()
            if not hmac.compare_digest(digest(secret), row[0] if row else "0" * 64) or not row:
                return None
            granted = scope.split() if scope is not None else row[1]
            if set(granted) - set(row[1]):
                error = TokenError("invalid_scope")
            elif resource is not None and resource != self.resource:
                error = TokenError("invalid_target")
            else:
                return await self._issue(db, cid, granted, uuid.uuid4(), False)
        raise error
