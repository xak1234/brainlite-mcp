"""Local credential administration. Clear credentials go only to exclusive files."""

from __future__ import annotations

import argparse
import fcntl
import getpass
import hashlib
import json
import os
import pwd
import secrets
import stat
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, LiteralString

import psycopg
from argon2 import PasswordHasher
from psycopg.rows import dict_row

from .config import env_path
DEFAULT_SCOPES = ["read", "write"]


def add_commands(commands: Any) -> None:
    for family in ("token", "client"):
        sub = commands.add_parser(family).add_subparsers(dest="action", required=True)
        create = sub.add_parser("add" if family == "token" else "add-service")
        create.add_argument("name")
        create.add_argument("--out", required=True, type=Path)
        create.add_argument("--scopes")
        create.add_argument("--write-source")
        create.add_argument("--read-sources")
        sub.add_parser("list")
        sub.add_parser("revoke").add_argument("name")
        if family == "client":
            sub.add_parser("revoke-tokens").add_argument("name", metavar="CLIENT_ID")
        update = sub.add_parser("set-sources")
        update.add_argument("name")
        update.add_argument("sources")
    auth = commands.add_parser("auth").add_subparsers(dest="action", required=True)
    auth.add_parser("set-password")


def _values(raw: str | None, default: list[str], allowed: list[str]) -> list[str]:
    values = list(dict.fromkeys(part.strip() for part in raw.split(","))) if raw is not None else default
    if not values or set(values).difference(allowed):
        raise ValueError("Unknown or empty grant")
    return values


def _password(path: Path) -> None:
    if not sys.stdin.isatty():
        raise ValueError("Owner password requires an interactive terminal")
    password = getpass.getpass("New brainlite owner password: ")
    if not password or password != getpass.getpass("Confirm password: "):
        raise ValueError("Password confirmation did not match")
    digest = PasswordHasher().hash(password)
    # The file can carry other settings. Preserve its owner and other lines.
    # Directory lock survives replacement and serializes concurrent password changes.
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(directory, fcntl.LOCK_EX)
        meta = path.lstat()
        if not stat.S_ISREG(meta.st_mode) or stat.S_IMODE(meta.st_mode) != 0o600:
            raise ValueError("Invalid env file")
        key = "BRAINLITE_OWNER_PASSWORD_HASH="
        lines = [line for line in path.read_text().splitlines() if not line.startswith(key)]
        fd, filename = tempfile.mkstemp(dir=path.parent, prefix=".brainlite.env-")
        try:
            with os.fdopen(fd, "w", encoding="utf8") as output:
                os.fchown(output.fileno(), meta.st_uid, meta.st_gid)
                output.write("\n".join([*lines, key + digest]) + "\n")
                output.flush()
                os.fsync(output.fileno())
            os.replace(filename, path)
            os.fsync(directory)
        finally:
            Path(filename).unlink(missing_ok=True)
    finally:
        os.close(directory)


def _issue(args: argparse.Namespace, config: dict[str, Any]) -> None:
    source = config["sources"]
    written = None
    try:
        with psycopg.connect(config["db"]["dsn"], row_factory=dict_row) as db:
            previous = None
            if args.command == "client":
                db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (args.name,))
                matches = db.execute(
                    "SELECT client_id, scopes, write_source, read_sources FROM oauth_clients "
                    "WHERE kind='service' AND client_name=%s AND revoked_at IS NULL FOR UPDATE",
                    (args.name,),
                ).fetchall()
                if len(matches) > 1:
                    raise ValueError("Ambiguous service client name")
                previous = matches[0] if matches else None
            write = args.write_source or (previous["write_source"] if previous else source["default_write"])
            if write not in source["ids"] or not args.name.strip():
                raise ValueError("Invalid name or write source")
            reads = _values(
                args.read_sources, previous["read_sources"] if previous else source["default_read"], source["ids"]
            )
            scopes = _values(args.scopes, previous["scopes"] if previous else DEFAULT_SCOPES, DEFAULT_SCOPES)
            secret = ("bl_" if args.command == "token" else "") + secrets.token_urlsafe(32)
            digest = hashlib.sha256(secret.encode("ascii")).hexdigest()
            if args.command == "token":
                db.execute(
                    "INSERT INTO api_tokens(token_hash,name,scopes,write_source,read_sources) "
                    "VALUES (%s,%s,%s,%s,%s)",
                    (digest, args.name, scopes, write, reads),
                )
            elif previous:
                db.execute(
                    "UPDATE oauth_clients SET client_secret_hash=%s,scopes=%s,write_source=%s,"
                    "read_sources=%s WHERE client_id=%s",
                    (digest, scopes, write, reads, previous["client_id"]),
                )
            else:
                db.execute(
                    "INSERT INTO oauth_clients(client_id,client_name,kind,client_secret_hash,scopes,"
                    "write_source,read_sources) VALUES (%s,%s,'service',%s,%s,%s,%s)",
                    (args.name, args.name, digest, scopes, write, reads),
                )
            fd = os.open(args.out, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, "w", encoding="ascii") as output:
                written = os.fstat(output.fileno())
                os.fchmod(output.fileno(), 0o600)
                output.write(secret + "\n")
                output.flush()
                os.fsync(output.fileno())
            directory = os.open(args.out.parent, os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
    except BaseException:
        # A failed insert/commit must not leave an apparently usable credential.
        if written is not None:
            try:
                if os.path.samestat(args.out.lstat(), written):
                    args.out.unlink()
            except FileNotFoundError:
                pass
        raise
    print(args.out)


def list_query(token: bool) -> LiteralString:
    if token:
        return """SELECT name, scopes, write_source, read_sources, created_at, revoked_at, last_used_at,
                  (revoked_at IS NULL)::int AS live_tokens FROM api_tokens ORDER BY name"""
    return """SELECT c.client_id, c.client_name, c.kind, c.scopes, c.write_source, c.read_sources,
              c.created_at, c.revoked_at, CASE WHEN c.info->'_brainlite_last_used_at'
                BETWEEN '0'::jsonb AND to_jsonb(extract(epoch FROM now()))
                THEN to_timestamp((c.info->>'_brainlite_last_used_at')::double precision) END AS last_used_at,
              (SELECT count(*) FROM oauth_tokens t WHERE t.client_id=c.client_id AND t.expires_at>now()
               AND t.revoked_at IS NULL AND c.revoked_at IS NULL) AS live_tokens
              FROM oauth_clients c ORDER BY c.client_id"""


def run(args: argparse.Namespace, config: dict[str, Any]) -> int:
    if args.command == "auth":
        _password(env_path())
        return 0
    if args.action in {"add", "add-service"}:
        _issue(args, config)
        return 0
    token = args.command == "token"
    with psycopg.connect(config["db"]["dsn"], row_factory=dict_row) as db:
        if args.action == "list":
            print(json.dumps(db.execute(list_query(token)).fetchall(), default=str))
            return 0
        if args.action == "set-sources":
            sources = _values(args.sources, [], config["sources"]["ids"])
            query = (
                "UPDATE api_tokens SET read_sources=%s WHERE name=%s AND revoked_at IS NULL"
                if token
                else "UPDATE oauth_clients SET read_sources=%s WHERE client_id=%s AND revoked_at IS NULL"
            )
            changed = db.execute(query, (sources, args.name)).rowcount
        elif args.action == "revoke-tokens":
            # Serialize revocation with the grant rotation lock and concurrent token inserts.
            changed = db.execute("SELECT 1 FROM oauth_clients WHERE client_id=%s FOR UPDATE",
                                 (args.name,)).fetchone() is not None
        else:
            query = (
                "UPDATE api_tokens SET revoked_at=coalesce(revoked_at,now()) WHERE name=%s"
                if token
                else "UPDATE oauth_clients SET revoked_at=coalesce(revoked_at,now()) WHERE client_id=%s"
            )
            changed = db.execute(query, (args.name,)).rowcount
        if not changed:
            raise ValueError("Credential not found")
        if not token and args.action in {"revoke", "revoke-tokens"}:
            db.execute("UPDATE oauth_tokens SET revoked_at=now() WHERE client_id=%s AND revoked_at IS NULL",
                       (args.name,))
    return 0


def first_token(cli: Path, user: list[str], conf: Path, name: str | None) -> bool:
    """Return False only if no credential exists and creation was declined."""
    for kind in ("token", "client"):
        rows = subprocess.check_output([*user, cli, kind, "list"], text=True)
        if any(row["live_tokens"] for row in json.loads(rows)):
            return True
    if name is None:
        if not sys.stdin.isatty():
            return False
        answer = input("Create a first access token now? [Y/n] ").strip().lower()
        while answer not in {"", "y", "yes", "n", "no"}:
            answer = input("Enter Y or n: ").strip().lower()
        if answer in {"n", "no"}:
            return False
        name = input("Token name [owner]: ").strip() or "owner"
    if not name.strip() or Path(name).name != name or name in (".", "..") or not name.isprintable():
        raise ValueError("Choose a token name that is a single printable filename.")
    directory = conf.parent / "tokens"
    owner = pwd.getpwnam("brainlite") if user else pwd.getpwuid(os.getuid())
    try:
        directory.mkdir(mode=0o700)
    except FileExistsError:
        pass
    else:
        if user:
            os.chown(directory, owner.pw_uid, owner.pw_gid, follow_symlinks=False)
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != owner.pw_uid or stat.S_IMODE(info.st_mode) != 0o700:
        raise ValueError(f"Provide an owner-only token directory belonging to {owner.pw_name} at {directory}")
    subprocess.run([*user, cli, "token", "add", "--out", directory / (name + ".token"), "--", name], check=True)
    return True
