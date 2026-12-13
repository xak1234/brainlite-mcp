"""Install brainlite on a systemd host, using the system or the owner's user manager."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import pwd
import shlex
import shutil
import socket
import subprocess
import sys
import tomllib
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .config import DEFAULT_CONFIG, PACKAGE, SOURCE_RE, load_config, private_endpoint
from .host import local_linger_notice, unit_text

SYSTEM_ROOT = Path("/srv/brainlite")
DEPLOY = Path(sys.prefix) / "share/brainlite/deploy"
SERVICES = ("brainlite.service", "brainlite-worker.service", "brainlite-panel.service")
TIMERS = tuple(f"brainlite-{name}.timer" for name in ("doctor", "backup", "metrics"))


def arguments():
    p = argparse.ArgumentParser(prog="install.sh")
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--system", action="store_true")
    mode.add_argument("--local", type=Path)
    for key in ("dsn", "ai-url", "embed-model", "sources", "public-url", "token-name"):
        p.add_argument("--" + key)
    p.add_argument("--port", type=int)
    p.add_argument("--panel-port", type=int)
    for key in ("no-services", "dry-run", "uninstall", "purge"):
        p.add_argument("--" + key, action="store_true")
    p.add_argument("--bootstrap-path", action="store_true", help=argparse.SUPPRESS)
    a = p.parse_args()
    if a.purge and not a.uninstall:
        p.error("--purge requires --uninstall")
    return a


def run(*args, **kwargs):
    return subprocess.run(args, check=True, **kwargs)


def save(path, text, mode=0o600):
    tmp = path.with_name(path.name + ".install-tmp")
    with tmp.open("x") as f:
        os.fchmod(f.fileno(), mode)
        f.write(text)
    os.replace(tmp, path)


def proposal(a, root):
    values = {"root": str(root), "base_url": a.ai_url, "embed_model": a.embed_model, "public_url": a.public_url,
              "dsn": a.dsn, "port": a.port}
    if a.sources:
        ids = a.sources.split(",")
        if len(set(ids)) != len(ids) or not all(SOURCE_RE.fullmatch(s) for s in ids):
            raise ValueError("Choose unique lowercase source identifiers.")
        values.update(ids=ids, default_read=[ids[0]], default_write=ids[0])
    section = ""
    lines = []
    for line in (PACKAGE / "brainlite.toml").read_text().splitlines():
        if line.startswith("["):
            section = line
        key = line.partition("=")[0].strip()
        val = a.panel_port if section == "[panel]" and key == "port" else values.get(key)
        lines.append(line if val is None else f"{key} = {json.dumps(val, ensure_ascii=False)}")
    return "\n".join(lines) + "\n"


def unit_files(system):
    return [p for p in sorted((DEPLOY / "systemd").iterdir()) if system or "journal" not in p.name]


def services(a, root, cfg, conf, cli, upgrade):
    manager = ["systemctl"] if a.system else ["systemctl", "--user"]
    if not a.system:
        local_linger_notice()
    available = a.system or subprocess.run([*manager, "show-environment"], stdout=subprocess.DEVNULL,
                                            stderr=subprocess.DEVNULL).returncode == 0
    if a.no_services or not available:
        for argv in ([cli.with_name("uvicorn"), "brainlite.app:app", "--host", "127.0.0.1", "--port", str(cfg["server"]["port"])],
                     [sys.executable, "-m", "brainlite.worker"], [cli, "panel"]):
            print("BRAINLITE_CONFIG=" + shlex.quote(str(conf)) + " " + shlex.join(map(str, argv)))
        return False
    dest = Path("/etc/systemd/system") if a.system else root / "units"
    dest.mkdir(exist_ok=True)
    for src in unit_files(a.system):
        target = dest / src.name
        save(target, unit_text(src, root, cfg, a.system), 0o644)
        if not a.system:
            run(*manager, "link", str(target))
    if a.system:
        rule = DEPLOY / "50-brainlite-panel.rules"
        Path("/etc/polkit-1/rules.d").mkdir(parents=True, exist_ok=True)
        shutil.copyfile(rule, Path("/etc/polkit-1/rules.d") / rule.name)
        helper = root / "libexec/brainlite-usage-journal"
        helper.parent.mkdir(exist_ok=True)
        shutil.copy2(DEPLOY / helper.name, helper)
        helper.chmod(0o755)
    run(*manager, "daemon-reload")
    run(*manager, "enable", "--now", *TIMERS, *SERVICES)
    if upgrade:
        run(*manager, "restart", *SERVICES)
    return True


def uninstall(a, root, conf):
    if a.purge and input(f"Type {root} to purge this install: ") != str(root):
        raise ValueError("Purge confirmation did not match.")
    manager = ["systemctl"] if a.system else ["systemctl", "--user"]
    dest = Path("/etc/systemd/system") if a.system else root / "units"
    files = [dest / src.name for src in unit_files(a.system) if (dest / src.name).is_file()]
    if files:
        run(*manager, "stop", *(p.name for p in files if "@." not in p.name))
        run(*manager, "disable", *(p.name for p in files if not a.system or p.name in (*SERVICES, *TIMERS)))
        for p in files:
            p.unlink()
        run(*manager, "daemon-reload")
    if a.system:
        Path("/etc/polkit-1/rules.d/50-brainlite-panel.rules").unlink(missing_ok=True)
        (root / "libexec/brainlite-usage-journal").unlink(missing_ok=True)
    if a.purge:
        # A DSN can point at an independently managed database; remove only the dedicated install database.
        import psycopg
        from psycopg import sql
        from psycopg.conninfo import make_conninfo

        from .setup import pg
        dsn = load_config(conf)["db"]["dsn"]
        with psycopg.connect(dsn) as db:
            name = db.info.dbname
            if name in ("postgres","gbrain","template0","template1") or not db.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone():
                raise ValueError("Refusing to purge an unrelated database.")
        if a.system:
            pg("DROP DATABASE brainlite")
        else:
            with psycopg.connect(make_conninfo(dsn, dbname="postgres"), autocommit=True) as admin:
                admin.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))
        for path in (conf, conf.with_suffix(".toml.new"), conf.with_name("brainlite.env")):
            path.unlink(missing_ok=True)
        for name in ("repos", "reports", "backups", "metrics"):
            if (root/name).is_dir():
                shutil.rmtree(root/name)
    shutil.rmtree(root/"venv")


def install(a, root, conf):
    from psycopg.conninfo import conninfo_to_dict

    from .ai import Embeddings
    from .credentials import first_token
    from .setup import check_postgres, prepare_database
    text = proposal(a, root)
    cfg = tomllib.loads(conf.read_text() if conf.exists() else text)
    template = tomllib.loads((PACKAGE / "brainlite.toml").read_text())
    if not conf.exists() and cfg["server"]["public_url"] == template["server"]["public_url"]:
        raise ValueError("Pass --public-url with the HTTPS origin your MCP clients will use.")
    dsn = cfg["db"]["dsn"]
    params = conninfo_to_dict(dsn)
    if params.get("password") is not None or params.get("dbname") in ("gbrain","postgres","template0","template1"):
        raise ValueError("Use a dedicated database DSN with peer authentication or a protected passfile.")
    if Path(cfg["storage"].get("root", Path(cfg["storage"].get("repos_dir","")).parent)).resolve() != root:
        raise ValueError("Select the installation root from the existing config.")
    private_endpoint(cfg["ai"]["base_url"])
    if shutil.disk_usage(root).free < cfg["limits"]["min_free_gb"] * 1024**3:
        raise ValueError("Free disk space above limits.min_free_gb.")
    manager = ["systemctl"] if a.system else ["systemctl", "--user"]
    for port, service in ((cfg["server"]["port"], SERVICES[0]), (cfg["panel"]["port"], SERVICES[2])):
        if not 0 < port < 65536 or cfg["server"]["port"] == cfg["panel"]["port"]:
            raise ValueError("Choose two distinct TCP ports between 1 and 65535.")
        if conf.exists() and subprocess.run([*manager,"is-active","--quiet",service], stderr=subprocess.DEVNULL).returncode == 0:
            continue
        with socket.socket() as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("127.0.0.1", port))
    check_postgres(a.system, dsn)
    async def dimensions():
        client = Embeddings(cfg)
        try:
            await client.embed_batch(["dimension check"], attempts=1)
        finally:
            await client.aclose()
    asyncio.run(dimensions())
    prepare_database(a.system, dsn)
    if a.system:
        try:
            pwd.getpwnam("brainlite")
        except KeyError:
            run("useradd", "--system", "--home-dir", str(root), "--shell", "/usr/sbin/nologin", "brainlite")
    for name in ("repos","reports","backups","metrics"):
        path = root / name
        path.mkdir(mode=0o750 if name == "metrics" else 0o700, exist_ok=True)
        if a.system:
            shutil.chown(path, "brainlite","brainlite")
    upgrade = conf.exists()
    save(conf.with_suffix(".toml.new") if upgrade else conf, text, 0o644)
    env = conf.with_name("brainlite.env")
    if not env.exists():
        save(env, "")
        if a.system:
            shutil.chown(env,"brainlite","brainlite")
    os.environ["BRAINLITE_CONFIG"] = str(conf)
    cli = root / "venv/bin/brainlite"
    user = ["runuser","-u","brainlite","--"] if a.system else []
    run(*user, cli, "migrate" if upgrade else "init")
    helper = [*user, cli.with_name("python"), "-I", "-m", "brainlite.install"]
    run(*helper, "--first-backup")
    if not any(line.startswith("BRAINLITE_OWNER_PASSWORD_HASH=") for line in env.read_text().splitlines()):
        run(cli, "auth", "set-password")
    credential = first_token(cli, user, conf, a.token_name)
    managed = services(a, root, cfg, conf, cli, upgrade)
    run(*helper, "--first-doctor", *(["--managed"] if managed else []), *(["--credential"] if credential else []))
    return cfg, managed


async def finish(config: dict[str, Any], managed: bool, credential: bool) -> int:
    import psycopg

    from .operations_cli import doctor, read_doctor
    from .ops import FIXES, STALE, _heartbeat

    if managed:
        async with await psycopg.AsyncConnection.connect(config["db"]["dsn"], autocommit=True) as conn:
            try:
                async with asyncio.timeout(60):
                    while not await _heartbeat(conn):
                        await asyncio.sleep(1)
            except TimeoutError:
                print("Timed out waiting for the worker heartbeat.", file=sys.stderr)
    started = datetime.now(UTC)
    code = await doctor(config)
    report = read_doctor(config)
    checks = report["checks"]
    if (datetime.fromisoformat(report["at"]) < started or len(checks) != len(FIXES)
            or {row["name"] for row in checks} != FIXES.keys()):
        raise ValueError("Could not verify the current doctor report.")
    failed = False
    for row in checks:
        if row["status"] == "ok":
            continue
        pending = not credential and row["name"] == "auth" and row["message"] == "Active bearer token missing"
        if not managed and row["name"] == "worker" and row["message"] == "Worker heartbeat missing or jobs stale":
            from psycopg import sql
            async with await psycopg.AsyncConnection.connect(config["db"]["dsn"]) as conn:
                stale = await conn.execute(sql.SQL("SELECT 1 FROM jobs WHERE ") + STALE + sql.SQL(" LIMIT 1"))
                pending = await stale.fetchone() is None and not await _heartbeat(conn)
        print(f"{'To do' if pending else 'Failed'}: {row['name']} — {row['message']}")
        failed |= not pending
    return int(failed or code not in (0, 1))


def main():
    if sys.argv[1:] == ["--first-backup"]:
        from .backup import ensure_recent_backup
        sys.exit(ensure_recent_backup(load_config()))
    if sys.argv[1:2] == ["--first-doctor"]:
        sys.exit(asyncio.run(finish(load_config(), "--managed" in sys.argv, "--credential" in sys.argv)))
    a = arguments()
    root = (SYSTEM_ROOT if a.system else a.local).expanduser().resolve()
    conf = DEFAULT_CONFIG if a.system else root / "brainlite.toml"
    if platform.system() != "Linux" or platform.machine() != "x86_64" or not Path("/run/systemd/system").is_dir():
        raise ValueError("Use Linux x86-64 with systemd (including WSL2), Python 3.12 and PostgreSQL 17.")
    if a.system and os.geteuid() or a.local and not os.geteuid():
        raise ValueError("Run --system as root or --local as the owning user.")
    if root == Path("/") or not str(root).isprintable() or (root/"venv").is_symlink():
        raise ValueError("Choose a dedicated installation directory.")
    legacy = a.system and conf.is_file() and (root/"app/brainlite").is_dir() and (root/"venv/bin/brainlite").is_file()
    if (root/"venv").exists() and not (root/"venv/.brainlite").is_file() and not legacy:
        raise ValueError("Existing venv is not owned by this installer.")
    if a.bootstrap_path:
        print(root)
        return
    if a.dry_run:
        print(f"Check Linux, Python, git, PostgreSQL/extensions, disk, ports and AI dimensions. Root {root}; config {conf}.")
        print("Remove installed units and program; " + ("confirm and purge data" if a.purge else "keep data and config") if a.uninstall else
              "Install locked venv and package; create directories, role/database/extensions; keep existing config (.new); init/migrate; verify first backup; prompt for owner password and optional first token; " +
              ("print foreground commands" if a.no_services else "enable services and timers") + "; run doctor; print addresses.")
        return
    if a.uninstall:
        uninstall(a, root, conf)
        return
    cfg, managed = install(a, root, conf)
    print(f'API {cfg["server"]["public_url"]}/mcp · panel http://localhost:{cfg["panel"]["port"]}/panel')
    if not managed:
        print("Run brainlite doctor once the API, worker and panel are running.")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        sys.exit(str(exc) if isinstance(exc, (ValueError, OSError)) or type(exc).__name__.startswith("Embedding")
                 else f"{type(exc).__name__}: check the preceding installation step and retry.")
