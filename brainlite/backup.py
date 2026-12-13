"""Create verified, owner-only PostgreSQL archives and enforce retention."""
from __future__ import annotations

import fcntl
import os
import shutil
import stat
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from time import monotonic, time
from typing import Any

from psycopg.conninfo import conninfo_to_dict, make_conninfo

PATTERN = "brainlite-" + "[0-9]" * 8 + ".dump"


def archives(directory: Path) -> list[Path]:
    return sorted(p for p in directory.iterdir() if p.match(PATTERN) and stat.S_ISREG(p.lstat().st_mode))


def archive_entries(path: Path) -> int:
    """Return the count of TOC entries printed by pg_restore, or zero on failure."""
    result = subprocess.run(["pg_restore", "--list", str(path)], capture_output=True, timeout=4)
    if result.returncode:
        return 0
    return sum(bool(line) and line[:1].isdigit() for line in result.stdout.splitlines())


def backup_inventory(config: dict[str, Any], *, last_good: bool = False, check_newest: bool = True) -> dict[str, Any]:
    copies = [(path, path.stat()) for path in archives(Path(config["backup"]["dir"]))]
    copies.sort(key=lambda item: item[1].st_mtime, reverse=True)
    newest = copies[0] if copies else None
    good = None
    newest_checked = False
    deadline = monotonic() + 8
    candidates = copies if last_good else copies[:1] if check_newest else []
    for path, st in candidates:
        if monotonic() >= deadline:
            break
        try:
            if archive_entries(path):
                good = st.st_mtime
                newest_checked = bool(newest and path == newest[0])
                break
        except (OSError, subprocess.SubprocessError):
            break
    return {"count": len(copies), "total_bytes": sum(st.st_size for _, st in copies),
            "newest": newest[0].name if newest else None, "modified": newest[1].st_mtime if newest else None,
            "newest_bytes": newest[1].st_size if newest else None,
            "restore_checked": newest_checked, "last_good": good}


def backup(config: dict[str, Any], prune: int | None = None) -> int:
    directory = Path(config["backup"]["dir"])
    keep = config["backup"]["keep"] if prune is None else prune
    if type(keep) is not int or keep < 1:
        print("Backup retention must keep at least one complete dump.")
        return 1
    lock = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("Another backup is running.")
            return 1
        # The lock covers pg_dump, validation, publication and retention. After a
        # service kill only a disposable .partial may remain alongside the last good dump.
        for stale in directory.glob(PATTERN + ".partial"):
            if stat.S_ISREG(stale.lstat().st_mode):
                stale.unlink()
        if prune is None:
            needed = (config["limits"]["min_free_gb"] + 2) * 1024**3
            if shutil.disk_usage(directory).free < needed:
                print(f"Backup refused. Free space must be at least {needed // 1024**3} GiB.")
                return 1
            day = datetime.now(timezone.utc).strftime("%Y%m%d")
            final = directory / f"brainlite-{day}.dump"
            partial = final.with_suffix(".dump.partial")
            conn = {k: str(v) for k, v in conninfo_to_dict(config["db"]["dsn"]).items() if v is not None}
            env = os.environ.copy()
            if "password" in conn:
                env["PGPASSWORD"] = conn.pop("password")
            fd = os.open(partial, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, "wb") as output:
                try:
                    result = subprocess.run(
                        ["pg_dump", "-Fc", "-Z6", "--no-password", "--lock-wait-timeout=30s",
                         "--dbname", make_conninfo(**conn)], env=env, timeout=3600,
                        stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.DEVNULL,
                    )
                    if result.returncode:
                        print(f"pg_dump failed with exit {result.returncode}.")
                        return 1
                    os.fsync(output.fileno())
                    count = archive_entries(partial)
                    if not count:
                        print("Backup failed the pg_restore --list check.")
                        return 1
                    partial.replace(final)
                    os.fsync(lock)
                    print(f"{final}  {final.stat().st_size} bytes  pg_restore --list OK ({count} entries)")
                finally:
                    partial.unlink(missing_ok=True)
        dumps = archives(directory)
        for old in dumps[:-keep]:
            old.unlink()
        os.fsync(lock)
        print(f"Retention {min(keep, len(dumps))} complete dumps, keep {keep}.")
        return 0
    finally:
        os.close(lock)


def ensure_recent_backup(config: dict[str, Any]) -> int:
    checked = backup_inventory(config, last_good=True)["last_good"]
    if checked is not None and 0 <= time() - checked < 26 * 3600:
        return 0
    return backup(config)
