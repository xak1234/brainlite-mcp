"""Check archive protection, retention and the local doctor's failure reporting."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import subprocess
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

from argon2 import PasswordHasher

from brainlite.backup import archive_entries, backup
from brainlite.config import load_config
from brainlite.operations_cli import doctor
from brainlite.ops import FIXES, _auth_env_ok, _backup_ok

REPORTS = Path("/srv/brainlite/reports")


def test_backup_refusal_failure_and_retention_preserve_completed_archives() -> None:
    cfg = load_config()
    with tempfile.TemporaryDirectory(dir=REPORTS) as temp:
        directory = Path(temp)
        cfg["backup"] = {"dir": temp, "keep": 2}
        today = datetime.now(timezone.utc).date()
        final = directory / f"brainlite-{today:%Y%m%d}.dump"
        # A small, real custom archive exercises pg_restore without copying private page data.
        subprocess.run(["pg_dump", "-Fc", "--schema-only", "-f", str(final), "-d", "brainlite"],
                       check=True, timeout=15, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        assert archive_entries(final) > 0
        old = directory / f"brainlite-{today - timedelta(days=2):%Y%m%d}.dump"
        middle = directory / f"brainlite-{today - timedelta(days=1):%Y%m%d}.dump"
        for p in (old, middle):
            os.link(final, p)
        assert not _backup_ok(cfg)
        cfg["limits"]["min_free_gb"] = 10**9
        assert backup(cfg) == 1 and old.exists()
        assert backup(cfg, 2) == 0 and not old.exists() and _backup_ok(cfg)
        original = hashlib.sha256(final.read_bytes()).hexdigest()
        cfg["limits"]["min_free_gb"] = 0
        cfg["db"]["dsn"] = f"dbname=brainlite host={temp} connect_timeout=1"
        assert backup(cfg) == 1
        assert not list(directory.glob("*.partial"))
        assert hashlib.sha256(final.read_bytes()).hexdigest() == original and middle.exists()


def test_doctor_auth_file_validation_and_unavailable_database(capsys) -> None:
    cfg = load_config()
    with tempfile.TemporaryDirectory(dir=REPORTS) as temp:
        path = Path(temp) / "owner.env"
        hashed = PasswordHasher().hash(os.urandom(32))
        path.write_text("BRAINLITE_OWNER_PASSWORD_HASH=" + hashed + "\n")
        path.chmod(0o600)
        assert _auth_env_ok(path)
        path.chmod(0o640)
        assert not _auth_env_ok(path)
        path.chmod(0o600)
        path.write_text("BRAINLITE_OWNER_PASSWORD_HASH=$argon2id$malformed\n")
        assert not _auth_env_ok(path)
        cfg["db"]["dsn"] = f"dbname=brainlite host={temp} connect_timeout=1"
        cfg["storage"]["repos_dir"] = str(Path(temp) / "repos")
        cfg["backup"]["dir"] = temp
        assert asyncio.run(doctor(cfg)) == 1
        saved = Path(temp) / "reports" / "doctor.json"
        assert saved.stat().st_mode & 0o777 == 0o600
        report = json.loads(saved.read_text())
        assert report["status"] == "failing" and {r["name"] for r in report["checks"]} == set(FIXES)
        assert datetime.fromisoformat(report["at"]).tzinfo is not None
        lines = capsys.readouterr().out.splitlines()
        assert {line.split()[0] for line in lines if line and line[0] != " "} == set(FIXES) | {"overall"}
        assert "db fail  Database unavailable" in lines and "overall failing" in lines
        assert all(hashed not in line for line in lines)
