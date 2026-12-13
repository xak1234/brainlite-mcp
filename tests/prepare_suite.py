"""Build the service-owned fixture files from the same database snapshot as the test data."""
from __future__ import annotations

import json
import re
import subprocess
import sys
import tomllib
from pathlib import Path

import psycopg

from brainlite.markdown import normalize_slug
from brainlite.setup import exclude_write_temps

APP = Path(__file__).resolve().parents[1]
ROOT = Path("/srv/brainlite")
SOURCES = ["default", "chatgpt", "claude", "crypt"]
HOST_CONFIG = Path("/etc/brainlite.toml")


def host_ai_url() -> str:
    """The suite embeds through the host's own endpoint, falling back to the template default."""
    source = HOST_CONFIG if HOST_CONFIG.is_file() else APP / "brainlite.toml"
    with source.open("rb") as stream:
        return tomllib.load(stream)["ai"]["base_url"]


def config(name: str, database: str, root: Path, port: int, sources: list[str]) -> None:
    fields = {"public_url": f"http://127.0.0.1:{port}", "mode": "live",
              "dsn": f"postgresql:///{database}?host=/var/run/postgresql", "ids": sources,
              "root": str(root), "default_read": ["default", "crypt"], "base_url": host_ai_url()}
    text = (APP / "brainlite.toml").read_text()
    text, matches = re.subn(r"(?m)(^\[server\]\n(?:[^\[\n][^\n]*\n)*?^port = )\d+$",
                            lambda match: match[1] + str(port), text)
    if matches != 1:
        raise ValueError("Missing server port")
    for key, value in fields.items():
        text, matches = re.subn(rf"^{key} = .*?$", key + " = " + json.dumps(value), text, flags=re.M)
        if matches != 1:
            raise ValueError("Missing or ambiguous test configuration field: " + key)
    parsed = tomllib.loads(text)
    assert parsed["db"]["dsn"].startswith("postgresql:///brainlite_s2")
    assert parsed["server"]["host"] == "127.0.0.1" and parsed["server"]["mode"] == "live"
    (root / name).write_text(text)


def git(repo: Path, *args: str) -> None:
    subprocess.run(["git", "-C", repo, "-c", "gc.auto=0", *args], check=True, timeout=120,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def main() -> None:
    kind = sys.argv[1]
    if kind not in {"test", "auth"}:
        raise ValueError("Unexpected fixture name")
    database = "brainlite_s2" + kind
    root = ROOT / ("stage2-" + kind)
    if root.is_symlink() or root.resolve().parent != ROOT:
        raise ValueError("Invalid test root")
    repos = root / "repos"
    repos.mkdir(mode=0o700)
    (root / "backups").mkdir(mode=0o700)
    if kind == "auth":
        config("brainlite.toml", database, root, 13007, SOURCES)
        return
    config("brainlite.toml", database, root, 13005, ["benchtmp", *SOURCES])
    config("contract.toml", database, root, 13006, SOURCES)
    with psycopg.connect(dbname=database) as db:
        assert db.info.dbname == "brainlite_s2test" and db.info.user == "brainlite"
        actual = {r[0] for r in db.execute("SELECT id FROM sources")}
        if actual != set(SOURCES) | {"benchtmp"}:
            raise ValueError("Unexpected source set in test snapshot")
        for source in sorted(actual):
            repo = repos / source
            repo.mkdir(mode=0o700)
            git(repo, "init", "-q", "-b", "main")
            git(repo, "config", "user.name", "brainlite")
            git(repo, "config", "user.email", "brainlite@localhost")
            exclude_write_temps(repo)
        with db.cursor(name="checkout") as pages:
            pages.itersize = 32
            pages.execute("SELECT source_id,slug,content FROM pages WHERE deleted_at IS NULL ORDER BY id")
            for source, slug, content in pages:
                if source not in actual or normalize_slug(slug) != slug:
                    raise ValueError("Invalid fixture page path")
                path = repos / source / (slug + ".md")
                path.parent.mkdir(exist_ok=True, parents=True)
                path.write_bytes(content.encode("utf-8"))
        for source in sorted(actual):
            git(repos / source, "add", "-A")
            git(repos / source, "commit", "--allow-empty", "-q", "-m", "Test snapshot")


if __name__ == "__main__":
    main()
