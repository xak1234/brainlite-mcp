"""Read the operator's TOML and the service-owned environment file."""
from __future__ import annotations

import ipaddress
import os
import re
import tomllib
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

PACKAGE = Path(__file__).resolve().parent
SOURCE_RE = re.compile(r"[a-z0-9][a-z0-9_-]{0,31}")
# Keys an operator must set. Any other key missing from an older config takes the template default.
REQUIRED = {("server", "public_url"), ("db", "dsn"), ("storage", "root"),
            ("sources", "ids"), ("sources", "default_write"), ("sources", "default_read")}
# Keys earlier releases accepted that are no longer used.
RETIRED = {("ai", "chat_model")}


DEFAULT_CONFIG = Path("/etc/brainlite.toml")

def config_path() -> Path:
    return Path(os.environ.get("BRAINLITE_CONFIG", DEFAULT_CONFIG)).absolute()

def env_path() -> Path:
    return config_path().with_name("brainlite.env")

def private_endpoint(value: str) -> str:
    url = urlsplit(value)
    if url.scheme != "http" or not url.hostname or url.username is not None or url.password is not None or url.query or url.fragment or url.port == 0:
        raise ValueError("Use an HTTP embedding URL on a loopback or private IP address")
    if url.hostname != "localhost":
        address = ipaddress.ip_address(url.hostname)
        if not address.is_loopback and not any(address in ipaddress.ip_network(prefix) for prefix in
                ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7")):
            raise ValueError("Use a loopback or private embedding address")
    return value.rstrip("/")

def load_config(path: Path | None = None) -> dict[str, Any]:
    path = path or config_path()
    with (PACKAGE / "brainlite.toml").open("rb") as stream:
        template = tomllib.load(stream)
    with path.open("rb") as stream:
        config = tomllib.load(stream)
    config.setdefault("panel", template["panel"].copy())
    # Accept the published system layout on upgrade without rewriting operator configuration.
    if "root" not in config["storage"] and "repos_dir" in config["storage"]:
        root = Path(config["storage"].pop("repos_dir")).parent
        if Path(config["backup"].pop("dir")) != root / "backups":
            raise ValueError("Set storage.root to a directory containing repos and backups")
        config["storage"]["root"] = str(root)
    for section, key in RETIRED:
        if isinstance(config.get(section), dict):
            config[section].pop(key, None)
    if config.keys() - template.keys():
        raise ValueError("Unknown config section")
    for section, expected in template.items():
        values = config.setdefault(section, {})
        if not isinstance(values, dict) or values.keys() - expected.keys():
            raise ValueError(f"Unknown key in [{section}]")
        for key, default in expected.items():
            if key not in values:
                if (section, key) in REQUIRED:
                    raise ValueError(f"Missing key {key} in [{section}]")
                values[key] = default
    port = config["panel"]["port"]
    if type(port) is not int or not 1 <= port <= 65535 or port == config["server"]["port"]:
        raise ValueError("Panel port must be a separate TCP port")
    sources = config["sources"]
    ids = sources["ids"]
    if not isinstance(ids, list) or not ids or not all(isinstance(s, str) and SOURCE_RE.fullmatch(s) for s in ids):
        raise ValueError("Invalid source identifier")
    if len(set(ids)) != len(ids) or sources["default_write"] not in ids or not set(sources["default_read"]) <= set(ids):
        raise ValueError("Invalid default sources")
    if config["server"]["mode"] not in {"mirror", "live"}:
        raise ValueError("Invalid server mode")
    private_endpoint(config["ai"]["base_url"])
    if not config["ai"]["embed_model"] or config["ai"]["embed_dims"] != 1024:
        raise ValueError("Configure a 1024-dimensional embedding model")
    root = Path(config["storage"]["root"])
    if not root.is_absolute():
        raise ValueError("storage.root must be absolute")
    config["storage"]["repos_dir"] = str(root / "repos")
    config["backup"]["dir"] = str(root / "backups")
    return config


def env_value(key: str) -> str:
    if key in os.environ:
        return os.environ[key]
    try:
        for line in env_path().read_text().splitlines():
            field, _, value = line.partition("=")
            if field == key:
                return value
    except FileNotFoundError:
        pass
    return ""
