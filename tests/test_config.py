"""Configuration loading: required keys, defaults for keys added later, and retired keys."""
from pathlib import Path

import pytest

from brainlite.config import PACKAGE, load_config


def write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "brainlite.toml"
    path.write_text(text)
    return path


def template() -> str:
    return (PACKAGE / "brainlite.toml").read_text().replace('root = "/srv/brainlite"', 'root = "/tmp/brainlite-test"')


def test_template_loads(tmp_path: Path) -> None:
    config = load_config(write(tmp_path, template()))
    assert config["storage"]["repos_dir"] == "/tmp/brainlite-test/repos"
    assert config["backup"]["dir"] == "/tmp/brainlite-test/backups"
    assert "chat_model" not in config["ai"]


def test_retired_chat_model_is_accepted_and_dropped(tmp_path: Path) -> None:
    text = template().replace('embed_dims = 1024', 'embed_dims = 1024\nchat_model = "any-model"')
    assert "chat_model" not in load_config(write(tmp_path, text))["ai"]


def test_optional_key_missing_from_an_older_config_takes_the_default(tmp_path: Path) -> None:
    text = template().replace("cache_size = 2048\n", "").replace("[panel]\nport = 3006\n", "")
    config = load_config(write(tmp_path, text))
    assert config["search"]["cache_size"] == 2048
    assert config["panel"]["port"] == 3006


@pytest.mark.parametrize("line", ['public_url = "https://brain.example.org"\n',
                                  'dsn = "postgresql:///brainlite?host=/var/run/postgresql"\n'])
def test_required_key_must_be_present(tmp_path: Path, line: str) -> None:
    text = template()
    assert line in text
    with pytest.raises(ValueError, match="Missing key"):
        load_config(write(tmp_path, text.replace(line, "")))


@pytest.mark.parametrize(("old", "new", "message"), [
    ("min_free_gb = 10", "min_free_gb = 10\nsurprise = 1", "Unknown key"),
    ("[limits]", "[surprise]\nvalue = 1\n[limits]", "Unknown config section"),
    ('base_url = "http://127.0.0.1:11434/v1"', 'base_url = "http://203.0.113.5/v1"', "private embedding address"),
    ("embed_dims = 1024", "embed_dims = 768", "1024-dimensional"),
])
def test_invalid_configs_are_rejected(tmp_path: Path, old: str, new: str, message: str) -> None:
    text = template()
    assert old in text
    with pytest.raises(ValueError, match=message):
        load_config(write(tmp_path, text.replace(old, new, 1)))
