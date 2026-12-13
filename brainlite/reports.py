"""Owner report files and Markdown file checks shared by the CLI, worker and benchmarks."""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
from pathlib import Path
from typing import Any


def file_matches(root: Path, key: tuple[str, str], digest: str) -> bool:
    """Return True when the page file for (source, slug) under root has the given SHA-256 digest."""
    repo = root / key[0]
    path = repo / (key[1] + ".md")
    if repo.is_symlink() or path.is_symlink() or not path.parent.resolve().is_relative_to(repo.resolve()):
        return False
    try:
        with path.open("rb") as f:
            return hashlib.file_digest(f, "sha256").hexdigest() == digest
    except OSError:
        return False


def write_report(report_path: Path, report: dict[str, Any]) -> None:
    """Replace a JSON report atomically. The file is created mode 0600."""
    report_path.parent.mkdir(exist_ok=True, parents=True)
    with tempfile.NamedTemporaryFile(dir=report_path.parent, mode="w", encoding="utf-8", delete=False) as f:
        tmp = Path(f.name)
        try:
            json.dump(report, f, ensure_ascii=False, indent=2)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
    tmp.replace(report_path)
