"""Owner report files and page file checks."""
import hashlib
import json
from pathlib import Path

from brainlite.reports import file_matches, write_report


def test_owner_report_replaces_atomically_with_restricted_permissions(tmp_path: Path) -> None:
    report = tmp_path / "nested" / "report.json"
    write_report(report, {"ok": False})
    write_report(report, {"ok": True, "pages": [{"source_id": "default", "slug": "a"}]})
    assert json.loads(report.read_text())["ok"] is True
    assert report.stat().st_mode & 0o777 == 0o600
    assert list(report.parent.iterdir()) == [report]


def test_file_matches_checks_digest_and_refuses_paths_outside_the_repo(tmp_path: Path) -> None:
    repo = tmp_path / "default"
    (repo / "notes").mkdir(parents=True)
    (repo / "notes" / "a.md").write_bytes(b"body\r\n")
    digest = hashlib.sha256(b"body\r\n").hexdigest()
    assert file_matches(tmp_path, ("default", "notes/a"), digest)
    assert not file_matches(tmp_path, ("default", "notes/a"), "0" * 64)
    assert not file_matches(tmp_path, ("default", "notes/missing"), digest)
    (tmp_path / "outside.md").write_bytes(b"body\r\n")
    assert not file_matches(tmp_path, ("default", "../outside"), digest)
    (tmp_path / "linked").symlink_to(repo)
    assert not file_matches(tmp_path, ("linked", "notes/a"), digest)
