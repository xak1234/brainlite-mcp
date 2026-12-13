"""Defensive path and SQL regression tests using the isolated live API and private Git."""
from __future__ import annotations

import ast
import json
import subprocess
import tempfile
from collections.abc import Iterator
from pathlib import Path
from uuid import uuid4

import pytest

from brainlite.setup import exclude_write_temps
from stage2_write_harness import CONFIG, REPOS, ROOT, SOURCE, Harness


@pytest.fixture(scope="module")
def api() -> Iterator[Harness]:
    if not CONFIG.is_file():
        pytest.skip("Requires the isolated live clone")
    h = Harness()
    try:
        h.start()
        yield h
    finally:
        h.close()


def test_invalid_slugs_and_symlink_parent_cannot_escape(api: Harness) -> None:
    repo = REPOS / SOURCE
    link = repo / ("path-test-" + api.run_id)
    with tempfile.TemporaryDirectory(dir=ROOT) as tmp:
        link.symlink_to(tmp, target_is_directory=True)
        try:
            invalid = ["../x", "/etc/passwd", "a/../../b", ".git/config", "a\\b", "a\0b", link.name + "/probe"]
            candidates = [repo.parent/"x.md", Path("/etc/passwd.md"), repo.parent/"b.md",
                          repo/".git/config.md", repo/"a\\b.md", Path(tmp)/"probe.md"]
            before = [p.stat() if p.exists() else None for p in candidates]
            for slug in invalid:
                ok, error = api.call_result("put_page", slug=slug, content="Path boundary regression.")
                assert not ok and error["code"] == "slug_invalid"
            assert [p.stat() if p.exists() else None for p in candidates] == before
            assert list(Path(tmp).iterdir()) == []
        finally:
            link.unlink()


def test_sql_punctuation_is_literal_in_writes_and_reads(api: Harness) -> None:
    token = "o'reilly;_%" + api.run_id
    label = "O'Reilly; 50%_off (\"paper\") " + api.run_id
    slug = api.prefix + "/" + token
    alias = "alias-" + token
    title = label
    content = ("---\ntitle: " + json.dumps(title) + "\ntags: [" + json.dumps(token) +
               "]\naliases: [" + json.dumps(alias) + "]\n---\n# Heading\n" + label)
    receipt = api.put(slug, content, request_id=token)
    page = api.call("get_page", slug=alias, include_content=True)
    assert (page["slug"],page["title"],page["tags"],page["content"]) == (slug,title,[token],content)
    assert api.call("get_write_request",request_id=token)["revision"] == receipt["revision"]
    listed = api.call("list_pages",slug_prefix=slug,tag=token)
    assert [p["slug"] for p in listed] == [slug]
    assert len(api.call("get_page",slug=slug,grep=label)["matches"]) > 0
    tail = api.call("append_page",slug=slug,text=label,request_id=token+"-append",separator="none")
    assert api.call("get_page",slug=slug,include_content=True)["content"] == content + label
    assert tail["persistence"]["file_written"]
    api.call("add_timeline_entry",slug=slug,date="2026-11-23",source=label,summary=label,detail=label)
    entry = api.call("get_timeline",slug=slug)[0]
    assert (entry["source"],entry["summary"],entry["detail"]) == (label,label,label)
    api.call("remember",fact=label,provenance=label,entity=slug)
    facts = api.call("recall",grep=label,entity=slug)["facts"]
    assert [(f["fact"],f["provenance"]) for f in facts] == [(label,label)]
    captured = api.call("capture",slug=slug+"-capture",content=label)
    assert api.call("get_page",slug=captured["slug"])["compiled_truth"] == "# "+label+"\n\n"+label


def test_app_sql_has_no_python_string_interpolation() -> None:
    for path in (Path(__file__).resolve().parents[1] / "brainlite").glob("*.py"):
        tree = ast.parse(path.read_bytes())
        for node in ast.walk(tree):
            if isinstance(node, ast.JoinedStr):
                fragments = [v.value for v in node.values if isinstance(v,ast.Constant) and isinstance(v.value,str)]
            elif (isinstance(node,ast.BinOp) and isinstance(node.op,ast.Mod)
                  and isinstance(node.left,ast.Constant) and isinstance(node.left.value,str)):
                fragments = [node.left.value]
            elif (isinstance(node,ast.Call) and isinstance(node.func,ast.Attribute) and node.func.attr=="format"
                  and isinstance(node.func.value,ast.Constant) and isinstance(node.func.value.value,str)):
                fragments = [node.func.value.value]
            else:
                continue
            for fragment in fragments:
                words = fragment.upper().split()
                # WITH introduces a SQL common table expression. Ordinary messages can
                # contain the English preposition, such as an error with an exit status.
                assert "WITH" not in words[:1] and not any(
                    word in words for word in ("SELECT", "UPDATE", "INSERT", "DELETE", "WHERE")
                ), path.name


def test_git_add_excludes_uncommitted_write_temps() -> None:
    if not ROOT.is_dir():
        pytest.skip("Requires the isolated stage 2 work directory")
    with tempfile.TemporaryDirectory(dir=ROOT) as tmp:
        repo = Path(tmp)
        def git(*args: str) -> str:
            return subprocess.check_output(["git","-C",str(repo),*args],text=True,timeout=10)
        git("init","-q","-b","main")
        path = repo/".git/info/exclude"
        with path.open("ab") as stream:
            stream.write(b"\n# Keep the administrator's rules\nexisting-ignore")
        exclude_write_temps(repo)
        once = path.read_bytes()
        exclude_write_temps(repo)
        assert path.read_bytes() == once
        marker = "page.md.tmp-" + str(uuid4())
        (repo/marker).write_text("unacknowledged")
        (repo/"valid.md").write_text("published")
        (repo/"existing-ignore").touch()
        folder = repo/("folder.md.tmp-" + str(uuid4()))
        folder.mkdir()
        (folder/"valid.md").write_text("published")
        git("add","-A")
        assert set(git("ls-files","-z").split("\x00")[:-1]) == {"valid.md",folder.name+"/valid.md"}
