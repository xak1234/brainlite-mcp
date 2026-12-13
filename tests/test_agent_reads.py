"""DESIGN A21 rows 1 to 3 on the live-mode write-test clone over real HTTP MCP."""
from __future__ import annotations

from collections.abc import Iterator
from uuid import uuid4

import pytest

from brainlite.brief import open_items
from stage2_write_harness import CONFIG, Harness


@pytest.fixture(scope="module")
def h() -> Iterator[Harness]:
    if not CONFIG.exists():
        pytest.skip("Requires the configured stage 2 private live database and repository clone")
    harness = Harness()
    try:
        harness.start()
        yield harness
    finally:
        harness.close()


def test_open_items_follow_open_headings_and_skip_fences() -> None:
    rows = [{"slug": "a", "source_id": "default", "content": "---\ntitle: t\n---\n# Plan\n- not open\n"
             "## Open before Friday\n- first\n1. second\n```\n- fenced\n```\n## Done\n- closed\n"}]
    assert [i["text"] for i in open_items(rows)] == ["first", "second"]
    assert open_items(rows * 30, cap=20) == open_items(rows * 30)[:20] and len(open_items(rows * 30)) == 20


def test_superseded_pages_rank_after_current_ones(h: Harness) -> None:
    word = "zq" + uuid4().hex[:10]
    old = f"projects/{word}/plan-v1"
    new = f"projects/{word}/plan-v2"
    h.call("put_page", slug=old, force=True,
           content=f"---\ntitle: {word} plan first\nsuperseded_by: {new}\n---\n{word} {word} {word} gauges are blue.\n")
    h.call("put_page", slug=new, force=True, content=f"---\ntitle: {word} plan second\n---\n{word} gauges are green.\n")
    hits = h.call("search", query=f"{word} gauges", limit=5)
    order = [(r["slug"], r["superseded_by"]) for r in hits if r["slug"] in (old, new)]
    assert order == [(new, None), (old, new)]
    h.call("put_page", slug=old, force=True, content=f"---\ntitle: {word} plan first\nstatus: superseded\n---\n{word} blue.\n")
    hits = h.call("search", query=word, limit=5)
    assert {r["slug"]: r["superseded_by"] for r in hits}[old] is True


def test_similar_pages_only_when_a_page_is_created(h: Harness) -> None:
    word = "zq" + uuid4().hex[:10]
    first = h.call("put_page", slug=f"notes/{word}-runbook", force=True,
                   content=f"---\ntitle: {word} runbook\n---\nsteps\n")
    assert all(word not in s["slug"] for s in first["similar"])
    second = h.call("put_page", slug=f"notes/{word}-restore", force=True,
                    content=f"---\ntitle: {word} runbook v2\n---\nsteps\n")
    assert second["similar"][0]["slug"] == f"notes/{word}-runbook" and second["similar"][0]["similarity"] >= 0.45
    update = h.call("put_page", slug=f"notes/{word}-restore", force=True,
                    content=f"---\ntitle: {word} runbook v2\n---\nmore steps\n")
    assert "similar" not in update
    capture = h.call("capture", content=f"# {word} runbook\n\nnotes")
    assert f"notes/{word}-runbook" in {s["slug"] for s in capture["similar"]}


def test_brief_rebuilds_a_subject(h: Harness) -> None:
    word = "zq" + uuid4().hex[:10]
    prefix = f"projects/{word}"
    h.call("put_page", slug=prefix + "/handover", force=True,
           content=f"---\ntitle: {word} handover\n---\n# {word}\n\n## Open\n- ship it\n- test it\n\n## Done\n- old\n")
    h.call("put_page", slug=prefix + "/notes", force=True, content=f"---\ntitle: {word} notes\n---\nnotes\n")
    h.call("put_page", slug=prefix + "/old", force=True,
           content=f"---\ntitle: {word} old\nsuperseded_by: {prefix}/notes\n---\nold\n")
    h.call("put_page", slug=f"decisions/2026-11-24-{word}-choice", force=True,
           content=f"---\ntitle: {word} choice\n---\nWe chose the blue one for {word}.\n")
    b = h.call("brief", topic=prefix)
    assert b["mode"] == "prefix" and b["hub"]["slug"] == prefix + "/handover"
    assert [i["text"] for i in b["open"]] == ["ship it", "test it"]
    assert {r["slug"] for r in b["recent"]} == {prefix + "/handover", prefix + "/notes"}
    assert [d["slug"] for d in b["decisions"]] == [f"decisions/2026-11-24-{word}-choice"]
    assert b["hub"]["text"].startswith(f"# {word}") and b["hub"]["truncated"] is False
    words = h.call("brief", topic=f"{word} choice", limit=3)
    assert words["mode"] == "search" and len(words["recent"]) <= 3
    assert f"decisions/2026-11-24-{word}-choice" in [d["slug"] for d in words["decisions"]]
    ok, error = h.call_result("brief", topic=prefix, source_id="no-such-source")
    assert not ok and error["code"] in ("permission_denied", "invalid_params")
    ok, error = h.call_result("brief", topic="")
    assert not ok and error["code"] == "invalid_params"
