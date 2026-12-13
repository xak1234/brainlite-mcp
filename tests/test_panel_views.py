"""A15 routes, list expansion, chart ownership and selective reads."""
from __future__ import annotations

import asyncio
import re
from typing import Any

import pytest
from test_metrics import Document
from test_panel import Fixture, Inputs, login
from test_panel import site as site  # noqa: PLC0414 -- shared HTTP fixture

from brainlite import panel
from brainlite import panel_dials as dials
from brainlite import panel_views as views


def test_sections_tabs_and_invalid_routes(site: Fixture) -> None:
    async def run() -> None:
        async with site.browser() as http:
            assert (await http.get("/panel/unknown")).status_code == 404
            for name in views.SECTIONS:
                response = await http.get(views.section_url(name))
                assert response.status_code == 303 and response.headers["location"] == "/panel/login"
            csrf = await login(http, site.password)
            for name in views.SECTIONS:
                path = views.section_url(name)
                page = await http.get(path)
                assert page.status_code == 200
                tags = Document(page.text).tags
                assert [a["id"] for tag, a in tags if tag == "section"] == [name]
                assert re.findall(r'<a href="(/panel(?:/[a-z]+)?)" aria-current="page">', page.text) == [path]
                links = {a.get("href") for tag, a in tags if tag == "a"}
                assert {views.section_url(k) for k in views.SECTIONS} <= links
                assert "script" not in {tag for tag, _ in tags}
                assert (await http.get(path, params={"show": "absent"})).status_code == 400
            for url in ("/panel/unknown", "/panel/history", "/panel/overview"):
                assert (await http.get(url)).status_code == 404
            assert (await http.get("/panel/status?show=units&show=units")).status_code == 400
            assert (await http.get("/panel/storage?show=doctor")).status_code == 400
            for page in (await http.get("/panel/login"), await http.post("/panel/confirm", data={"csrf": csrf, "action": "doctor"})):
                assert not any(tag == "script" for tag, _ in Document(page.text).tags)
    asyncio.run(run())


def test_overview_cards_and_lazy_status(site: Fixture, monkeypatch: pytest.MonkeyPatch) -> None:
    def forbidden(*args: Any, **kwargs: Any) -> None:
        pytest.fail("Overview/status invoked a storage or journal reader")

    for name in ("database_storage", "directory_sizes", "_journal", "backup_inventory"):
        monkeypatch.setattr(views, name, forbidden)
    async def run() -> None:
        async with site.browser() as http:
            await login(http, site.password)
            page = await http.get("/panel")
            assert page.status_code == 200
            doc = Document(page.text)
            assert not any(tag == "table" for tag, _ in doc.tags)
            cards = re.findall(r'<article class="reading summary">(.*?)</article>', page.text, re.DOTALL)
            assert len(cards) == len(views.SECTIONS) - 1
            for name, card in zip(list(views.SECTIONS)[1:], cards, strict=True):
                assert f'href="/panel/{name}"' in card
                assert re.search(r'>(ok|warning|failed)</strong>', card)
                assert 2 <= card.count("<p>") <= 3 and card.count("<svg") == 1
            monkeypatch.setattr(views, "database", forbidden)
            assert (await http.get("/panel/status")).status_code == 200
    asyncio.run(run())


def test_fifty_units_preview_and_single_detail(site: Fixture, monkeypatch: pytest.MonkeyPatch) -> None:
    units = [{"Id": f"fixture-{i:02d}.service", "ActiveState": "active" if i else "failed",
              "StateChangeTimestampMonotonic": str(i)} for i in range(50)]
    monkeypatch.setattr(views, "unit_states", lambda: units)
    async def run() -> None:
        async with site.browser() as http:
            await login(http, site.password)
            page = await http.get("/panel/status")
            records = re.findall(r"<td>(fixture-\d+.service)</td>", page.text)
            expected = [units[0]["Id"]] + [u["Id"] for u in reversed(units[-7:])]
            assert records == expected
            assert '<a class="all" href="/panel/status?show=units#detail">all 50</a>' in page.text
            expanded = (await http.get("/panel/status?show=units")).text
            assert expanded.count('<aside id="detail"') == 1
            detail = expanded.split('<aside id="detail"', 1)[1].split("</aside>", 1)[0]
            assert len(set(re.findall(r"<td>(fixture-\d+.service)</td>", detail))) == 50
            assert expanded.split("<aside", 1)[0].count("fixture-") == 8
    asyncio.run(run())


def test_only_selected_control_group_and_separate_confirmation(site: Fixture) -> None:
    async def run() -> None:
        async with site.browser() as http:
            token = await login(http, site.password)
            found: set[str] = set()
            for group, actions in panel.CONTROL_GROUPS.items():
                page = await http.get("/panel/controls", params={"group": group})
                assert page.status_code == 200
                visible = Inputs(page.text).values.get("action")
                assert visible == set(actions) and found.isdisjoint(actions)
                found.update(actions)
            assert found == panel.ACTIONS.keys()
            assert (await http.get("/panel/controls?group=unknown")).status_code == 400
            preview = await http.post("/panel/confirm", data={"csrf": token, "action": "backup"})
            assert preview.status_code == 200 and Inputs(preview.text).values.get("intent")
            assert "action" not in Inputs(preview.text).values and not site.calls
    asyncio.run(run())


def test_charts_ranges_and_comparison_belong_to_current_view(site: Fixture) -> None:
    async def run() -> None:
        async with site.browser() as http:
            await login(http, site.password)
            charts, comparisons = set(), set()
            for name in ("health", "storage", "activity"):
                path = views.section_url(name)
                page = await http.get(path + "?range=7d")
                doc = Document(page.text)
                keys = {a["data-metric"] for tag, a in doc.tags if tag == "article" and "data-metric" in a}
                assert keys and charts.isdisjoint(keys)
                charts.update(keys)
                assert all(views.metric_section(str(k)) == name for k in keys)
                links = {a.get("href") for tag, a in doc.tags if tag == "a"}
                assert {path + "?range=" + r for r in views.RANGES} <= links
                assert path + "?range=7d&show=comparison#detail" in links
                assert not doc.rows
                detail = Document((await http.get(path + "?range=7d&show=comparison")).text)
                assert set(detail.rows) >= keys and comparisons.isdisjoint(detail.rows)
                comparisons.update(detail.rows)
            all_metrics = views.measures(site.config)
            assert charts == {key for key, _, _, mode in all_metrics if mode}
            assert comparisons == {key for key, *_ in all_metrics}
    asyncio.run(run())


def test_readings_and_history_are_separate_panes(site: Fixture) -> None:
    async def run() -> None:
        async with site.browser() as http:
            await login(http, site.password)
            for name in ("health", "storage"):
                path = views.section_url(name)
                now = Document((await http.get(path)).text)
                assert not any("data-metric" in a for tag, a in now.tags if tag == "article")
                assert any(tag == "a" and a.get("href") == path and a.get("aria-current") == "true" for tag, a in now.tags)
                history = await http.get(path + "?range=24h")
                assert any("data-metric" in a for tag, a in Document(history.text).tags if tag == "article")
                assert 'class="reading' not in history.text
    asyncio.run(run())


def test_readings_use_binary_units_short_times_and_badges() -> None:
    assert views.when("Tue 2026-11-24 20:46:01 UTC") == views.when("2026-11-24T20:46:01+00:00") == "24 Nov 20:46"
    assert views._value("Bytes", 3 * 1024**3) == ("3.00 GiB", "num")
    assert views._value("Pages", 20814) == ("20,814", "num")
    html, _ = views._value("Since", "Tue 2026-11-24 08:31:00 UTC")
    assert "24 Nov 08:31" in html and 'title="Tue 2026-11-24 08:31:00 UTC"' in html
    assert views._value("State", "failed")[0] == '<span class="state-failed">failed</span>'
    card = views._table("Installation", ("Version", "Commit"), [("1.0.0", "abc1234")], stat=True)
    assert card.startswith('<article class="reading stat"') and "<table" not in card


def test_configuration_shows_every_setting_grouped_without_a_detail(site: Fixture) -> None:
    async def run() -> None:
        async with site.browser() as http:
            await login(http, site.password)
            page = (await http.get("/panel/config")).text
            for key, _ in views.config_rows(site.config):
                assert f"<dt>{views.esc(key.split('.', 1)[1])}</dt>" in page
            assert 'class="all"' not in page
            assert (await http.get("/panel/config?show=settings")).status_code == 400
    asyncio.run(run())


def test_dials_are_green_orange_or_red_and_leftover_units_stay_orange() -> None:
    assert dials.unit_problem({"Id": "brainlite-a7-full-01.service", "ActiveState": "failed", "Result": "exit-code"}) == 1
    assert dials.unit_problem({"Id": "brainlite-backup.service", "ActiveState": "failed", "Result": "exit-code"}) == 2
    assert dials.unit_problem({"Id": "brainlite-worker.service", "ActiveState": "inactive", "Result": "success"}) == 1
    assert dials.unit_problem({"Id": "brainlite-push.service", "ActiveState": "inactive", "Result": "success"}) == 0
    now = 1_795_600_000.0
    report = {"status": "warn", "at": "2026-11-25T06:00:00+00:00",
              "checks": [{"status": "ok"}] * 9 + [{"status": "warn"}]}
    def tones(**kw: Any) -> dict[str, str]:
        args: dict[str, Any] = {"report": report, "latest": {"disk_free": 40 * 1024**3, "disk_total": 100 * 1024**3, "p95_ms.search": 250},
                                "floor_gb": 10, "health": {"ai_endpoint": "up", "embed_coverage": 1.0, "missing_embeddings": 0,
                                                           "jobs": {"failed_7d": 0}},
                                "queue": [], "backup": {"modified": now - 5 * 3600, "restore_checked": True, "newest_bytes": 1}, "now": now}
        html = dials.health_dials(**{**args, **kw})
        return dict(re.findall(r'<figure class="dial (\w+)".*?<b>([^<]+)</b>', html)[i][::-1] for i in range(7))
    good = tones()
    assert good["Doctor"] == "warning" and good["Free disk"] == good["Backup"] == good["AI endpoint"] == good["Search speed"] == "ok"
    bad = tones(latest={"disk_free": 5 * 1024**3, "disk_total": 100 * 1024**3, "p95_ms.search": 1500},
                backup={"modified": now - 30 * 3600, "restore_checked": True, "newest_bytes": 1},
                health={"ai_endpoint": "down", "embed_coverage": 0.9, "missing_embeddings": 4, "jobs": {"failed_7d": 2}})
    assert (bad["Free disk"], bad["Backup"], bad["AI endpoint"], bad["Embeddings"], bad["Job queue"], bad["Search speed"]) == (
        "failed", "warning", "failed", "warning", "failed", "failed")


def test_live_feed_escapes_records_and_reports_an_unreadable_journal(monkeypatch: pytest.MonkeyPatch) -> None:
    async def records() -> list[tuple[str, str, float, bool]]:
        return [("2026-11-25T06:00:01+00:00", "<b>x</b>", 12.5, True), ("2026-11-25T06:00:02+00:00", "search", 900.0, False)]
    async def unreadable() -> list[tuple[str, str, float, bool]]:
        raise ValueError("unexpected usage record")
    monkeypatch.setattr(dials, "usage_records", records)
    html = asyncio.run(dials.live_feed())
    assert "&lt;b&gt;x&lt;/b&gt;" in html and "<b>x</b>" not in html and "<b>ERR</b>" in html and "2 calls in 17 min · 1 failed" in html
    monkeypatch.setattr(dials, "usage_records", unreadable)
    assert "usage journal unavailable" in asyncio.run(dials.live_feed())
