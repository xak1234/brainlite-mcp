"""Operational history uses measured slots, including explicitly unknown readings."""
from __future__ import annotations

import asyncio
import json
import re
import socket
import stat
import sys
import xml.etree.ElementTree as ET
from html.parser import HTMLParser
from pathlib import Path
from unittest.mock import AsyncMock
from urllib.parse import urljoin, urlsplit

import pytest
from test_panel import BASE, Fixture, login
from test_panel import site as site  # noqa: PLC0414 -- pytest fixture re-export

from brainlite import cli, metrics, panel
from brainlite import panel_views as views

NOW = 1_795_521_600
DAY = 86_400


class Document(HTMLParser):
    """Read URL attributes, text in comparison rows and element counts without a browser."""

    def __init__(self, page: str) -> None:
        super().__init__()
        self.tags: list[tuple[str, dict[str, str | None]]] = []
        self.rows: dict[str, list[str]] = {}
        self.key: str | None = None
        self.cell: list[str] | None = None
        self.feed(page)

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attributes = dict(attrs)
        self.tags.append((tag, attributes))
        if tag == "tr":
            self.key = attributes.get("data-metric")
            if self.key:
                self.rows[self.key] = []
        if tag in ("td", "th") and self.key:
            self.cell = []

    def handle_data(self, data: str) -> None:
        if self.cell is not None:
            self.cell.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag in ("th", "td") and self.key and self.cell is not None:
            self.rows[self.key].append("".join(self.cell).strip())
            self.cell = None
        if tag == "tr":
            self.key = None


def test_panel_sample_cli_persists_real_disk_and_nulls_during_postgres_outage(
    site: Fixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = site.config
    for src in config["sources"]["ids"]:
        (Path(config["storage"]["repos_dir"]) / src).mkdir()
    monkeypatch.setattr(cli, "load_config", lambda: config)
    monkeypatch.setattr(sys, "argv", ["brainlite", "panel", "sample"])
    # Bind without listening so the health address is local, reserved and unreachable.
    with socket.socket() as closed:
        closed.bind(("127.0.0.1", 0))
        config["server"]["port"] = closed.getsockname()[1]
        monkeypatch.setattr(metrics, "unit_states", lambda: [{"Id": "brainlite-worker.service", "ActiveState": "active"}])
        unknown_use = {f"{metric}.{group}": None for metric in ("calls", "errors", "p95_ms")
                       for group in ("search", "brief", "read", "write")}
        monkeypatch.setattr(metrics, "usage", AsyncMock(return_value=unknown_use))
        assert cli.main() == 0
    file = tmp_path / "metrics" / "samples.jsonl"
    assert stat.S_IMODE(file.stat().st_mode) == 0o640
    line, = file.read_text().splitlines()
    record = json.loads(line)
    assert record["time"] > 0
    values = record["values"]
    assert 0 < values["disk_free"] <= values["disk_total"]
    assert values["repo_bytes"] > 0
    assert values["backup_bytes"] == 0
    assert values["worker_up"] == 1
    assert values["pg_up"] == values["api_up"] == 0
    unavailable = {"db_bytes", "api_ms", "ai_up", "doctor_passed", "doctor_failed", "backup_hours",
                   "oldest_queued", "missing_vectors", "pending_writes", *unknown_use}
    for src in config["sources"]["ids"]:
        unavailable.update(f"{name}.{src}" for name in ("pages", "chunks", "content_bytes"))
    for kind in ("embed_chunks", "git_commit", "reindex"):
        unavailable.update((f"queued.{kind}", f"failed.{kind}"))
    for key in unavailable:
        assert key in values and values[key] is None, key


def elements(svg: ET.Element, css_class: str) -> list[ET.Element]:
    return [node for node in svg.iter() if css_class in node.attrib.get("class", "").split()]


def test_svg_distinguishes_empty_single_and_disconnected_measurements() -> None:
    empty = ET.fromstring(metrics.chart_svg([]))
    assert "no sample" in "".join(empty.itertext()).lower()
    assert not elements(empty, "chart-line") and not elements(empty, "chart-point")
    one = ET.fromstring(metrics.chart_svg([None, 8, None]))
    assert len(elements(one, "chart-point")) == 1 and not elements(one, "chart-line")
    gap = ET.fromstring(metrics.chart_svg([1, 2, None, 3, 4]))
    paths = elements(gap, "chart-line")
    assert sum(path.attrib["d"].count("M") for path in paths) == 2
    strip = ET.fromstring(metrics.chart_svg([1, None, 0], "strip"))
    for classification in ("strip-up", "strip-unknown", "strip-down"):
        assert elements(strip, classification), classification


def test_reduction_caps_geometry_and_retains_worst_and_missing_values() -> None:
    values: list[int | None] = [12] * (365 * 96)
    values[100], values[101], values[102] = 900, 0, None
    for mode, expected in (("min", 0), ("max", 900)):
        bins = list(metrics.reduced(values, mode))
        assert len(bins) <= 300
        bucket, = [item for item in bins if item[0] <= 101 < item[1]]
        assert bucket[2] == expected and bucket[3]
    means = list(metrics.reduced(values, "mean"))
    bucket, = [item for item in means if item[0] <= 101 < item[1]]
    observed = [n for n in values[bucket[0]:bucket[1]] if n is not None]
    assert bucket[2] == pytest.approx(sum(observed) / len(observed))
    svg = ET.fromstring(metrics.chart_svg(values, "max", 400))
    commands = [re.findall(r"[ML]", el.attrib["d"]) for el in elements(svg, "chart-line")]
    assert sum(map(len, commands)) + len(elements(svg, "chart-point")) <= 300
    assert elements(svg, "chart-limit")


def test_history_compares_matching_slots_displays_limits_and_escapes_source(site: Fixture) -> None:
    config = site.config
    source = "fixture<foreign-element>"
    config["sources"]["ids"] = [source]
    for offset, count in ((30, 7), (7, 14), (1, 21), (0, 28)):
        metrics.append_sample(config, {"time": NOW - offset * DAY,
                                       "values": {f"pages.{source}": count, "p95_ms.search": count}})
    def history_text(now: int) -> str:
        sections = []
        for name in ("health", "storage", "activity"):
            view = views.View(name, "7d", "comparison")
            views.history(view, config, now)
            sections.append(view.html())
        return "".join(sections)

    page = history_text(NOW)
    doc = Document(page)
    assert not any(tag == "foreign-element" for tag, _ in doc.tags)
    assert "&lt;foreign-element&gt;" in page
    assert doc.rows[f"pages.{source}"][-4:] == ["28", "21", "14", "7"]
    expected = {"disk_free", "disk_total", "db_bytes", "backup_bytes", "repo_bytes", "api_up", "api_ms",
                "worker_up", "pg_up", "ai_up", "oldest_queued", "missing_vectors", "pending_writes",
                "backup_hours", "doctor_passed", "doctor_failed", "calls.search", "calls.brief", "p95_ms.brief", "errors.brief", "p95_ms.read", "errors.write",
                f"chunks.{source}", f"content_bytes.{source}", "queued.embed_chunks", "failed.git_commit"}
    assert expected <= set(doc.rows)
    assert re.search(r"10(?:\.0+)?\s*Gi?B", page) and re.search(r"400(?:\.0+)?\s*ms", page)
    for label in ("Now", "Start", "Difference", "Low", "High"):
        assert label in page
    # A value from seven days ago must not masquerade as today's sample.
    missing = Document(history_text(NOW + DAY))
    assert missing.rows[f"pages.{source}"][-4] not in {"28", "21", "14", "7"}


def test_authenticated_empty_history_all_ranges_are_self_contained(site: Fixture) -> None:
    async def run() -> None:
        async with site.browser() as http:
            await login(http, site.password)
            for span in ("24h", "7d", "30d", "1y"):
                response = await http.get("/panel/health", params={"range": span})
                assert response.status_code == 200
                doc = Document(response.text)
                assert any(tag == "section" and attrs.get("id") == "health" for tag, attrs in doc.tags)
                assert sum(tag == "svg" for tag, _ in doc.tags) >= 4
                assert sum(tag == "style" for tag, _ in doc.tags) == 1
                assert "no sample" in response.text.lower()
                assert site.config["server"]["public_url"] not in response.text
                assert not re.search(r"@import\b|url\(\s*['\"]?(?:https?:)?//", response.text, re.IGNORECASE)
                for tag, attrs in doc.tags:
                    assert tag not in {"script", "iframe", "object", "embed"}
                    assert not any(name.startswith("on") for name in attrs)
                    for key in ("href", "src", "xlink:href", "action", "formaction"):
                        if attrs.get(key):
                            target = urlsplit(urljoin(BASE + "/panel", str(attrs[key])))
                            assert (target.scheme, target.netloc) == ("http", "localhost:13016")
                links = [attrs.get("href") or "" for tag, attrs in doc.tags if tag == "a"]
                assert all(any(f"range={wanted}" in url for url in links) for wanted in ("24h", "7d", "30d", "1y"))
    asyncio.run(run())


def test_history_modules_and_stylesheet_stay_within_design_limits() -> None:
    assert len(Path(metrics.__file__).read_bytes().splitlines()) <= 300
    assert len(Path(panel.__file__).read_bytes().splitlines()) <= 400
    assert len(Path(views.__file__).read_bytes().splitlines()) <= 400
    assert len(views.STYLE.splitlines()) <= 150


def test_daily_trim_recovers_after_interruption_before_rename(site: Fixture, monkeypatch: pytest.MonkeyPatch) -> None:
    config = site.config
    now = NOW + 450 * DAY
    def append(stamp: int) -> None:
        metrics.append_sample(config, {"time": stamp, "values": {"api_up": 1}})
    append(now - 401 * DAY)
    append(now - 400 * DAY)
    path = Path(config["storage"]["repos_dir"]).parent / "metrics/samples.jsonl"
    original = path.read_bytes()
    def interrupt(*args: object) -> None:
        raise OSError("interrupted before publication")
    with monkeypatch.context() as patch:
        patch.setattr(metrics.os, "replace", interrupt)
        with pytest.raises(OSError):
            append(now)
        assert path.read_bytes() == original
    append(now)
    # The cutoff is inclusive. A second write on the same UTC day appends without replacing.
    inode = path.stat().st_ino
    append(now + 15)
    assert path.stat().st_ino == inode and stat.S_IMODE(path.stat().st_mode) == 0o640
    assert [json.loads(line)["time"] for line in path.read_text().splitlines()] == [now - 400*DAY, now, now + 15]
    assert [r["time"] for r in metrics.load_samples(config, 0, now + 20)] == [now - 400*DAY, now + 15]


def test_sample_append_failure_returns_nonzero(site: Fixture, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "metrics").write_text("fixture")
    monkeypatch.setattr(cli, "load_config", lambda: site.config)
    monkeypatch.setattr(metrics, "collect", AsyncMock(return_value={"time": NOW, "values": {}}))
    monkeypatch.setattr(sys, "argv", ["brainlite", "panel", "sample"])
    assert cli.main() != 0


def test_usage_counts_window_errors_p95_and_incomplete_reader(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from datetime import UTC, datetime
    path = tmp_path / "socket"
    from brainlite import host
    connect = asyncio.open_unix_connection
    async def open_test_socket(socket_path: str, **kwargs):
        assert socket_path == "/run/brainlite-usage-journal.sock"
        return await connect(path, **kwargs)
    monkeypatch.setattr(host, "systemctl", lambda: ("/usr/bin/systemctl",))
    monkeypatch.setattr(asyncio, "open_unix_connection", open_test_socket)

    async def run() -> None:
        def record(stamp: int, tool: str, latency: int, ok: bool) -> bytes:
            return (json.dumps([datetime.fromtimestamp(stamp, UTC).isoformat(), tool, latency, ok]) + "\n").encode()
        rows = [record(NOW, "search" if i % 2 else "query", i, i != 5) for i in range(1, 21)]
        rows += [record(NOW-900, "query", 999, False), record(NOW+1, "query", 999, False),
                 record(NOW-899, "get_page", 10, True), record(NOW, "brief", 5, True), record(NOW, "brief", 14, False)]
        async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            writer.writelines(rows)
            await writer.drain()
            writer.close()
            await writer.wait_closed()
        async with await asyncio.start_unix_server(serve, path) as server:
            assert all(v is None for v in (await metrics.usage(NOW)).values())
            rows.append(b"END\n")
            result = await metrics.usage(NOW)
            assert (result["calls.search"], result["errors.search"], result["p95_ms.search"]) == (20, 1, 19)
            assert (result["calls.brief"], result["errors.brief"], result["p95_ms.brief"]) == (2, 1, 14)
            assert result["calls.read"] == 1 and result["p95_ms.read"] == 10
            assert result["calls.write"] == result["errors.write"] == 0 and result["p95_ms.write"] is None
            server.close()
    asyncio.run(run())


def test_store_serializes_concurrent_samples_and_recovers_partial_tail(site: Fixture) -> None:
    from concurrent.futures import ThreadPoolExecutor
    stamps = [NOW + i for i in range(10)]
    def append(stamp: int) -> None:
        metrics.append_sample(site.config, {"time": stamp, "values": {"api_up": 1}})
    with ThreadPoolExecutor(max_workers=4) as workers:
        list(workers.map(append, stamps))
    path = Path(site.config["storage"]["repos_dir"]).parent / "metrics/samples.jsonl"
    assert sorted(json.loads(line)["time"] for line in path.read_text().splitlines()) == stamps
    with path.open("ab") as f:
        f.write(b'{"time":')
    append(NOW + 901)
    with path.open("a") as f:
        f.write(json.dumps({"time": NOW + 905, "values": {"disk_free": "unreadable"}}) + "\n")
    assert metrics.load_samples(site.config, NOW + 905, NOW + 905)[0]["values"]["disk_free"] is None
    assert [r["time"] for r in metrics.load_samples(site.config, NOW, NOW + 901)] == [stamps[-1], NOW + 901]
