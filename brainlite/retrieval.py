"""Replay a retrieval query set against its recorded floors.

A set is a JSON file with "phrase", "title" and "questions" lists and a "baseline" of floors.
It may name its "sources"; otherwise the configured default read sources are searched.
Beside the default set, an optional retrieval_queries_extended.json holds ten phrases and
ten titles for each extra source, keyed by source ID.
"""
from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

import psycopg

from .search import Search
from .reports import write_report

EXTENDED_TOP10_MIN = 9


Ranks = dict[str, list[int | None]]


def target_rank(item: dict[str, Any], rows: list[dict[str, Any]]) -> int | None:
    return next((n for n, row in enumerate(rows, 1)
                 if row["slug"] == item["slug"] and row["source_id"] in item["sources"]), None)


def question_targets(items: list[dict[str, Any]]) -> dict[str, set[str]]:
    targets: dict[str, set[str]] = {}
    for item in items:
        targets.setdefault(item["q"], set()).update(item["expected"])
    return targets


async def measure_known(search: Search, db: psycopg.AsyncConnection[Any], data: dict[str, Any],
                        sources: list[str]) -> tuple[Ranks, bool]:
    ranks: Ranks = {"phrase": [], "title": []}
    degraded = False
    for name, measured in ranks.items():
        for item in data[name]:
            rows, note = await search.search(db, item["q"], limit=10, read_sources=sources)
            degraded |= note is not None
            measured.append(target_rank(item, rows))
    return ranks, degraded


def rank_figures(ranks: Ranks) -> dict[str, int]:
    return {
        "phrase_top10": sum(rank is not None for rank in ranks["phrase"]),
        "phrase_top1": ranks["phrase"].count(1),
        "title_top10": sum(rank is not None for rank in ranks["title"]),
        "title_top1": ranks["title"].count(1),
    }


def check_extended(extended: dict[str, dict[str, Any]]) -> bool:
    """Report each ten-query set and require every source and kind to pass."""
    passed = True
    for source, result in extended.items():
        for kind in ("phrase", "title"):
            figures = result["figures"]
            hits = figures[kind + "_top10"]
            ok = hits >= EXTENDED_TOP10_MIN
            passed = passed and ok
            print(f"{source:8} {kind:6}  top 10 {hits:2} of {result['sizes'][kind]:2}, "
                  f"rank 1 {figures[kind + '_top1']:2}  floor {EXTENDED_TOP10_MIN}  {'PASS' if ok else 'FAIL'}")
    return passed


async def run_retrieval(config: dict[str, Any], path: Path | None) -> int:
    root = Path(config["storage"]["root"])
    default_set = root / "docs/verify/retrieval_queries.json"
    path = path or default_set
    extended_set = path.with_name("retrieval_queries_extended.json")
    report_path = root / "reports/retrieval.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    baseline = data["baseline"]
    configured = config["sources"]["ids"]
    sources = [s for s in data.get("sources", config["sources"]["default_read"]) if s in configured]
    supplemental = {}
    if path.resolve() == default_set and extended_set.is_file():
        supplemental = json.loads(extended_set.read_text(encoding="utf-8"))
        if not isinstance(supplemental, dict) or not supplemental:
            raise ValueError("Empty extended retrieval corpus")
    found = expected = 0
    extended: dict[str, dict[str, Any]] = {}
    search = Search(config)
    try:
        async with await psycopg.AsyncConnection.connect(config["db"]["dsn"], autocommit=True) as db:
            ranks, degraded = await measure_known(search, db, data, sources)
            for query, wanted in question_targets(data["questions"]).items():
                rows, note = await search.search(db, query, limit=5, read_sources=sources)
                degraded |= note is not None
                returned = {row["slug"] for row in rows if row["source_id"] in sources}
                expected += len(wanted)
                found += len(wanted & returned)

            for source, cohort in supplemental.items():
                items = cohort["phrase"] + cohort["title"]
                if (source not in configured or len(cohort["phrase"]) != 10 or len(cohort["title"]) != 10
                        or any(source not in i["sources"] for i in items)):
                    raise ValueError("Invalid extended retrieval cohort for " + source)
                measured, fallback = await measure_known(search, db, cohort, configured)
                degraded |= fallback
                extended[source] = {"figures": rank_figures(measured), "ranks": measured,
                                    "sizes": {name: len(values) for name, values in measured.items()}}
    finally:
        await search.aclose()
    figures = {**rank_figures(ranks), "question_expected_found": found}
    required = {
        "phrase_top10": int(baseline["phrase_top10"]), "title_top10": int(baseline["title_top10"]),
        "title_top1": int(baseline["title_top1"]), "question_expected_found": math.ceil(0.9 * expected),
    }
    sizes = {"phrase_top10": len(ranks["phrase"]), "phrase_top1": len(ranks["phrase"]),
             "title_top10": len(ranks["title"]), "title_top1": len(ranks["title"]),
             "question_expected_found": expected}
    for name, value in figures.items():
        floor = required.get(name)
        verdict = "" if floor is None else ("PASS" if value >= floor else "FAIL")
        print(f"{name:26} {value:3} of {sizes[name]:3}  baseline {'-' if floor is None else floor!s:>3}  {verdict}")
    extended_ok = check_extended(extended)
    passed = not degraded and extended_ok and all(figures[name] >= floor for name, floor in required.items())
    report: dict[str, Any] = {"set": str(path), "sources": sources, "figures": figures, "required": required,
                              "sizes": sizes, "ranks": ranks, "degraded": degraded, "passed": passed}
    if extended:
        report["extended"] = {"set": str(extended_set), "read_sources": configured,
                              "required_top10": EXTENDED_TOP10_MIN, "by_source": extended}
    if degraded:
        print("Embedding endpoint unavailable: the set needs hybrid search. Not a valid run.")
    write_report(report_path, report)
    print("Retrieval", "PASS" if passed else "FAIL", "-", report_path)
    return 2 if degraded else 0 if passed else 1
