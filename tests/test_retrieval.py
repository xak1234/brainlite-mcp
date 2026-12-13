"""Regression tests for the source-qualified rank and distinct question expectations."""

import pytest

from brainlite.retrieval import (
    check_extended,
    question_targets,
    rank_figures,
    target_rank,
)

EXTENDED_SOURCES = ("notes", "mail")


def test_rank_needs_both_slug_and_an_accepted_source() -> None:
    rows = [{"slug": "notes/shared", "source_id": "default"},
            {"slug": "notes/other", "source_id": "crypt"},
            {"slug": "notes/shared", "source_id": "crypt"}]
    item = {"slug": "notes/shared", "sources": ["crypt"]}
    assert target_rank(item, rows[:2]) is None
    assert target_rank(item, rows) == 3
    assert target_rank({"slug": "notes/shared", "sources": ["crypt", "default"]}, rows) == 1
    assert rank_figures({"title": [1, None], "phrase": [3, None]}) == {
        "title_top10": 1, "title_top1": 1, "phrase_top10": 1, "phrase_top1": 0,
    }


def test_question_targets_count_each_distinct_question_page_pair_once() -> None:
    targets = question_targets([
        {"q": "first", "expected": ["a", "a", "b"]},
        {"q": "second", "expected": ["a"]},
        {"q": "first", "expected": ["a", "c"]},
        {"q": "empty", "expected": []},
    ])
    assert targets == {"first": {"a", "b", "c"}, "second": {"a"}, "empty": set()}
    assert sum(len(slugs) for slugs in targets.values()) == 4


def test_extended_passes_at_nine_top10_hits_even_with_no_rank_one() -> None:
    cohort = {"figures": rank_figures({"phrase": [10] * 9 + [None], "title": [10] * 9 + [None]}),
              "sizes": {"phrase": 10, "title": 10}}
    assert check_extended({source: cohort for source in EXTENDED_SOURCES})


@pytest.mark.parametrize("source", EXTENDED_SOURCES)
@pytest.mark.parametrize("kind", ["phrase", "title"])
def test_one_extended_set_below_nine_fails(source: str, kind: str, capsys: pytest.CaptureFixture[str]) -> None:
    cohorts = {name: {"figures": rank_figures({"phrase": [1] * 10, "title": [1] * 10}),
                      "sizes": {"phrase": 10, "title": 10}} for name in EXTENDED_SOURCES}
    cohorts[source]["figures"][kind + "_top10"] = 8
    cohorts[source]["figures"][kind + "_top1"] = 8
    assert not check_extended(cohorts)
    lines = [line.split() for line in capsys.readouterr().out.splitlines()]
    assert [(line[0], line[1]) for line in lines if line[-1] == "FAIL"] == [(source, kind)]
    assert sum(line[-1] == "PASS" for line in lines) == 2 * len(EXTENDED_SOURCES) - 1
