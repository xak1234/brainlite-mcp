"""Markdown views, chunks and slugs, including byte and offset preservation."""

import hashlib

import pytest

from brainlite.markdown import (
    MAX, chunk_page, heading_index, locate_chunk, norm_hash, normalize_slug, sha256, views,
)


def test_views_split_truth_and_timeline():
    content = ("---\ntype: event\ntitle: Déjà vu\n---\n\n# Head\r\nline\r\n---\r\nnext"
               "\n\n<!-- timeline -->\n\nhistory\r\nend\n")
    assert views(content) == ("# Head\r\nline\r\n---\r\nnext", "history\r\nend")
    assert views("---\r\n---\r\n\r\nbody\r\n---\r\nend") == ("body\r\n---\r\nend", "")
    assert views("prefix\n---\nx") == ("prefix\n---\nx", "")
    assert views("\ufeff---\nx: 1\n---\nbody") == ("\ufeff---\nx: 1\n---\nbody", "")


def test_chunks_indices_and_fences():
    content = "---\ntitle: x\n---\n# Top\n" + "x" * 240 + "\n## One\n" + "a" * 210 + "\n"
    content += "~~~md\n## fake\n~~~\n## Two\n" + "é" * 6800 + "\n"
    chunks = chunk_page(content, "unused")
    assert chunks == chunk_page(content, "unused")
    assert [c.ord for c in chunks] == list(range(len(chunks)))
    assert [c.heading for c in chunks][:2] == ["Top", "Top > One"]
    assert chunks[-1].heading == "Top > Two"
    assert all(c.text == content[c.char_start:c.char_end] and len(c.text) <= MAX for c in chunks)
    assert all(c.text_sha256 == hashlib.sha256(c.text.encode()).hexdigest() for c in chunks)
    assert heading_index(content).at(content.index("## fake")) == "Top > One"


def test_chunk_overlap_merge_and_empty_body():
    text = "# Top\n" + "large" * 50 + "\n## Small\nsmall\n## Next\n" + "body" * 100 + "\n"
    chunks = chunk_page(text, "Title")
    assert len(chunks) == 2
    assert chunks[1].heading == "Top > Small" and "## Next\n" in chunks[1].text
    text = "# Main\n" + ("a" * 96 + "\n\n") * 45
    chunks = chunk_page(text, "Title")
    for earlier, later in zip(chunks, chunks[1:]):
        assert earlier.char_end is not None and later.char_start is not None
        overlap = earlier.char_end - later.char_start
        assert 0 < overlap <= 200
        assert text[later.char_start - 1] == "\n"
        assert earlier.text[-overlap:] == later.text[:overlap]
    empty = chunk_page("---\r\n---\r\n", "Title")
    assert len(empty) == 1 and empty[0].text == "Title" and empty[0].char_start is None


def test_locate_chunk():
    content = "# Main\n## Rowan · 2026-11-20 19:05\r\nHi\r\n## Bot · 2026-11-20 19:06\nHello"
    index = heading_index(content)
    pos = content.index("Hello")
    assert locate_chunk(content, "synthetic\nheader\nHello", "fenced_code", 0, index) == (
        pos, pos + 5, "Main > Bot · 2026-11-20 19:06")
    assert locate_chunk(content, "missing", "compiled_truth", 0, index) == (None, None, "")


@pytest.mark.parametrize("slug", ["../x", "/etc/passwd", ".git/config", "-bad", "a\\b",
                                  "one//two", "line\x00x", "z/ name", "é" * 101])
def test_slug_rejects_invalid_segments(slug):
    with pytest.raises(ValueError, match="slug_invalid"):
        normalize_slug(slug)


def test_slug_and_fact_hash_unicode():
    assert normalize_slug("A/Cafe\u0301.MD") == "a/café"
    assert norm_hash("  Ｅxample  \t text. ") == sha256("example text")
