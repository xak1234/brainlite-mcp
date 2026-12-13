"""Verbatim markdown views, headings, chunks and identities."""

from __future__ import annotations

import hashlib
import re
import unicodedata
from bisect import bisect_right
from collections.abc import Iterator
from dataclasses import dataclass
from itertools import chain


TARGET, MAX, OVERLAP, TINY = 1600, 2400, 200, 200
_FM_OPEN = re.compile(r"---\r?\n")
_FM_CLOSE = re.compile(r"^---(?:\r?\n|\Z)", re.M)
_SENT = re.compile(r"^[^\S\n]*(?:<!--[^\S\n]*timeline[^\S\n]*-->|---[^\S\n]*timeline[^\S\n]*---)[^\S\n]*$", re.I | re.M)
# The literal newline lets the regex engine skip ordinary text in long sections.
# The lookahead leaves the next line boundary available after adjacent matches.
_MARK = r"(?:(#{1,3}) ([^\r\n]*)|(\x60{3}|~{3})[^\r\n]*)"
_BOUNDARY = r"(?:([ \t]*\r?\n)|((\x60{3}|~{3})[^\n]*(?:\n|\Z)))"
_MARK_FIRST, _MARK_NEXT = re.compile(_MARK), re.compile(r"\n(?=" + _MARK + ")")
_UNIT_FIRST, _UNIT_NEXT = re.compile(_BOUNDARY), re.compile(r"\n(?=" + _BOUNDARY + ")")
_INVALID = re.compile(r'[\x00-\x1f\x7f\\<>:"|?*]')


def sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def norm_hash(text: str) -> str:
    normalized = " ".join(unicodedata.normalize("NFKC", text).lower().split())
    return sha256(normalized.rstrip("."))


def normalize_slug(slug: str) -> str:
    slug = unicodedata.normalize("NFC", slug).lower().removesuffix(".md")
    if not 1 <= len(slug.encode()) <= 512 or _INVALID.search(slug):
        raise ValueError("slug_invalid")
    for part in slug.split("/"):
        if not part or len(part.encode()) > 200 or part.startswith((".", "-")) or part != part.strip(" "):
            raise ValueError("slug_invalid")
    return slug


def _body_start(content: str) -> int:
    opening = _FM_OPEN.match(content)
    if opening and (closing := _FM_CLOSE.search(content, opening.end())):
        return closing.end()
    return 0


def views(content: str) -> tuple[str, str]:
    body = content[_body_start(content):].lstrip("\r\n")
    match = _SENT.search(body)
    if match:
        return body[:match.start()].rstrip(), body[match.end():].lstrip("\r\n").rstrip()
    return body.rstrip(), ""


class HeadingIndex:
    def __init__(self, content: str):
        self.body_start = _body_start(content)
        self.starts = [self.body_start]
        self.paths = [""]
        self.parents = [""]
        levels: list[tuple[int, str]] = []
        fence = ""
        first = _MARK_FIRST.match(content, self.body_start)
        for mark in chain((first,) if first else (), _MARK_NEXT.finditer(content, self.body_start)):
            delimiter = mark[3]
            if delimiter:
                if not fence:
                    fence = delimiter
                elif delimiter == fence:
                    fence = ""
            elif not fence:
                level = len(mark[1])
                while levels and levels[-1][0] >= level:
                    levels.pop()
                parent = " > ".join(label for _, label in levels)
                title = mark[2].strip()
                levels.append((level, title))
                self.starts.append(mark.start(1))
                self.parents.append(parent)
                self.paths.append(f"{parent} > {title}" if parent else title)

    def at(self, offset: int) -> str:
        return self.paths[max(0, bisect_right(self.starts, offset) - 1)]


def heading_index(content: str) -> HeadingIndex:
    return HeadingIndex(content)


def locate_chunk(content: str, chunk_text: str, chunk_source: str, previous_start: int,
                 headings: HeadingIndex) -> tuple[int | None, int | None, str]:
    start = content.find(chunk_text, previous_start)
    target = chunk_text
    if start < 0 and chunk_source == "fenced_code":
        lines = chunk_text.split("\n", 2)
        if len(lines) == 3 and lines[2]:
            target = lines[2]
            start = content.find(target, previous_start)
    if start < 0:
        return None, None, ""
    return start, start + len(target), headings.at(start)


@dataclass(frozen=True, slots=True)
class Chunk:
    ord: int
    heading: str
    char_start: int | None
    char_end: int | None
    text: str
    text_sha256: str


def _units(content: str, start: int, end: int) -> Iterator[tuple[int, int]]:
    """Paragraph and fenced-block spans including their original separators."""
    fence = ""
    unit_start = start
    after_blank = False
    last_blank_end = start
    first = _UNIT_FIRST.match(content, start, end)
    for match in chain((first,) if first else (), _UNIT_NEXT.finditer(content, start, end)):
        delimiter = match[3]
        left, right = match.span(2 if delimiter else 1)
        if fence:
            if delimiter == fence:
                yield unit_start, right
                unit_start = right
                fence = ""
            continue
        if after_blank and last_blank_end < left:
            yield unit_start, last_blank_end
            unit_start = last_blank_end
            after_blank = False
        if delimiter:
            if unit_start < left:
                yield unit_start, left
            unit_start = left
            fence = delimiter
            after_blank = False
        else:
            after_blank = True
            last_blank_end = right
    if after_blank and unit_start < last_blank_end < end:
        yield unit_start, last_blank_end
        unit_start = last_blank_end
    if unit_start < end:
        yield unit_start, end


def _pieces(content: str, start: int, end: int) -> Iterator[tuple[int, int]]:
    if end - start <= MAX:
        yield start, end
        return
    piece_start = cursor = start
    for left, right in _units(content, start, end):
        while left < right:
            finish = right
            if finish - left > MAX:
                finish = content.rfind("\n", left, left + MAX)
                finish = finish + 1 if finish >= left else left + MAX
            if cursor > piece_start and finish - piece_start > TARGET:
                yield piece_start, cursor
                # A whole trailing line must start at a true line boundary.
                spare = min(OVERLAP, MAX - (finish - left))
                window = max(piece_start, cursor - spare)
                if window == start or (window > 0 and content[window - 1] == "\n"):
                    candidate = window
                else:
                    newline = content.find("\n", window, cursor)
                    candidate = newline + 1 if newline >= 0 else cursor
                piece_start = candidate if cursor and content[cursor - 1] == "\n" else cursor
            cursor = finish
            left = finish
    if cursor > piece_start:
        yield piece_start, cursor


def chunk_page(content: str, title: str = "") -> list[Chunk]:
    index = heading_index(content)
    spans: list[tuple[int, int, str]] = []
    pending: tuple[int, int, str, str] | None = None
    for i, start in enumerate(index.starts):
        end = index.starts[i + 1] if i + 1 < len(index.starts) else len(content)
        if start == end:
            continue
        if i == 0 and not content[start:end].strip():
            continue
        path, parent = index.paths[i], index.parents[i]
        for left, right in _pieces(content, start, end):
            name = path
            if pending:
                pstart, pend, ppath, pparent = pending
                if pparent == parent and right - pstart <= TARGET:
                    left, name = pstart, ppath
                else:
                    spans.append((pstart, pend, ppath))
                pending = None
            if right - left < TINY and start == left and end == right:
                pending = left, right, name, parent
            else:
                spans.append((left, right, name))
    if pending:
        spans.append(pending[:3])
    chunks: list[Chunk] = []
    for i, (left, right, name) in enumerate(spans):
        text = content[left:right]
        chunks.append(Chunk(i, name, left, right, text, sha256(text)))
    return chunks or [Chunk(0, "", None, None, title, sha256(title))]
