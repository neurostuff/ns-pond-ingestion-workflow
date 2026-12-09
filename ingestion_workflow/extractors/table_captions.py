"""A table's caption from the text just before it, for readers that keep it out of the table."""

from __future__ import annotations

import re
from typing import Callable, List, Optional, Sequence, Tuple

#: A table's label, the one pattern every caption and citation rule derives from: "Table 3",
#: "Table S3", "Table S.3", "Table ST3" and "Table SM1" (a second letter counts only as a capital
#: before digits, so "Table states" is none), "Table IV" and "Table iii" (lower case up to four
#: letters, so "Table civil" is none), "Table 2b"; "Supplementary", "Supplemental", "Suppl.",
#: "Supporting", "Additional", "Online" or "SI Table ..."; "eTable 1"; and PLOS's "S1 Table"
#: (also "S1 Table 3").
#: Its parts, which `services.table_citations` builds its citations of several tables from.
LABEL_LEAD = r"Supplementa(?:ry|l)|Suppl\.?|Supporting|Additional|Online|(?-i:SI)"
LABEL_PREFIX = r"(?-i:S[A-Z])(?=\s*\d)|S\.?"
LABEL_NUMBER = r"\d+|(?-i:[IVXLC]+)|(?-i:[ivxlc]{1,4})(?![a-z])"
LABEL = re.compile(
    r"\b(?:(?P<plos>S)(?P<plos_number>\d+)\s+(?P<plos_word>Table)(?:\s*\d+)?"
    rf"|(?:(?P<lead>{LABEL_LEAD})\s+)?"
    r"(?P<word>e?Table)\s*"
    rf"(?P<prefix>{LABEL_PREFIX})?\s*"
    rf"(?P<number>{LABEL_NUMBER})(?P<suffix>[a-z]?))\b", re.I)


def label_parts(match: re.Match) -> Tuple[str, str, str]:
    """A `LABEL` match's (word, prefix, number with suffix): ("Table", "ST", "4"), ("eTable",
    "", "1"), and PLOS's "S1 Table" as ("Table", "S", "1")."""
    if match["plos"]:
        return match["plos_word"], "S", match["plos_number"]
    return match["word"], (match["prefix"] or "").rstrip("."), match["number"] + match["suffix"]


#: A paragraph that opens with a label.
LABEL_LINE = re.compile(r"\W*" + LABEL.pattern, re.I)
#: A paragraph that opens as a caption: the label, then "." or ":", a dash, a capitalised title,
#: or nothing. "Table S1 for more information." and "Table 2) found in" cite a table.
CAPTION_START = re.compile(
    LABEL_LINE.pattern + r"(?=\s*[.:\uff1a\u2013\u2014-]|\s*$|\s+(?-i:[A-Z\[(]))", re.I)
#: A caption that is only its label: "Table S6", "Supplementary Table 2.".
LABEL_ONLY = re.compile(LABEL_LINE.pattern + r"\s*[.:]?\s*", re.I)
_CELL_SPLIT = re.compile(r"\s*[|\t]\s*")
_ROW_LINE = re.compile(r"[|\t]")
#: How far a caption may run: the length `ace_extractor` keeps.
MAX_CAPTION = 1200


def table_rows(html: str) -> List[Tuple[str, ...]]:
    """Each row of a table's HTML as its non-empty cells, whitespace collapsed."""
    import lxml.html

    try:
        root = lxml.html.fromstring(html)
    except (ValueError, lxml.etree.ParserError):
        return []
    rows = []
    for row in root.iter("tr"):
        cells = tuple(" ".join(c.text_content().split()) for c in row if c.tag in ("td", "th"))
        rows.append(tuple(c for c in cells if c))
    return rows


def _line_cells(line: str) -> Tuple[str, ...]:
    """A text line read as a table row: its cells, split at "|" or tabs, empty ones dropped."""
    cells = _CELL_SPLIT.split(line.strip().strip("|"))
    return tuple(" ".join(c.split()) for c in cells if c.strip())


class PrintedText:
    """A text that prints tables as rows of cells ("|" or tab separated), split once."""

    def __init__(self, text: str) -> None:
        self.lines = text.split("\n")
        self.cells = [_line_cells(line) for line in self.lines]

    def caption_before(self, html: str, start: int = 0) -> Tuple[str, Optional[int]]:
        """The caption printed just before the table `html`, and the line its first data row
        is on (search the next table from there).

        The table is found by its first data rows of two or more cells, each matched to a line
        from `start` on. Above it, past its own header lines, the paragraph before is the caption
        when it opens with a table label ("Table S3 ..."); anything else, the end of another
        table (a piece cut at a page break) or prose, gives "". Returns ("", None) when the table
        is not found."""
        every = [r for r in table_rows(html) if r]
        rows = [r for r in every if len(r) >= 2]
        if not rows:
            return "", None
        # Found by its data rows: a header ("Brain region | Side | x | y | z") repeats from
        # one table to the next, and would find the table before.
        data = [r for r in rows if any(ch.isdigit() for ch in "".join(r))]
        own, head = set(every), set((data or rows)[:3])
        first = next((i for i in range(start, len(self.lines)) if self.cells[i] in head), None)
        if first is None:
            return "", None
        lines = self.lines
        # Up past the table: the block of row lines it is printed in (a Markdown header
        # need not split as its HTML rows do), then blank lines and its own lone-cell rows.
        i = first - 1
        while i >= 0 and lines[i].strip() and (_ROW_LINE.search(lines[i]) or self.cells[i] in own):
            i -= 1
        while i >= 0 and (not lines[i].strip() or self.cells[i] in own):
            i -= 1
        end = i + 1
        while i >= 0 and lines[i].strip():
            i -= 1
        block = "\n".join(lines[i + 1:end])
        paragraph = " ".join(block.split())
        if "|" in block or "\t" in block or not LABEL_LINE.match(paragraph):
            return "", first
        return paragraph[:MAX_CAPTION], first


def caption_before(text: str, html: str, start: int = 0) -> Tuple[str, Optional[int]]:
    """`PrintedText(text).caption_before(html, start)`, for one table."""
    return PrintedText(text).caption_before(html, start)


def wants_caption(caption: str) -> bool:
    """Whether a caption is missing: empty, or a label alone."""
    return not (caption or "").strip() or bool(LABEL_ONLY.fullmatch(caption))


def captions_from_text(text: str, tables: Sequence[Tuple[str, Callable[[], str]]]) -> List[str]:
    """Each of a file's tables' caption, given as (caption, a reader of its html) in reading
    order, with the one `text` prints just before its rows in place of an empty one or a
    label alone (`recovered`). Only those tables' html is read."""
    own = [caption or "" for caption, _ in tables]
    if not any(map(wants_caption, own)):
        return own
    printed = PrintedText(text)
    out, cursor = [], 0
    for n, (caption, html) in enumerate(tables):
        if not wants_caption(own[n]):
            out.append(own[n])
            continue
        found, line = printed.caption_before(html(), cursor)
        if line is not None:
            cursor = line + 1
        out.append(recovered(own[n], found, own[:n] + own[n + 1:]))
    return out


def recovered(caption: str, found: str, others: Sequence[str] = ()) -> str:
    """`caption`, or `found` in its place when `caption` is empty or only the label `found`
    opens with, and no other table of the same file already has `found` (a caption whose
    table the reader missed sits just before the next table's rows)."""
    if not found or found in others:
        return caption
    if not caption.strip():
        return found
    if (LABEL_ONLY.fullmatch(caption) and _label(found) == _label(caption)
            and len(found) > len(caption)):
        return found
    return caption


def _label(text: str) -> str:
    match = LABEL_LINE.match(text)
    return re.sub(r"\W+", "", match.group(0)).lower() if match else ""


__all__ = [
    "CAPTION_START", "LABEL", "LABEL_LEAD", "LABEL_LINE", "LABEL_NUMBER", "LABEL_ONLY",
    "LABEL_PREFIX", "PrintedText", "caption_before", "captions_from_text", "label_parts",
    "recovered", "table_rows", "wants_caption",
]
