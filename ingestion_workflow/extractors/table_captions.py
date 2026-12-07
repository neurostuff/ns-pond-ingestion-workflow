"""A table's caption from the text just before it, for readers that keep it out of the table."""

from __future__ import annotations

import re
from typing import Callable, List, Optional, Sequence, Tuple

#: A supplementary table's number as its label prints it, digits only: "3", "S3", and a
#: two-letter prefix ("ST4", "SM1") whose second letter is a capital, so "Table states" is no label.
SUPPLEMENT_NUMBER = r"(?:(?-i:S[A-Z])|s)?\d+"
#: The same, also in Roman numerals: "SIII", "IV".
TABLE_NUMBER = r"(?:(?-i:S[A-Z])\s*\d+|S?\s*[\dIVXLC]+)"
#: A paragraph that opens as a table's caption: "Table S3.", "Supplementary Table 2:", "eTable 1",
#: "Table ST4".
CAPTION_START = re.compile(
    r"\s*(?:(?:Supplementa(?:ry|l)|Suppl\.?|Additional|Online)\s+)?e?Table\s*" + TABLE_NUMBER + r"[a-z]?\b",
    re.I)
#: A caption that is only its label.
LABEL_ONLY = re.compile(CAPTION_START.pattern + r"\s*[.:]?\s*", re.I)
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
    return tuple(" ".join(c.split()) for c in _CELL_SPLIT.split(line.strip().strip("|")) if c.strip())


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
        table (a piece cut at a page break) or prose, gives "". Returns ("", None) when the table is not found."""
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
        if "|" in block or "\t" in block or not CAPTION_START.match(paragraph):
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
    if LABEL_ONLY.fullmatch(caption) and _label(found) == _label(caption) and len(found) > len(caption):
        return found
    return caption


def _label(text: str) -> str:
    match = CAPTION_START.match(text)
    return re.sub(r"\W+", "", match.group(0)).lower() if match else ""


__all__ = ["CAPTION_START", "LABEL_ONLY", "SUPPLEMENT_NUMBER", "TABLE_NUMBER", "PrintedText", "caption_before", "captions_from_text",
           "recovered", "table_rows", "wants_caption"]
