"""A table's caption from the text just before it, for readers that keep it out of the table."""

from __future__ import annotations

import re
from typing import Callable, List, Optional, Sequence, Tuple

#: A table's label, the one pattern every caption and citation rule derives from: "Table 3",
#: "Table S3", "Table S.3", "Table ST3" and "Table SM1" (a second letter counts only as a capital
#: before digits, so "Table states" is none), "Table IV" and "Table iii" (lower case up to four
#: letters, so "Table civil" is none), "Table 2b"; "Supplementary", "Supplemental", "Supplement",
#: "Suppl.", "Supporting", "Additional", "Online" or "SI Table ..." ("SI-Table" too); "eTable 1";
#: and PLOS's "S1 Table" (also "S1 Table 3").
LABEL = re.compile(
    r"\b(?:(?P<plos>S)(?P<plos_number>\d+)\s+(?P<plos_word>Table)(?:\s*\d+)?"
    r"|(?:(?P<lead>Supplementa(?:ry|l)|Supplement|Suppl\.?|Supporting|Additional|Online|(?-i:SI))"
    r"(?:\s+|(?<=SI)-))?"
    r"(?P<word>e?Table)\s*"
    r"(?P<prefix>(?-i:S[A-Z])(?=\s*\d)|S\.?)?\s*"
    r"(?P<number>\d+|(?-i:[IVXLC]+)|(?-i:[ivxlc]{1,4})(?![a-z]))(?P<suffix>[a-z]?))\b", re.I)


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
        when it opens with a table label ("Table S3 ...", "Table 3 | Title"); prose gives "".
        Rows above that are not the table's own are the table before: this one continues it (a
        piece cut at a page break, or one of a run printed under one caption), and takes the
        label above the run, as "<caption> (continued)", or with the headings printed just above
        this table, as "<caption>: <heading>". Returns ("", None) when the table is not found."""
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
        blocks: List[str] = []
        while i >= 0 and len(blocks) < _RUN_BLOCKS:
            end = i + 1
            while i >= 0 and lines[i].strip():
                i -= 1
            blocks.append("\n".join(lines[i + 1:end]))
            while i >= 0 and not lines[i].strip():
                i -= 1
        if not blocks:
            return "", first
        if _label_paragraph(blocks[0]):
            return _label_paragraph(blocks[0]), first
        if not _ROW_LINE.search(blocks[0]):
            numbered = _numbered_caption(blocks[:1 + _MARGIN_RUN])[:MAX_CAPTION]
            if numbered or not _heading(blocks[0]):
                return numbered, first
        return _run_caption(blocks, {c for r in every for c in r},
                            max(len(r) for r in every)), first


#: A line opened by its margin number ("59 Supplementary Table 1. ...").
_MARGIN_NUMBER = re.compile(r"^(\d{1,4})\s+(?=\S)")
#: How many paragraphs a caption cut at its margin numbers may run to, after its first.
_MARGIN_RUN = 8
_SENTENCE_END = re.compile(r"[.!?]$")


#: How many paragraphs above a table its caption is looked for in, past a run of tables.
_RUN_BLOCKS = 40
#: A heading printed over a table without a label: one short line, not a sentence, not a row.
_HEADINGS = 3
_HEADING_CHARS = 150
_NUMBER = re.compile(r"-?\d+(?:\.\d+)?")
#: A table's note, printed under the table above rather than over the next: "Note:", "Abbreviations: ...",
#: "* p < 0.05", "a Corrected for ...", "#single streamlines only ...", a threshold ("p<.05 FWE-corrected at the
#: cluster level"). An abbreviation list is one too (`_ABBREVIATIONS`).
_NOTE = re.compile(r"^\W{0,2}(?:notes?|abbreviations?|sources?|key|legend)\b|^[*\u2020\u2021\u00a7\u00b6]|^#\w"
                   r"|^(?-i:\(?[a-z]\)?)\s|^\(?p\s*[<\u2264=]", re.I)
#: An abbreviation's definition, in capitals: "MNI (Montreal ...)", "SDM-z (...)", "TR, repetition time", "Y=Yes". A list of two or more is a
#: note ("Y=Yes; N=No; U=Unclear"); one alone may be a heading ("Y = Default Mode Network Within-Network RSFC").
_ABBREVIATION = re.compile(r"(?:^|[;,]\s*)(?-i:[A-Z][A-Z0-9]*(?:-[A-Za-z0-9]+)?)\s*(?:\([^)]*\)|[,=]\s*\S)")
#: Page furniture between the pieces of a table cut at page breaks: "Continued on next page", "(Continued)",
#: page numbers ("553", "557; 559; 561"). Passed over, as the rows of the piece above are.
_FURNITURE = re.compile(r"(?i)\bcontinued\b|\bon next page\b|[\d\W_]")


#: A list-of-tables line, its title dotted out to a page number: "Table 2.1. Title ......26".
_CONTENTS_LINE = re.compile(r"\.{4,}\s*\d+")


def _label_paragraph(block: str) -> str:
    """`block` as a caption when it opens with a table label, cut where a header row run into
    it begins ("Table S7. Title Size (mm3) | MNI ..."); a "|" right after the label is
    Nature's ("Supplementary Table 8 | Title"), and one before it a row's edge. "" otherwise,
    and for a line of a thesis's list of tables."""
    paragraph = " ".join(block.split()).lstrip("| ")
    match = LABEL_LINE.match(paragraph)
    if not match or _CONTENTS_LINE.search(paragraph):
        return ""
    rest = paragraph[match.end():]
    lead = re.match(r"\s*\|", rest)
    keep = lead.end() if lead else 0
    return (paragraph[:match.end()] + rest[:keep] + rest[keep:].split("|")[0]).strip()[:MAX_CAPTION]


def _heading(block: str) -> bool:
    text = block.strip()
    return ("\n" not in text and len(text) <= _HEADING_CHARS and not re.search(r"[.;]$", text)
            and len(_NUMBER.findall(text)) <= 2 and "\u00a9" not in text)  # not a © page footer


def _run_caption(blocks: Sequence[str], own: set, width: int) -> str:
    """The caption of a table printed after rows (`blocks` are the paragraphs above it,
    nearest first): the label above the run, past the table's own header rows printed apart
    from it, other tables' rows and short headings. A table under another table's rows of
    its own width (`width` cells) continues it, its caption marked so ("<caption>
    (continued)"), or named by the headings just above it ("<caption>: <heading>"); rows of
    another width anywhere in the run make it a table of its own, which no label names. ""
    when that, a note, prose or nothing labels the run."""
    headings: List[str] = []
    continued = closed = noted = False
    for block in blocks:
        if _ROW_LINE.search(block) and not _label_paragraph(block):
            if noted and not (headings or continued):
                return ""  # a note between this table and the rows above: the table above ends there
            cells = [c for line in block.split("\n") for c in _line_cells(line)]
            if sum(c in own for c in cells) * 2 < len(cells):
                if max(len(_line_cells(line)) for line in block.split("\n")) != width:
                    return ""
                continued = True
            continue
        if not _FURNITURE.sub("", block):
            # "(continued on next page)": a piece of the table above, whatever its header repeats.
            continued = continued or bool(re.search(r"(?i)continued", block))
            continue
        found = _label_paragraph(block)
        if found:
            if headings:
                return f"{found}: {'; '.join(reversed(headings))}"[:MAX_CAPTION]
            return f"{found} (continued)" if continued else found
        note = _NOTE.match(block.strip()) or len(_ABBREVIATION.findall(block.strip())) >= 2
        if note and _heading(block):
            # A one-line note: this table's own, under its label, or the table above's. Either way this
            # table's own headings, printed below it, end here.
            noted = closed = True
            continue
        if not _heading(block) or note:
            return ""
        if not continued and not closed and len(headings) < _HEADINGS:
            headings.append(" ".join(block.split()))
    return ""


def _numbered_caption(blocks: Sequence[str]) -> str:
    """The caption of a line-numbered document, where each caption line is its own paragraph
    opened by its margin number: `blocks` are the paragraphs above the table, nearest first.
    The caption is a run of them whose numbers count up to the table, the first opening as a
    caption once its number is off; "" when there is none."""
    numbers = []
    for block in blocks:
        match = _MARGIN_NUMBER.match(block)
        if not match or "\n" in block.strip():
            break
        numbers.append(int(match.group(1)))
        if len(numbers) > 1 and numbers[-1] != numbers[-2] - 1:
            break
        own = block[match.end():]
        if CAPTION_START.match(own):
            run = [b[_MARGIN_NUMBER.match(b).end():].strip() for b in reversed(blocks[:len(numbers)])]
            # A line that ends a sentence ends the caption: what follows it is prose.
            if any(_SENTENCE_END.search(line) for line in run[:-1]):
                return ""
            return " ".join(" ".join(run).split())
    return ""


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
        markup = html()
        found, line = printed.caption_before(markup, cursor)
        if line is not None:
            cursor = line + 1
        if found and found in own[:n] and not found.endswith("(continued)") and _width(markup) == _width(tables[own[:n].index(found)][1]()):
            # The caption of a table above as wide, printed over its first piece: this is a later piece.
            found = f"{found} (continued)"
        out.append(recovered(own[n], found or title_row(markup), own[:n] + own[n + 1:]))
    return out


def _width(html: str) -> int:
    return max((len(row) for row in table_rows(html)), default=0)


def title_row(html: str) -> str:
    """The caption a table prints as its own first row, one cell that opens as a caption
    ("Supplementary Table 3. Brain regions ..."); "" when it has none."""
    first = next((row for row in table_rows(html) if row), ())
    if len(first) == 1 and CAPTION_START.match(first[0]):
        return first[0][:MAX_CAPTION]
    return ""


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
    "CAPTION_START", "LABEL", "LABEL_LINE", "LABEL_ONLY", "MAX_CAPTION", "PrintedText", "caption_before",
    "captions_from_text", "label_parts", "recovered", "table_rows", "title_row", "wants_caption",
]
