"""An article's sections: the spans its headings mark, as labels and as study_schema Sections."""

from __future__ import annotations

import re
from typing import List, Mapping, Optional, Sequence, Tuple

from study_schema.models import paper_parse as pp

__all__ = ["SUPPLEMENT_HEADING", "section_at", "sectionize", "sections"]

#: The heading the supplementary material sits under, after the figure legends.
SUPPLEMENT_HEADING = "Supplementary material"

#: Adapted from pondie's `evidence.retrieval`. Matched against the lowercased
#: heading with numbering and punctuation stripped, in order.
_TOP_LEVEL: List[Tuple[str, str]] = [
    (r"materials?\s+and\s+methods?|methods?\s+and\s+materials?", "methods"),
    (r"^(?:methods?|methodology|experimental\s+procedures?|patients?\s+and\s+methods?|"
     r"subjects?\s+and\s+methods?)$", "methods"),
    (r"^(?:results?|findings?|imaging\s+results|results?\s+and\s+discussion)$", "results"),
    (r"^(?:discussion|conclusions?|limitations?|general\s+discussion|summary)$", "discussion"),
    (r"^(?:abstract|objectives?|background\s+and\s+aims)$", "abstract"),
    (r"^(?:introduction|background)$", "intro"),
    # "Data availability", "Data and code availability statement", "Availability of data
    # and materials": where a paper says its data can be had.
    (r"^(?:(?:data|data\s+and\s+(?:code|materials?|software)|code\s+and\s+data)\s+"
     r"(?:availability|sharing|accessibility)(?:\s+statements?)?|"
     r"availability\s+of\s+(?:data|data\s+and\s+(?:code|materials?)))$", "data_availability"),
    (r"^(?:references?|bibliography|literature\s+cited|acknowledge?ments?|funding|"
     r"conflicts?\s+of\s+interest|competing\s+interests?|author\s+contributions?|"
     r"supplementary\s+(?:material|data|information))$", "back"),
]

#: Headings that name a Methods subsection. Taken only where they are not
#: nested inside another section -- "### Task performance" under Results is
#: still Results.
_METHODS_SUBSECTION = re.compile(
    r"participants?|subjects?|procedures?|acquisition|data\s+analysis|"
    r"statistical\s+analys|image\s+processing|pre-?processing|paradigm|"
    r"stimul|task|apparatus|measures?|instruments?|scanning|imaging\s+(?:parameters|protocol)"
)

_ATX = re.compile(r"^(#{1,6})[ \t]*(.+?)[ \t]*$", re.MULTILINE)
#: A bare line short enough to be a heading. ACE and PDF text has no markup, so
#: only the top-level names count here: a short line in prose or in an inlined
#: table ("Task", "Stimuli") is too easily something else.
_BARE = re.compile(r"^[ \t]*(\S[^\n]{0,58}?)[ \t]*$", re.MULTILINE)


def _canon(heading: str) -> str:
    text = re.sub(r"^(?:[#\d.\s]+|[IVX]+\.\s*)", "", heading).strip(" .:#*_").lower()
    return re.sub(r"\s+", " ", text)


def _top_level(heading: str) -> Optional[str]:
    text = _canon(heading)
    for pattern, label in _TOP_LEVEL:
        if re.search(pattern, text):
            return label
    return None


def sectionize(text: str) -> List[Tuple[int, int, str]]:
    """`(start, end, label)` spans covering the text, in order.

    Markdown headings when the text has them (pubget, Elsevier); otherwise
    bare lines naming a top-level section (ACE, PDF). A heading that names no
    section inherits the one it sits in. Text before the first heading is
    labelled `front`: title, authors, affiliations, abstract.
    """
    marks: List[Tuple[int, str]] = []
    atx = list(_ATX.finditer(text))
    if atx:
        top_depth: Optional[int] = None
        for match in atx:
            depth = len(match.group(1))
            label = _top_level(match.group(2))
            if label:
                top_depth = depth if top_depth is None else min(top_depth, depth)
            elif (top_depth is None or depth <= top_depth) and _METHODS_SUBSECTION.search(
                _canon(match.group(2))
            ):
                label = "methods"
            if label:
                marks.append((match.start(), label))
    else:
        for match in _BARE.finditer(text):
            label = _top_level(match.group(1))
            if label:
                marks.append((match.start(), label))

    if not marks:
        return [(0, len(text), "unknown")]
    spans: List[Tuple[int, int, str]] = []
    if marks[0][0] > 0:
        spans.append((0, marks[0][0], "front"))
    for index, (start, label) in enumerate(marks):
        end = marks[index + 1][0] if index + 1 < len(marks) else len(text)
        spans.append((start, end, label))
    return spans


_SECTIONS = {
    "methods": "methods",
    "results": "results",
    "discussion": "discussion",
    "abstract": "abstract",
    "intro": "introduction",
    "back": "references",
    "data_availability": "data_availability",
}


def sections(text: str, supplements: Sequence[Mapping] = ()):
    """The text's sections as study_schema Sections; None when no heading names one.

    The supplementary material appended to the text under `SUPPLEMENT_HEADING`, whose spans
    `supplements` holds, is one `supplement` section, from its heading to the end, whatever
    headings it holds."""
    cut = len(text)
    if supplements:
        first = min(s["span"][0] for s in supplements)
        at = text.rfind(SUPPLEMENT_HEADING, 0, first)
        cut = text.rfind("\n", 0, at) + 1 if at >= 0 else first
    out = []
    for start, end, label in sectionize(text[:cut]):
        if label == "unknown":
            continue
        out.append(pp.Section(kind=_SECTIONS.get(label, "other"), start_char=start, end_char=end))
    if cut < len(text):
        out.append(pp.Section(kind="supplement", start_char=cut, end_char=len(text)))
    return out or None


def section_at(spans: Optional[Sequence[pp.Section]], start_char: int) -> Optional[pp.Section]:
    """The span of `spans` (`ParsedPaper.sections`) holding `start_char`: the section a span
    of the text, such as a link's occurrence, is in."""
    return next((s for s in spans or () if s.start_char <= start_char < s.end_char), None)
