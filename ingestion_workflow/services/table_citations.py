"""The sentences of an article that cite each of its tables, as offsets into its extracted text.

What the text says of a table tells a design the table cannot: "Table 2 lists the regions
whose connectivity with the left amygdala seed ..." against a table whose "Frontal lobe" and
"Right" banners are only its layout. The table extractor and its audit see the table, its
caption and its footer; this is what they can be given beside them.

A citation is found two ways:

- **by its link.** JATS marks a table citation `<xref ref-type="table" rid=...>` and Elsevier
  `<ce:cross-ref refid=...>`, each naming the table's id. They are placed in the text as the
  references stage places a bibliography citation (`citations.jats_spans`, `elsevier_spans`:
  sentinels around the element, the extractor's text builder re-run). A publisher page's
  `<a href="#tbl2">` is placed by its own text and the words before it (`citations.place_link`).
- **by its label.** For a text with no markup (a PDF's, a supplement's tables) or a citation the
  markup does not link ("Tables 2–4" links only its ends), the table's label ("Table 2",
  "Table S3", "eTable 1") matched in the main text: lists and ranges included, the table's own
  caption and the text's printed table rows left out.

Each table's citations are the sentences holding one, with each marker's span and the ways it
was found (`found_by`: `xref`, `link`, `label`). A sentence the text prints a table inside
(Elsevier's text puts the table where it is cited) carries its part before or after the table
(`begun`, `continued`).
"""

from __future__ import annotations

import re
from bisect import bisect_right
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

from lxml import etree

from ingestion_workflow.extractors.table_captions import (
    CAPTION_START,
    LABEL,
    LABEL_LINE,
    LABEL_ONLY,
    label_parts,
)
from ingestion_workflow.extractors.utils import sanitize_table_id

#: A table, as citations are told it: (supplementary, number). "Table 2" and "Table 2b" are
#: (False, "2"); "Table S3", "Supplementary Table 3", "eTable 3" and "S3 Table" are (True, "3").
Key = Tuple[bool, str]

#: Longest a stored sentence's text is; its offsets are kept whole.
MAX_SENTENCE = 1500
#: Most tables a range may stand for: "Tables 1–3" is three, a "Table 2-100" is no range.
MAX_RANGE = 20

_ROMAN = {"i": 1, "v": 5, "x": 10, "l": 50, "c": 100}
_ITEM = (r"(?:(?-i:S[A-Z])(?=\s*\d)|S\.?)?\s*"
         r"(?:\d+|(?-i:[IVXLC]+)(?![A-Za-z])|(?-i:[ivxlc]{1,4})(?![a-z]))(?-i:[a-z])?(?![\w])")
_SEP = r"\s*(?:,|;|&|\band\b|\bor\b|\bto\b|\bthrough\b|[-–—/])\s*"
#: A citation of one or more tables: "Table 2", "Tables 2 and 3", "Tables 1–3", "Table S2",
#: "Supplementary Tables 1, 4", "eTable 1", "Tab. 2". PLOS's "S1 Table" is `_PLOS`.
MENTION = re.compile(
    r"\b(?:(?P<lead>(?:Supplementa(?:ry|l)|Supporting)\s+(?:Information|Materials?|Data|Files?)\s*[,:]?"
    r"|Supplementa(?:ry|l)|Supp?l?\.?|Supporting|Additional|Online|(?-i:SI))\s+)?"
    r"(?P<word>e?Tables?|Tabs?\.)\s*"
    rf"(?P<items>{_ITEM}(?:{_SEP}{_ITEM})*)", re.I)
_PLOS = re.compile(r"\bS(?P<number>\d+)\s+Tables?\b")
_ITEM_PARTS = re.compile(
    r"(?P<sep>" + _SEP + r")?(?P<prefix>(?-i:S[A-Z])(?=\s*\d)|S\.?)?\s*"
    r"(?P<number>\d+|[IVXLC]+|[ivxlc]{1,4})(?P<suffix>[a-z])?", re.I)
_RANGE = re.compile(r"[-–—]|\bto\b|\bthrough\b", re.I)
#: A target id that names a table: "tbl1", "T2", "Tab3", "table-1", "jnr24723-tbl-0002".
_TABLE_ID = re.compile(r"(?:^|[-_.:])(?:t|tab|tbl|table)[-_]?0*(\d+)$", re.I)
_CE = "http://www.elsevier.com/xml/common/dtd"
#: Words a link cites a table by: a number ("2", "1–3", "Table 2") or a roman one ("II").
_NUMBERED = re.compile(r"\d|\b(?-i:[IVXLC]+)\b")
#: What `supplements.append` puts before a supplement table's caption.
_SUPPLEMENT_FILE = re.compile(r"^Supplementary file \d+ \([^)]*\)\s*:?\s*", re.I)
#: A caption for many tables at once ("Tables S8-S36: ..."): no one table's label.
_RANGE_LABEL = re.compile(r"\W*(?:\w+\s+)?e?Tables\b", re.I)


def _arabic(number: str) -> str:
    """"IV" -> "4"; digits as they are, without leading zeros."""
    if number.isdigit():
        return str(int(number))
    if any(c not in _ROMAN for c in number.lower()):
        return number.lower()
    values = [_ROMAN[c] for c in number.lower()]
    total = sum(-v if i + 1 < len(values) and v < values[i + 1] else v
                for i, v in enumerate(values))
    return str(total)


@dataclass
class Mention:
    """A citation of tables in the text: its span and the tables it names."""

    start: int
    end: int
    keys: List[Key]


def mentions(text: str, start: int = 0, end: Optional[int] = None) -> List[Mention]:
    """Every table citation in `text[start:end]`, with the tables it names, ranges spelt out."""
    end = len(text) if end is None else end
    out = []
    for m in MENTION.finditer(text, start, end):
        lead_supplement = bool(m["lead"]) or m["word"][0] in "eE"
        keys: List[Key] = []
        previous: Optional[Key] = None
        for item in _ITEM_PARTS.finditer(m["items"]):
            supplementary = lead_supplement or bool((item["prefix"] or "").strip())
            if previous is not None and previous[0] and not item["prefix"]:
                supplementary = True  # "Tables S1–3"
            key = (supplementary, _arabic(item["number"]))
            if (previous is not None and item["sep"] and _RANGE.search(item["sep"])
                    and key[0] == previous[0] and previous[1].isdigit()):
                a, b = int(previous[1]), int(key[1])
                if 0 < b - a <= MAX_RANGE:
                    keys.extend((key[0], str(n)) for n in range(a + 1, b))
            keys.append(key)
            previous = key
        out.append(Mention(m.start(), m.end(), list(dict.fromkeys(keys))))
    for m in _PLOS.finditer(text, start, end):
        out.append(Mention(m.start(), m.end(), [(True, _arabic(m["number"]))]))
    return sorted(out, key=lambda x: x.start)


def label_key(label: Optional[str], supplementary: bool = False) -> Optional[Key]:
    """The table a label names, `supplementary` when the table is a supplement's: a supplement's
    "Table 3" is the paper's S3 only when its file numbers it so (`supplements.table_label`
    decides that), so it is given here already as "Table S3"."""
    m = LABEL.search(label or "")
    if not m:
        return None
    word, prefix, _ = label_parts(m)
    number = m["plos_number"] if m["plos"] else m["number"]
    return (bool(prefix) or bool(m["lead"]) or bool(m["plos"]) or word[0] in "eE" or supplementary,
            _arabic(number))


def table_key(table: dict) -> Optional[Key]:
    """How the paper cites a table, from its extraction: a supplement's `table_label`; a main
    table's caption when it opens with its label, else the label its reader kept (ACE), else
    its number."""
    metadata = table.get("metadata") or {}
    caption = " ".join((table.get("caption") or "").split())
    if "supplement" in metadata:
        # else the label its caption opens with, after the file it came from: a supplement's
        # "Table 2" is the paper's S2 whichever files number their tables
        own = _SUPPLEMENT_FILE.sub("", caption)
        return (label_key(metadata.get("table_label"), supplementary=True)
                or (label_key(LABEL_LINE.match(own).group(0), supplementary=True)
                    if LABEL_LINE.match(own) and not _RANGE_LABEL.match(own) else None))
    if LABEL_LINE.match(caption):
        return label_key(LABEL_LINE.match(caption).group(0))
    if metadata.get("label") and label_key(str(metadata["label"])):
        return label_key(str(metadata["label"]))
    number = table.get("table_number")
    if number not in (None, "", "None"):
        return (False, _arabic(str(number))) if str(number).isdigit() else None
    return None


def printed_label(key: Optional[Key]) -> Optional[str]:
    if key is None:
        return None
    return f"Table S{key[1]}" if key[0] else f"Table {key[1]}"


# ------------------------------------------------------------------- the result
@dataclass
class Found:
    """Each table's markers, by table id: (start, end, method)."""

    tables: Dict[str, List[Tuple[int, int, str]]] = field(default_factory=dict)
    notes: Dict[str, int] = field(default_factory=dict)

    def add(self, table_ids: Iterable[str], start: int, end: int, method: str) -> None:
        for table_id in table_ids:
            self.tables.setdefault(table_id, []).append((start, end, method))

    def count(self, note: str, n: int = 1) -> None:
        self.notes[note] = self.notes.get(note, 0) + n


class _Sentences:
    """The sentence a marker is in. Not `citations.Sentences.of`'s rule, which gives a marker
    just after a full stop to the sentence before it: a bibliography marker ("cortex.[3]") is,
    a table's label line after its footer ("... cluster size.\nTable 3") is not."""

    def __init__(self, text: str):
        from ingestion_workflow.services.citations import Sentences

        self.near = Sentences(text)
        self.spans = self.near.spans
        self.starts = self.near.starts

    def of(self, pos: int) -> Optional[Tuple[int, int]]:
        k = bisect_right(self.starts, pos) - 1
        if k >= 0 and pos < self.spans[k][1]:
            return self.spans[k]
        return self.near.of(pos)  # a marker in no sentence (zero width, between two)


def _spanned(text: str, a: int, b: int) -> dict:
    piece = text[a:b]
    return {"start_char": a, "end_char": b, "text": piece[:MAX_SENTENCE],
            **({"truncated": True} if len(piece) > MAX_SENTENCE else {})}


#: How far past a sentence a table printed inside it may run.
MAX_TABLE_CHARS = 50_000


def _continued(text: str, sentences: "_Sentences", end: int) -> Optional[Tuple[int, int]]:
    """The rest of a sentence a table was printed inside: Elsevier's text prints a table where
    it is cited, so "... as in Table 1" ends its line, the table follows (its label line first),
    and the sentence goes on in the paragraph after it ("provides a comparison of ..."). That
    paragraph's first sentence, when it opens in lower case; None for a sentence that is whole."""
    if text[end:end + 1] != "\n" or re.search(r"[.!?:;]\W*$", text[max(0, end - 3):end]):
        return None
    line_end = text.find("\n", end + 1)
    if not LABEL_LINE.match(text[end + 1:line_end if line_end >= 0 else len(text)].strip()):
        return None
    gap = text.find("\n\n", end, end + MAX_TABLE_CHARS)
    if gap < 0:
        return None
    start = gap + 2
    while start < len(text) and text[start].isspace():
        start += 1
    if start >= len(text) or not text[start].islower():
        return None
    span = sentences.of(start)
    return (start, span[1]) if span is not None and span[0] == start else None


def _begun(text: str, sentences: "_Sentences", start: int, end: int) -> Optional[Tuple[int, int]]:
    """Where a sentence that is only a label ("Table 1") began: Elsevier's text can break the
    line before a cited table's label ("... are shown in\nTable 1\n<the table>"). The sentence
    on the line before, when it does not end as a sentence ends; None otherwise."""
    if not LABEL_ONLY.fullmatch(text[start:end].strip()) or text[start - 1:start] != "\n":
        return None
    k = bisect_right(sentences.starts, start) - 1
    if k < 1 or sentences.spans[k][0] != start:
        return None
    a, b = sentences.spans[k - 1]
    if (text[b:start].strip() or _row_line(text, a)
            or re.search(r"[.!?:;]\W*$", text[max(a, b - 3):b])):
        return None
    return a, b


def _payload(text: str, tables: Sequence[dict], found: Found) -> Dict[str, dict]:
    """{table_id: {"label", "citations"}}: each table's citing sentences in text order, each with
    its markers; a sentence whose markers were found both ways keeps each."""
    sentences = _Sentences(text)
    out = {}
    for table in tables:
        table_id = table["table_id"]
        key = table_key(table)
        by_sentence: Dict[Tuple[int, int], List[dict]] = {}
        for s, e, method in sorted(set(found.tables.get(table_id, []))):
            span = sentences.of(s)
            if span is None:
                found.count("markers_outside_a_sentence")
                continue
            markers = by_sentence.setdefault(span, [])
            same = next((m for m in markers if m["start_char"] == s and m["end_char"] == e), None)
            if same is None:
                markers.append({"start_char": s, "end_char": e, "found_by": [method]})
            elif method not in same["found_by"]:
                same["found_by"].append(method)
        citations = []
        for (a, b), markers in sorted(by_sentence.items()):
            citation = {**_spanned(text, a, b), "markers": markers}
            start = _begun(text, sentences, a, b)
            if start is not None:
                citation["begun"] = _spanned(text, *start)
            rest = _continued(text, sentences, b)
            if rest is not None:
                citation["continued"] = _spanned(text, *rest)
            citations.append(citation)
        out[table_id] = {"label": printed_label(key), "citations": citations}
    return out


# ------------------------------------------------------------------- by label
def _row_line(text: str, pos: int) -> bool:
    """Whether `pos` is on a line the text prints a table row on: "| a | b |" or tab separated."""
    line_start = text.rfind("\n", 0, pos) + 1
    line_end = text.find("\n", pos)
    line = text[line_start:line_end if line_end >= 0 else len(text)]
    return line.lstrip().startswith("|") or "\t" in line.strip()


def opens_caption(text: str, sentence: Tuple[int, int], start: int) -> Optional[Key]:
    """The table whose caption `sentence` is, when the label at `start` opens it as a caption
    opens: "Table 2. Regions ...", "Table 2" alone, "TABLE 2 Regions ...". None for a sentence
    that cites ("Table 2 lists the regions"), one the label is inside, and one that does not
    open its line: Elsevier's text prints a table where it is cited, so "... as in Table 1"
    can end a line with the table after it."""
    a, b = sentence
    if re.search(r"[^\W_]", text[text.rfind("\n", 0, a) + 1:start]):
        return None
    m = CAPTION_START.match(" ".join(text[start:b].split()))
    return label_key(m.group(0)) if m else None


def by_label(text: str, tables: Sequence[dict], found: Found, end: Optional[int] = None) -> None:
    """Each labelled table's citations by its label in `text[:end]` (the main text, before any
    supplement), but in its own caption or the text's printed rows."""
    by_key: Dict[Key, List[str]] = {}
    for table in tables:
        key = table_key(table)
        if key is None:
            found.count("tables_without_label")
        else:
            by_key.setdefault(key, []).append(table["table_id"])
    if not by_key:
        return
    sentences = _Sentences(text)
    for mention in mentions(text, 0, end):
        if _row_line(text, mention.start):
            continue
        span = sentences.of(mention.start)
        if span is None:
            continue
        caption = opens_caption(text, span, mention.start)
        for key in mention.keys:
            if key != caption:
                found.add(by_key.get(key, []), mention.start, mention.end, "label")


# -------------------------------------------------------------------- by link
class _Ids:
    """A table's extraction id from the id its markup gives it (an extractor names a table by
    `sanitize_table_id` of that id), else from the label the markup prints for it."""

    def __init__(self, tables: Sequence[dict], labels: Dict[str, Optional[str]]):
        self.ids = {t["table_id"] for t in tables}
        self.by_key: Dict[Key, List[str]] = {}
        for t in tables:
            if "supplement" not in (t.get("metadata") or {}):
                key = table_key(t)
                if key is not None:
                    self.by_key.setdefault(key, []).append(t["table_id"])
        self.labels = labels  # markup id -> its printed label

    def of(self, rid: str) -> List[str]:
        own = sanitize_table_id(rid, None, 0)
        if own in self.ids:
            return [own]
        key = label_key(self.labels.get(rid))
        return list(self.by_key.get(key, [])) if key else []


def _xml_links(found: Found, links: List[Tuple[object, List[str]]],
               spans: Dict[int, Tuple[int, int]]) -> None:
    for i, (_, table_ids) in enumerate(links):
        if i not in spans:
            found.count("links_not_in_text")
            continue
        s, e = spans[i]
        found.add(table_ids, s, e, "xref")


def jats_links(xml_path: Path, text: str, tables: Sequence[dict], found: Found) -> None:
    from ingestion_workflow.extractors.pubget_extractor import read_article
    from ingestion_workflow.services.citations import jats_spans

    tree = read_article(xml_path)[0]  # as the extraction read it
    root = tree.getroot()
    wraps = {w.get("id"): " ".join("".join(w.findtext("label") or "").split())
             for w in root.iter("table-wrap") if w.get("id")}
    ids = _Ids(tables, wraps)
    links = []
    for x in root.iter("xref"):
        rids = (x.get("rid") or "").split()
        if not (x.get("ref-type") == "table" or (rids and all(r in wraps for r in rids))):
            continue
        targets = list(dict.fromkeys(t for r in rids for t in ids.of(r)))
        if not targets:
            found.count("links_to_no_table")
            continue
        links.append((x, targets))
    if links:
        spans = jats_spans(tree, xml_path, [x for x, _ in links], text, found.notes)
        _xml_links(found, links, spans)


def elsevier_links(xml_path: Path, text: str, tables: Sequence[dict], found: Found) -> None:
    from ingestion_workflow.services.citations import elsevier_spans

    root = etree.fromstring(xml_path.read_bytes())
    q = lambda tag: f"{{{_CE}}}{tag}"  # noqa: E731
    labels = {t.get("id"): " ".join((t.findtext(q("label")) or "").split())
              for t in root.iter(q("table")) if t.get("id")}
    ids = _Ids(tables, labels)
    links = []
    for x in root.iter(q("cross-ref"), q("cross-refs")):
        rids = (x.get("refid") or "").split()
        if not rids or not all(r in labels or _TABLE_ID.search(r) for r in rids):
            continue
        targets = list(dict.fromkeys(t for r in rids for t in ids.of(r)))
        if not targets:
            found.count("links_to_no_table")
            continue
        links.append((x, targets))
    if links:
        spans = elsevier_spans(root, [x for x, _ in links], text, found.notes)
        _xml_links(found, links, spans)


def _holds_table(el) -> bool:
    return el is not None and (el.tag == "table" or el.find(".//table") is not None)


def _target_label(el) -> Optional[str]:
    """The label a link's target prints: its own text's opening label, or its parents' (an
    empty anchor inside the table's wrapper), up to three levels."""
    for _ in range(4):
        if el is None:
            return None
        m = LABEL_LINE.match(" ".join(" ".join(el.itertext()).split())[:300])
        if m:
            return m.group(0)
        el = el.getparent()
    return None


def html_links(html_path: Path, text: str, tables: Sequence[dict], found: Found) -> None:
    """A page's links to its tables, placed by their own text and the words before them. The
    tables a link names are what its words cite ("Tables 1–3" for a link "1–3" after
    "Tables"), else what its target prints, else its target id's number."""
    from ingestion_workflow.services.citations import (
        _Letters,
        _link_targets,
        _spaced,
        elements_by_id,
        letters_span,
        page_root,
        place_link,
    )
    from ingestion_workflow.services.citations import text_before as raw_before

    root = page_root(html_path)
    if root is None:
        return
    by_id = elements_by_id(root)
    ids = _Ids(tables, {})
    letters = _Letters(text)
    cursor = 0
    for a in root.iter("a"):
        targets = [t for t in _link_targets(a)
                   if _TABLE_ID.search(t) or _holds_table(by_id.get(t))]
        if not targets:
            continue
        raw = " ".join(raw_before(a).split())
        before = re.sub(r"\s+", "", raw)
        words = _spaced(a)
        if not _NUMBERED.search(words):
            continue  # the page's furniture ("Open in viewer", "View inline"), not a citation
        marker = re.sub(r"\s+", "", words)
        # what the link's words cite, read with the words before them: "Table <a>2</a>"
        context = raw[-16:] + ("" if raw.endswith(("(", "[")) else " ") + words
        cited = [m for m in mentions(context) if m.end > len(context) - len(words)]
        keys = cited[-1].keys if cited else []
        if not keys:
            label = _target_label(by_id.get(targets[0]))
            key = label_key(label) if label else None
            m = _TABLE_ID.search(targets[0])
            if key is None and m and m.group(1):
                key = (False, str(int(m.group(1))))
            keys = [key] if key else []
        table_ids = list(dict.fromkeys(t for k in keys for t in ids.by_key.get(k, [])))
        if not table_ids:
            found.count("links_to_no_table")
            continue
        placed = place_link(letters, before, marker, cursor)
        if placed is None:
            found.count("links_not_in_text")
            continue
        start, _ = placed
        cursor = start
        s, e = letters_span(letters, text, start, marker)
        found.add(table_ids, s, e, "link")


# ------------------------------------------------------------------- dispatch
def find(source: str, download, text: str, tables: Sequence[dict],
         supplements: Sequence[dict] = ()) -> Tuple[Dict[str, dict], Dict[str, int]]:
    """Each table's citing sentences in `text`, the text the extraction kept, and counts worth
    reporting. `download` is the DownloadResult the extraction read (None for none): its markup
    links main tables to their citations. Every labelled table is then matched by its label in
    the main text, the text before the first of `supplements` (the extraction's appended files)."""
    from ingestion_workflow.services.citations import JATS_SOURCES, main_file

    found = Found()
    main = [t for t in tables if "supplement" not in (t.get("metadata") or {})]
    f = main_file(source, download) if download is not None else None
    if f is not None and Path(f.file_path).exists() and main:
        path = Path(f.file_path)
        if source in JATS_SOURCES:
            jats_links(path, text, main, found)
        elif source == "elsevier":
            elsevier_links(path, text, main, found)
        elif source == "ace":
            html_links(path, text, main, found)
    starts = [s["span"][0] for s in supplements if s.get("span")]
    by_label(text, tables, found, end=min(starts) if starts else None)
    return _payload(text, tables, found), found.notes


__all__ = ["MENTION", "Mention", "find", "label_key", "mentions", "table_key"]
