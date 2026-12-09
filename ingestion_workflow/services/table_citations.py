"""The sentences of an article that cite each of its tables, as offsets into its extracted text.

A citation is found by its link (JATS `xref`, Elsevier `ce:cross-ref`, a publisher page's
`<a href="#tbl2">`), placed with `services.citations`' helpers, and by the table's label
("Table 2", "Tables 3–7", "Table S3") in the main text. Why and how each rule was chosen, and
what it finds, is in the wiki's `PR-299-Table-Citations`.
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
    LABEL_LEAD,
    LABEL_LINE,
    LABEL_NUMBER,
    LABEL_ONLY,
    LABEL_PREFIX,
    label_parts,
)
from ingestion_workflow.extractors.utils import sanitize_table_id
from ingestion_workflow.services.supplements import own_caption

#: A table, as citations are told it: (supplementary, number). "Table 2" and "Table 2b" are
#: (False, "2"); "Table S3", "Supplementary Table 3", "eTable 3" and "S3 Table" are (True, "3").
Key = Tuple[bool, str]

#: Longest a stored sentence's text is; its offsets are kept whole.
MAX_SENTENCE = 1500
#: Most tables a range may stand for: "Tables 1–3" is three, a "Table 2-100" is no range.
MAX_RANGE = 20

_ROMAN = {"i": 1, "v": 5, "x": 10, "l": 50, "c": 100}
_ITEM = rf"(?:{LABEL_PREFIX})?\s*(?:{LABEL_NUMBER})(?-i:[a-z])?(?!\w)"
_SEP = r"\s*(?:,|&|\band\b|\bor\b|\bto\b|\bthrough\b|[-–—/])\s*"
#: A citation of one or more tables: "Table 2", "Tables 2 and 3", "Tables 1–3", "Table S2",
#: "Supplementary Tables 1, 4", "eTable 1", "Tab. 2". PLOS's "S1 Table" is `_PLOS`.
MENTION = re.compile(
    r"\b(?:(?P<lead>(?:Supplementa(?:ry|l)|Supporting)\s+(?:Information|Materials?|Data|Files?)\s*[,:]?"
    rf"|Supp?l?\.?|{LABEL_LEAD})\s+)?"
    r"(?P<word>e?Tables?|Tabs?\.)\s*"
    rf"(?P<items>{_ITEM}(?:{_SEP}{_ITEM})*)", re.I)
_PLOS = re.compile(r"\bS(?P<number>\d+)\s+Tables?\b")
_ITEM_PARTS = re.compile(
    rf"(?P<sep>{_SEP})?(?P<prefix>{LABEL_PREFIX})?\s*(?P<number>{LABEL_NUMBER})(?P<suffix>(?-i:[a-z]))?",
    re.I)
_RANGE = re.compile(r"[-–—]|\bto\b|\bthrough\b", re.I)
#: A target id that names a table: "tbl1", "T2", "Tab3", "table-1", "jnr24723-tbl-0002".
_TABLE_ID = re.compile(r"(?:^|[-_.:])(?:t|tab|tbl|table)[-_]?0*(\d+)$", re.I)
_CE = "http://www.elsevier.com/xml/common/dtd"
#: Words a link cites a table by: a number ("2", "1–3", "Table 2") or a roman one ("II").
_NUMBERED = re.compile(r"\d|\b(?-i:[IVXLC]+)\b")
#: A stored label that is one (ACE's `label` is sometimes the caption).
_LABELLED = re.compile(r"\W*(?:\w+\s+)?e?Tab(?:le)?s?\b", re.I)
#: A caption that sets its label off with a bar: "TABLE 1 | Regions ...".
_PIPE_CAPTION = re.compile(LABEL_LINE.pattern + r"\s*\|", re.I)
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


def _numeral(number: str) -> str:
    return "arabic" if number.isdigit() else "ROMAN" if number.isupper() else "roman"


def mentions(text: str, start: int = 0, end: Optional[int] = None) -> List[Mention]:
    """Every table citation in `text[start:end]`, with the tables it names, ranges spelt out.

    A list goes on only in the numerals it began with, so "Table 3, i.e." and "Table 2 and I"
    name one table; a spaced hyphen after a singular "Table" ("Table 2 - 5 participants") ends
    it."""
    end = len(text) if end is None else end
    out = []
    for m in MENTION.finditer(text, start, end):
        plural = m["word"].rstrip(".").lower().endswith("s")
        lead_supplement = bool(m["lead"]) or m["word"][0] in "eE"
        keys: List[Key] = []
        previous: Optional[Key] = None
        numeral, last = None, 0
        for item in _ITEM_PARTS.finditer(m["items"]):
            sep = item["sep"] or ""
            if previous is not None and (_numeral(item["number"]) != numeral
                                         or (not plural and sep.strip() == "-" and sep != "-")):
                break
            numeral = _numeral(item["number"])
            supplementary = lead_supplement or bool((item["prefix"] or "").strip())
            if previous is not None and previous[0] and not item["prefix"]:
                supplementary = True  # "Tables S1–3"
            key = (supplementary, _arabic(item["number"]))
            if (previous is not None and sep and _RANGE.search(sep)
                    and key[0] == previous[0] and previous[1].isdigit() and key[1].isdigit()):
                a, b = int(previous[1]), int(key[1])
                if 0 < b - a <= MAX_RANGE:
                    keys.extend((key[0], str(n)) for n in range(a + 1, b))
            keys.append(key)
            previous, last = key, item.end()
        out.append(Mention(m.start(), m.start("items") + last, list(dict.fromkeys(keys))))
    for m in _PLOS.finditer(text, start, end):
        out.append(Mention(m.start(), m.end(), [(True, _arabic(m["number"]))]))
    return sorted(out, key=lambda x: x.start)


def label_key(label: Optional[str], supplementary: bool = False) -> Optional[Key]:
    """The table `label` names; a supplement's (`supplementary`) whatever its prefix."""
    m = LABEL.search(label or "")
    if not m:
        return None
    word, prefix, _ = label_parts(m)
    number = m["plos_number"] if m["plos"] else m["number"]
    return (bool(prefix) or bool(m["lead"]) or bool(m["plos"]) or word[0] in "eE" or supplementary,
            _arabic(number))


def table_key(table: dict) -> Optional[Key]:
    """How the paper cites a table: a supplement's `table_label`, else its own caption's label; a
    main table's caption's opening label, else the label its reader kept (`table_label`, ACE's
    `label`), else, with no label at all, its number."""
    metadata = table.get("metadata") or {}
    caption = " ".join((table.get("caption") or "").split())
    if "supplement" in metadata:
        own = own_caption(caption)
        return (label_key(metadata.get("table_label"), supplementary=True)
                or (label_key(LABEL_LINE.match(own).group(0), supplementary=True)
                    if LABEL_LINE.match(own) and not _RANGE_LABEL.match(own) else None))
    if LABEL_LINE.match(caption):
        return label_key(LABEL_LINE.match(caption).group(0))
    labels = [str(metadata[k]) for k in ("table_label", "label")
              if _LABELLED.match(str(metadata.get(k) or ""))]
    if labels:
        # "Table A1" is none of the paper's numbered tables, whatever number was read from it
        return next((key for key in map(label_key, labels) if key), None)
    number = table.get("table_number")
    return (False, str(int(number))) if str(number).isdigit() else None


def _title(table: dict) -> str:
    """A table's caption without its file and its label, lower case: "regions activated ..."."""
    caption = own_caption(" ".join((table.get("caption") or "").split()))
    m = LABEL_LINE.match(caption)
    return caption[m.end():].lstrip(" .:|–—-").lower() if m else caption.lower()


def printed_label(key: Optional[Key]) -> Optional[str]:
    if key is None:
        return None
    return f"Table S{key[1]}" if key[0] else f"Table {key[1]}"


# ------------------------------------------------------------------- the result
@dataclass
class Found:
    """Each table's markers, by table id: (start, end, found_by)."""

    tables: Dict[str, List[Tuple[int, int, str]]] = field(default_factory=dict)
    notes: Dict[str, int] = field(default_factory=dict)

    def add(self, table_ids: Iterable[str], start: int, end: int, found_by: str) -> None:
        for table_id in table_ids:
            self.tables.setdefault(table_id, []).append((start, end, found_by))

    def count(self, note: str, n: int = 1) -> None:
        self.notes[note] = self.notes.get(note, 0) + n


class _Sentences:
    """The sentence holding a marker. Unlike `citations.Sentences.of`, a marker just after a
    full stop stays in its own sentence: a table's label line follows its footer's full stop."""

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
    """The rest of a sentence the text printed a table inside ("... (2001) . Table 1" then the
    table, then "provides a comparison ..."): the first sentence of the paragraph after the
    table, when the line after `end` is a table label and that paragraph opens in lower case."""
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
    if start >= len(text) or not text[start].islower() or _row_line(text, start):
        return None
    span = sentences.of(start)
    return (start, span[1]) if span is not None and span[0] == start else None


def _begun(text: str, sentences: "_Sentences", start: int, end: int) -> Optional[Tuple[int, int]]:
    """The start of a sentence cut before a label left alone on its line ("... are shown in" then
    "Table 1"): the sentence on the line before, when it does not end as a sentence ends."""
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
    its markers and the ways each was found."""
    sentences = _Sentences(text)
    out = {}
    for table in tables:
        table_id = table["table_id"]
        key = table_key(table)
        by_sentence: Dict[Tuple[int, int], List[dict]] = {}
        for s, e, found_by in sorted(set(found.tables.get(table_id, []))):
            span = sentences.of(s)
            if span is None:
                found.count("markers_outside_a_sentence")
                continue
            markers = by_sentence.setdefault(span, [])
            same = next((m for m in markers if m["start_char"] == s and m["end_char"] == e), None)
            if same is None:
                markers.append({"start_char": s, "end_char": e, "found_by": [found_by]})
            elif found_by not in same["found_by"]:
                same["found_by"].append(found_by)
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


def opens_caption(text: str, sentence: Tuple[int, int], start: int,
                  titles: Optional[Dict[Key, str]] = None) -> Optional[Key]:
    """The table whose caption `sentence` is: the label at `start` opens its line as a caption
    opens ("Table 2. Regions ...", "TABLE 2 | Regions ...", "Table 2" alone), or is followed by
    the table's own title (`titles`, "Table 1 fMRI results ..."). None for a sentence that
    cites ("Table 2 lists the regions ...")."""
    a, b = sentence
    if re.search(r"[^\W_]", text[text.rfind("\n", 0, a) + 1:start]):
        return None
    rest = " ".join(text[start:b].split())
    m = CAPTION_START.match(rest) or _PIPE_CAPTION.match(rest)
    if m:
        return label_key(m.group(0))
    m = LABEL_LINE.match(rest)
    key = label_key(m.group(0)) if m else None
    title = (titles or {}).get(key)
    after = rest[m.end():].lstrip(" .:|–—-").lower() if m else ""
    return key if title and len(title) >= 8 and after.startswith(title[:40]) else None


def by_label(text: str, tables: Sequence[dict], found: Found, end: Optional[int] = None) -> None:
    """Each labelled table's citations by its label in `text[:end]`, outside its own caption and
    the text's printed rows."""
    by_key: Dict[Key, List[str]] = {}
    titles: Dict[Key, str] = {}
    for table in tables:
        key = table_key(table)
        if key is None:
            found.count("tables_without_label")
        else:
            by_key.setdefault(key, []).append(table["table_id"])
            titles.setdefault(key, _title(table))
    if not by_key:
        return
    sentences = _Sentences(text)
    for mention in mentions(text, 0, end):
        if _row_line(text, mention.start):
            continue
        span = sentences.of(mention.start)
        if span is None:
            continue
        caption = opens_caption(text, span, mention.start, titles)
        for key in mention.keys:
            if key != caption:
                found.add(by_key.get(key, []), mention.start, mention.end, "label")


# -------------------------------------------------------------------- by link
class _Ids:
    """A table's extraction id from its markup id, as the extractor named it
    (`sanitize_table_id`), else from the label the markup prints for it."""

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


def _text(el) -> str:
    return " ".join("".join(el.itertext()).split()) if el is not None else ""


def jats_links(xml_path: Path, text: str, tables: Sequence[dict], found: Found) -> None:
    from ingestion_workflow.extractors.pubget_extractor import read_article
    from ingestion_workflow.services.citations import jats_spans

    tree = read_article(xml_path)[0]  # as the extraction read it
    root = tree.getroot()
    wraps = {w.get("id"): _text(w.find("label")) for w in root.iter("table-wrap") if w.get("id")}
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
    labels = {t.get("id"): _text(t.find(q("label"))) for t in root.iter(q("table")) if t.get("id")}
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


def _link_keys(before: str, words: str) -> List[Key]:
    """The tables a link's own words name: "Table 2" itself, or a number read with the table word
    before it ("Supplementary Tables 1 and <a>2</a>" names S2 alone; "Tables <a>1–3</a>" three)."""
    own = mentions(words)
    if own:
        return own[0].keys
    context = before[-40:] + ("" if before.endswith(("(", "[")) else " ") + words
    for m in reversed([m for m in mentions(context) if m.end > len(context) - len(words)]):
        head = MENTION.match(context, m.start)
        if head is None:
            return m.keys
        again = mentions(context[head.start():head.start("items")] + words)
        return again[0].keys if again else []
    return []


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
        keys = _link_keys(raw, words)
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
def markup(source: str, download) -> Optional[Path]:
    """The file of `download` whose markup links a source's tables; None for a source with none
    (a PDF) or a file that is not on disk."""
    from ingestion_workflow.services.citations import READABLE_SOURCES, main_file

    if download is None or source not in READABLE_SOURCES:
        return None
    f = main_file(source, download)
    return Path(f.file_path) if f is not None and Path(f.file_path).exists() else None


def find(source: str, download, text: str, tables: Sequence[dict],
         supplements: Sequence[dict] = ()) -> Tuple[Dict[str, dict], Dict[str, int]]:
    """Each table's citing sentences in `text`, the text the extraction kept, and counts worth
    reporting. `download` is the DownloadResult the extraction read (None for none): its markup
    links main tables to their citations. Every labelled table is then matched by its label in
    the main text, the text before the first of `supplements` (the extraction's appended files)."""
    from ingestion_workflow.services.citations import JATS_SOURCES, READABLE_SOURCES

    if source == "pdf":
        # the pdf extractor numbers its tables by position, not by label
        tables = [{**t, "table_number": None} for t in tables]
    found = Found()
    main = [t for t in tables if "supplement" not in (t.get("metadata") or {})]
    path = markup(source, download)
    if path is None and source in READABLE_SOURCES:
        found.count("no_markup")
    elif path is not None and main:
        if source in JATS_SOURCES:
            jats_links(path, text, main, found)
        elif source == "elsevier":
            elsevier_links(path, text, main, found)
        else:
            html_links(path, text, main, found)
    starts = [s["span"][0] for s in supplements if s.get("span")]
    by_label(text, tables, found, end=min(starts) if starts else None)
    return _payload(text, tables, found), found.notes


__all__ = ["MENTION", "Mention", "find", "label_key", "markup", "mentions", "table_key"]
