"""Region-split tables: always audited, with what the article says of the table beside it.

James's spot checks in Compose (2026-12-08): a table whose answer is split by region, side or
cluster, with no seed or ROI in sight, is almost always one result split in pieces, and the ranker
scores exactly these low (-1.15 to -1.56; headerless continuation pieces -3.22). `region_split`
picks them whatever the score. The auditor cannot tell regions that are seeds from regions that
are anatomical labels without the paper, so these tables get three kinds of context:

- the article sentences that cite the table by its label (its caption's "Table 2" or
  "Supplementary Table S3", else `table_number`), outside the caption itself;
- the methods sentences that mention seeds, ROIs or the side of the task;
- the analyses the paper's 27B record lists for the table, when it has one.

Text search finds citing sentences for most main tables and about half of supplement tables
(beast reprocess-20261208/src/cite_find.py, 600 articles).
"""

from __future__ import annotations

import json
import re
from typing import Any, Dict, Iterable, List, Optional, Sequence

#: Part of the audit stage's fingerprint: what makes a table region-split, and the context.
CONTEXT_VERSION = "2026-12-08.region-split"

#: The rule: this many analyses at least, and at least this share of them region-named or
#: holding a single point.
MIN_ANALYSES = 4
MIN_SHARE = 0.5

SEED = re.compile(r"\b(seeds?|seed[- ]based)\b", re.I)
ROI = re.compile(r"\b(rois?|regions?[- ]of[- ]interest)\b", re.I)
SIDE = re.compile(r"^\s*(left|right|bilateral|bilat\.?|l|r|lh|rh|lt\.?|rt\.?)\b", re.I)
#: A name that is a side and nothing else: "Right", "Left hemisphere", "Bilateral".
SIDE_ONLY = re.compile(r"^\s*(left|right|bilateral|l|r|lh|rh)(\s+(hemisphere|side))?\s*:?\s*$",
                       re.I)
CLUSTER = re.compile(r"^\s*cluster\s*(#|no\.?)?\s*\d+\b", re.I)
#: A name that is a contrast, not a place: "Left > Right", "A vs B".
CONTRAST = re.compile(r"[<>]|\bvs\.?\b|\bversus\b|\bminus\b", re.I)
REGION = re.compile(
    r"\b(gyr(us|i)|cort(ex|ices|ical)|lob(e|es|ule|ules)|sulc(us|i)|pole|insula[r]?|amygdal\w*|"
    r"(para)?hippocamp\w*|thalam\w*|hypothalam\w*|caudate|putamen|pallid\w*|striat\w*|"
    r"accumbens|nucle(us|i)|cerebell\w*|vermis|crus|precuneus|cuneus|cingul\w*|opercul\w*|"
    r"fusiform|lingual|angular|supramarginal|calcarine|(pre|post|para)central|rolandic|"
    r"(pre|orbito)?frontal|temporal|parietal|occipital|brain ?stem|midbrain|pons|medulla|"
    r"claustrum|tegment\w*|substantia nigra|habenula|septal|fornix|corpus callosum|"
    r"white matter|hemisphere|uncus|culmen|declive|tuber|pyramis|uvula|tonsil|"
    r"sma|acc|pcc|dlpfc|vlpfc|vmpfc|mpfc|ofc|ifg|mfg|sfg|stg|mtg|itg|ipl|spl|ips|tpj|"
    r"ba ?\d+|brodmann)\b", re.I)


def region_named(name: str) -> bool:
    """A name that places the analysis (a region, a side, a cluster), not a contrast or group."""
    if CONTRAST.search(name or ""):
        return False
    return bool(REGION.search(name or "") or SIDE.match(name or "") or CLUSTER.match(name or ""))


#: A name that is only a panel or block label: a letter, a number, a numeral, a letter and a
#: number ("A", "(b)", "[c]", "2", "05)", "II", "P1", "60%", "45°"). A side ("L", "R") is not one.
SHORT_NAME = re.compile(
    r"^\W*(?:[A-Za-z]|\d{1,3}(?:\.\d+)?\s*(?:%|°)?|[A-Za-z]\d{1,2}|\d{1,2}[A-Za-z]|"
    r"(?i:[ivx]{1,5}))\W*$")


def short_named(candidate: str) -> bool:
    """Some analysis with points is named by a bare label (`SHORT_NAME`), not by a side alone."""
    try:
        analyses = json.loads(candidate).get("analyses") or []
    except (ValueError, AttributeError):
        return False
    return any(a.get("points") and SHORT_NAME.match(name)
               and not SIDE_ONLY.match(re.sub(r"[\W_]+", " ", name))
               for a in analyses for name in [str(a.get("name") or "")])


def region_split(candidate: str, caption: str, footer: str) -> bool:
    """The answer is split by place: `MIN_ANALYSES` analyses or more, at least half of them
    region-named or holding one point; or two or more, every one named by a side alone (Right,
    Left, Bilateral banners). Not when a seed is mentioned (caption, footer, names) or an analysis
    is named as an ROI: a caption's "regions of interest" alone often just means the peaks'
    regions (James's example nxlcpezmrzdf), so it does not count."""
    try:
        analyses = json.loads(candidate).get("analyses") or []
    except (ValueError, AttributeError):
        return False
    names = [str(a.get("name") or "") for a in analyses]
    if any(SEED.search(text) for text in [caption or "", footer or "", *names]) or any(
            ROI.search(name) for name in names):
        return False
    if len(analyses) >= 2 and all(SIDE_ONLY.match(name) for name in names):
        return True
    if len(analyses) < MIN_ANALYSES:
        return False
    split = sum(1 for a, name in zip(analyses, names)
                if region_named(name) or len(a.get("points") or []) == 1)
    return split >= MIN_SHARE * len(analyses)


def region_split_as_asked(candidate: str, caption: str, footer: str) -> bool:
    """The rule as James worded it (2026-12-08), for counting: four analyses or more, half of
    them region-named or holding one point, no seed or ROI in caption, footer or names."""
    try:
        analyses = json.loads(candidate).get("analyses") or []
    except (ValueError, AttributeError):
        return False
    if len(analyses) < MIN_ANALYSES:
        return False
    names = [str(a.get("name") or "") for a in analyses]
    if any(SEED.search(t) or ROI.search(t) for t in [caption or "", footer or "", *names]):
        return False
    split = sum(1 for a, name in zip(analyses, names)
                if region_named(name) or len(a.get("points") or []) == 1)
    return split >= MIN_SHARE * len(analyses)


LABEL = re.compile(r"\b(?:supplementa(?:ry|l)\s+|suppl?\.?\s+)?tables?\s+(s?\d+[a-z]?)\b", re.I)
SENTENCE = re.compile(r"(?<=[.!?])\s+(?=[A-Z(])")
#: What a methods sentence must mention to be context: seeds, ROIs, or the side of the task.
METHODS = re.compile(
    r"\b(seeds?|rois?|regions? of interest|small[- ]volume|svc|"
    r"(left|right)[- ]hand(ed)?|(left|right) (hand|foot|index|finger|thumb|ear|eye|visual "
    r"(hemi)?field|hemifield|side|arm|leg)|contralateral|ipsilateral|unilateral|lateraliz\w*|"
    r"lateralis\w*)\b", re.I)
METHODS_HEADING = re.compile(r"^\W*(\d+(\.\d+)*\.?\s*)?(materials? and )?methods?\b", re.I)
END_HEADING = re.compile(r"^\W*(\d+(\.\d+)*\.?\s*)?(results?|discussion|conclusions?)\b", re.I)

#: Caps, so the context leaves the reply its room.
MAX_CITED = 8
MAX_METHODS = 8
MAX_SENTENCE_CHARS = 600
MAX_RECORD = 24


def label(caption: str, table_number: Optional[int], supplement: bool) -> Optional[str]:
    """The table's label as the text cites it ("2", "s3"): from its caption, else its number."""
    caption = re.sub(r"^supplementary file \d+ \([^)]*\)\s*:?", "", caption or "", flags=re.I)
    found = LABEL.search(caption)
    if found:
        return found.group(1).lower()
    if not supplement and table_number is not None:
        return str(table_number).lower()
    return None


def sentences(text: str, captions: Iterable[str]) -> List[str]:
    """The text's sentences, the tables' captions cut out first (a caption cites itself)."""
    for caption in captions:
        if len(caption or "") > 25:
            text = text.replace(caption.strip(), " ")
    return [s.strip() for s in SENTENCE.split(text) if s.strip()]


def citing(found: Optional[str], sents: Sequence[str]) -> List[str]:
    """The sentences that cite table `found` ("Table 2", "Tables 1 and 2", "Table S3")."""
    if not found:
        return []
    lab = re.escape(found)
    pattern = re.compile(
        rf"\btables?\s+(?:s?\d+[a-z]?\s*(?:,|and|&|–|-)\s*)*{lab}\b"
        rf"|\b(?:supplementa(?:ry|l)\s+)?tables?\s+{lab}\b", re.I)
    return _capped([s for s in sents if pattern.search(s)], MAX_CITED)


def methods(text: str) -> List[str]:
    """The sentences of the methods (the whole text when it has no methods heading) that
    mention seeds, ROIs or the side of the task."""
    lines = text.splitlines()
    start = next((i for i, line in enumerate(lines)
                  if len(line) < 80 and METHODS_HEADING.match(line.lstrip("#* "))), None)
    if start is not None:
        end = next((i for i in range(start + 1, len(lines))
                    if len(lines[i]) < 80 and END_HEADING.match(lines[i].lstrip("#* "))),
                   len(lines))
        text = "\n".join(lines[start + 1:end])
    sents = [s.strip() for s in SENTENCE.split(text) if s.strip()]
    return _capped([s for s in sents if METHODS.search(s)], MAX_METHODS)


def _capped(found: Sequence[str], n: int) -> List[str]:
    out = []
    for s in found:
        s = " ".join(s.split())
        if s not in out:
            out.append(s[:MAX_SENTENCE_CHARS])
        if len(out) == n:
            break
    return out


def _value(field: Any) -> Any:
    return field.get("value") if isinstance(field, dict) else field


def record_analyses(record: Optional[Dict[str, Any]], table_id: str,
                    found: Optional[str]) -> List[str]:
    """What the 27B record says of this table's analyses, one line each: name, definition and
    its note on how the table's rows map to analyses. Its analyses are tied to the table by
    their local ids (`a_<table id>_<n>`), else through the record's table of the same label."""
    if not record:
        return []
    analyses = record.get("analyses") or []
    slug = re.sub(r"[^a-z0-9]", "_", table_id.lower())
    mine = [a for a in analyses if re.fullmatch(rf"a_{re.escape(slug)}_\d+",
                                                 str(a.get("local_id") or ""))]
    if not mine and found:
        tables = {t.get("local_id") for t in record.get("tables") or []
                  if label(str(_value(t.get("table_number")) or ""), None, True) == found}
        mine = [a for a in analyses if tables & set(a.get("tables") or [])]
    return record_lines(mine)


def record_lines(analyses: Sequence[Dict[str, Any]]) -> List[str]:
    """Record analyses one line each: name, definition and its note on how the rows map to
    analyses; at most `MAX_RECORD`."""
    lines = []
    for a in analyses[:MAX_RECORD]:
        parts = [str(_value(a.get(k)) or "").strip()
                 for k in ("name", "definition", "model_representation_notes")]
        lines.append(" | ".join(p for p in parts if p)[:MAX_SENTENCE_CHARS])
    return lines


#: Added to the system prompt of a region-split table.
MODULE = r"""### Article context
- This table's answer is split by region, side or cluster, or into one point per analysis. The
  extraction model often splits one result this way where the paper reports one contrast; regions
  are separate analyses only when they are seeds or ROIs with their own results.
- Beside the caption you get what the article says of the table: the sentences that cite it, the
  methods sentences that mention seeds, ROIs or the side of the task, and the analyses another
  model's reading of the whole paper lists for it (which can be wrong). Any of these may be absent.
- Use them only to decide what the rows are: an analysis per seed, ROI, contrast, group or condition
  the article names, and regions, sides or clusters that only label where one result's peaks lie
  merged into it. They never add, move or change a point: every point still comes from
  table_serialised. Where they disagree with the table, the table wins."""


def user_context(cited: Sequence[str], method: Sequence[str], record: Sequence[str]) -> str:
    """The context block of a region-split table's user message."""
    def section(title: str, lines: Sequence[str]) -> List[str]:
        return [f"{title}:", *([f"- {line}" for line in lines] or ["(none found)"]), ""]

    return "\n".join([
        *section("Sentences of the article that cite this table", cited),
        *section("Methods sentences on seeds, ROIs or the side of the task", method),
        *section("Analyses another model's reading of the paper lists for this table", record),
    ])


#: Added to the system prompt of a table nu left empty (`audit.empty_tables`).
EMPTY_MODULE = r"""### A table the extraction model left empty
- The extraction model read no coordinates in this table, or its answer could not be read, so its
  answer below is empty. The table looks as if it prints brain coordinates.
- If it prints brain coordinates as the rules above count them, answer "fixed" with every one, in
  analyses as the rules say. If its numbers are not brain coordinates (demographics, behaviour,
  distances, sizes, sensor positions), answer "unchanged" with the empty answer."""

#: Added, in place of `EMPTY_MODULE`, to the system prompt of a table nu left empty that reports
#: nothing but null results (`null_only`).
NULL_ONLY_MODULE = r"""### A table the extraction model left empty that reports only null results
- The extraction model read nothing from this table, so its answer below is empty. Every row of the
  table below its header is a block name or a null result ("None", "n.s.", "No significant
  clusters", dashes): it prints no coordinates.
- If its rows are contrasts, comparisons, groups or conditions of a brain imaging analysis that
  found nothing, answer "fixed" with one analysis per null contrast, in printed order, named as the
  table prints it (its row label, with its block's banner when the rules above join them) and
  `"points": []`. These are named null blocks, not placeholders. Set `space` as the rules above
  state it: "MNI" or "TAL" only where the title, caption, footer or a header states it, else null.
- Never give a point, never name an analysis by the null marker itself ("None", "n.s."), and never
  name one the table does not print.
- If its rows are not results of an imaging analysis (demographics, behaviour, medication,
  clinical scores), answer "unchanged" with the empty answer."""


#: Added to the system prompt of a table with an analysis named by a bare label (`short_named`).
SHORT_NAME_MODULE = r"""### Analyses named by a bare label
- At least one analysis is named only by a letter, number or numeral ("A", "(b)", "2", "II",
  "P1"). Such a name is usually a panel or block label, not what the block is.
- When the caption, footer, a banner or a header says what the label stands for ("(A) regions
  correlating positively with ...", "1: patients > controls"), the name misses the label's meaning:
  answer "fixed" with the label then those printed words, joined with " — " ("A — regions
  correlating positively with ..."), in the caption's words, not the whole sentence.
- Keep a bare name that is itself what the block is and says nothing more anywhere: a region (V1,
  M1, S1), or a participant, time point, component or study number the table prints as such.
- A name that is not a label of the block at all (a stray number from a threshold, footnote or
  reference: "05)", "[15]") misstates it: name the block from the printed words as rule 3 says."""


#: What a caption, footer or header of a coordinate table says.
COORDINATE_WORDS = re.compile(
    r"\b(mni|talairach|tal|icbm|coordinat\w*|stereota\w*|peaks?|foci|focus|local maxim\w*|"
    r"maxima)\b|\bx\s*,\s*y\s*,\s*z\b", re.I)


def coordinate_table(serialised: str, caption: str, footer: str) -> bool:
    """A table nu left empty that looks like a coordinate table: `flags.table_points` finds
    points in it (rows under x/y/z columns; two or more packed "(x, y, z)" cells), at least half
    of them in brain range with a value beyond 10 mm, some negative, and its caption, footer or
    header names coordinates (MNI, Talairach, coordinates, peaks, foci, maxima). On nu-v24's
    empty tables, points alone picked tonalness values, Brodmann area lists, head motion and
    acceleration tables; words alone, meta-analysis study lists with Foci counts."""
    from . import flags

    try:
        _, _, header, cols, data, _ = flags.parse(serialised)
        points = flags.table_points(cols, data, serialised)
    except (ValueError, IndexError):
        return False
    brain = [p for p in points if all(abs(v) <= 100 for v in p) and max(abs(v) for v in p) >= 10]
    enough = len(brain) >= (1 if cols[0] else 2) and 2 * len(brain) >= len(points)
    signed = any(v < 0 for p in brain for v in p)
    return enough and signed and bool(
        COORDINATE_WORDS.search(" ".join([caption, footer, header])))


#: A cell that reports a null result and nothing else: "None", "n.s.", "No significant
#: clusters", "No suprathreshold voxels", a dash.
NULL_CELL = re.compile(
    r"n\.?\s?s\.?|n/s|nil|none(\s+(found|observed|detected|reported|significant))?|"
    r"not?\s+(statistically\s+)?significant\b.*|no\s+(suprathreshold|supra-threshold|surviving)\b.*|"
    r"no\s+(significant\s+)?(regions?|clusters?|voxels?|activations?|deactivations?|differences?|"
    r"results?|effects?|areas?|peaks?|changes?|correlations?|findings?)\b.*|[-–—]+", re.I)
#: A cell that is a number: a statistic, a size, a coordinate.
NUMBER_CELL = re.compile(r"[+\-−]?\d+(?:[.,]\d+)?\s*[*a-z†‡§]{0,3}", re.I)
#: What the title, caption, footer or header of an imaging result table says.
RESULT_WORDS = re.compile(
    r"\b(clusters?|voxels?|activat\w*|deactivat\w*|contrasts?|whole[- ]brain|regions?|"
    r"brain areas?|fmri|bold|pet|vbm|connectivity)\b", re.I)


def null_cell(cell: str) -> bool:
    """`cell` reports a null result and nothing else (footnote marks and brackets aside)."""
    text = re.sub(r"^[\s(\[]+|[\s*†‡§.,;:)\]]+$", "", cell or "")
    return bool(text) and bool(NULL_CELL.fullmatch(text))


def _row_kind(line: str) -> str:
    """"null" (labels, then null markers only), "label" (one text cell: a block name), "blank"
    or "result" (anything else: a row reporting something, with or without coordinates)."""
    from .prompt import PREFIX

    cells = [PREFIX.sub("", c.strip()).strip() for c in line.split("|")]
    filled = [c for c in cells if c and c != "~"]
    if not filled:
        return "blank"
    first = next((i for i, c in enumerate(cells) if null_cell(c)), None)
    if first is None:
        return "label" if len(filled) == 1 and not NUMBER_CELL.fullmatch(filled[0]) else "result"
    if any(NUMBER_CELL.fullmatch(c) for c in cells[:first]):
        return "result"
    return "null" if all(not c or c == "~" or null_cell(c) for c in cells[first:]) else "result"


def null_only(serialised: str, caption: str, footer: str) -> bool:
    """A table that reports nothing but null results: one row or more reads as a null marker
    ("Patients > Controls | None", a "No significant clusters" banner), every other row below
    the header is a block name or blank, and its caption, footer or header names an imaging
    result (`RESULT_WORDS`, `COORDINATE_WORDS`). A table with a row that reports a result, with
    coordinates or without (rziduqciuj4d's "CAG | 104 | 3.82 | ..." beside "Left 2D:4D | None"),
    is not: filling only its null blocks would make the study look null-only. None of the 2,718
    tables nu-v24 left empty on 2026-12-08 (reprocess-20261208/check/nocoord-qwen) is one."""
    lines = [line for line in (serialised or "").splitlines() if line.strip()]
    header = " ".join(line for line in lines if line.lstrip().startswith("#"))
    kinds = [_row_kind(line) for line in lines if not line.lstrip().startswith("#")]
    words = " ".join([caption or "", footer or "", header])
    return ("null" in kinds and "result" not in kinds
            and bool(RESULT_WORDS.search(words) or COORDINATE_WORDS.search(words)))


def _words(text: str) -> List[str]:
    return re.findall(r"[a-z0-9]+", (text or "").lower())


def printed_name(name: str, *texts: str) -> bool:
    """`name` is printed in `texts` (the serialised table, caption, footer): every one of its
    words, case and punctuation aside, appears there, so a block name joined to its row's label
    ("Males: Left 2D:4D") counts. Never a null marker itself ("None")."""
    words = _words(name)
    return (bool(words) and not null_cell(name or "")
            and set(words) <= set(_words(" ".join(texts))))
