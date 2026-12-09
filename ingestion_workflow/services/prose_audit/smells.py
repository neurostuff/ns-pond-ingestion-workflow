"""Deterministic smells of one prose passage's analyses, for choosing the passages to audit.

The prose analogue of `table_audit.flags`: each smell reads only the passage, its heading, the
text just before and after it (`context.around`) and the prose model's answer (`answer.candidate`),
so it costs no model call. A passage is read by the auditor when one of the `SELECTING` smells is
set (`chosen`); every smell found is kept in its record. "Printed" is the gate's reading
(`gate.spans`: x, y, z in order, signs included, "±" for both signs of x).
"""

from __future__ import annotations

import json
import re
from typing import Any, Dict, List, Mapping, Optional, Sequence

from ingestion_workflow.services.prose_passages import find, sentences
from ingestion_workflow.services.table_audit.gate import close, line_numbers

from .gate import _xyz, spans

#: Part of the prose audit's fingerprint: bump with any change to a smell or to `SELECTING`.
SELECTOR_VERSION = "2026-12-09"

# --- The smells' names -----------------------------------------------------------------------

POINT_NOT_PRINTED = "point not printed in the passage"
OUTSIDE_BRAIN = "point outside the brain"
SPACE_CONFLICT = "space conflict"
SLICE_POSITION = "slice position read as a point"
ONE_POINT_ANALYSES = "many one-point analyses"
CONTRASTS_MERGED = "one analysis across named contrasts"
GENERIC_NAME = "generic analysis name"
METHODS_PASSAGE = "methods passage"
CITED_COORDINATES = "coordinates cited from prior work"
VALUE_NOT_PRINTED = "statistic or size not printed"
PRINTED_POINT_UNREAD = "printed point not read"
NULL_RESULT_UNREAD = "null result not read"
THRESHOLD_VARIANT = "threshold variants in one analysis"
RESULTS_MERGED = "one analysis across results set apart"
PRINTED_STAT_UNREAD = "printed statistic or size not read"

#: Every smell, in the order a record lists them.
ALL = (POINT_NOT_PRINTED, OUTSIDE_BRAIN, SPACE_CONFLICT, SLICE_POSITION, ONE_POINT_ANALYSES,
       CONTRASTS_MERGED, RESULTS_MERGED, GENERIC_NAME, METHODS_PASSAGE, CITED_COORDINATES,
       VALUE_NOT_PRINTED, PRINTED_POINT_UNREAD, NULL_RESULT_UNREAD, THRESHOLD_VARIANT,
       PRINTED_STAT_UNREAD)

#: The smells that choose a passage for the auditor. Left out, though recorded: a methods
#: passage, cited coordinates and contrasts named beside a merged analysis, each set on many
#: passages the auditor left unchanged. On the 2026-12-09 pilot these chose 73 of 257 passages
#: and 23 of its 28 accepted fixes (scripts/audit/measure_prose_smells.py).
SELECTING = frozenset(ALL) - {METHODS_PASSAGE, CITED_COORDINATES, CONTRASTS_MERGED}

# --- What the rules read ---------------------------------------------------------------------

#: The table gate's brain range (`table_audit.gate.SHIFT_RANGE`): |x|, |y|, |z| at most these.
BRAIN = (100.0, 140.0, 110.0)

_TAL = re.compile(r"\b(?:Talairach|Tournoux)\b", re.I)
_MNI = re.compile(r"\b(?:MNI|Montreal Neurological)\b")
_SUIT = re.compile(r"\bSUIT\b")

#: A slice or section named just before a printed value ("slices at z = 20", "axial section").
_SLICE = re.compile(
    r"(?<!\d\s)(?<!\dmm\s)(?<!mm\s)\b(?:slices?|sections?|cuts?)\b"
    r"(?!\s*(?:thickness|thick|gap|timing|order|acquisition))|\b(?:axial|coronal|sagittal)\b", re.I)
#: One axis printed with its value ("z = 20", "x = −4").
_AXIS_ALONE = re.compile(r"(?<![\w,;])[xyz]\s*=\s*[-−–+]?\d", re.I)

#: What names a contrast in prose: "A > B", "A versus B", "A vs. B", "relative to", "compared
#: with / to".
_CONTRAST = re.compile(
    r"(?<![<>=])\s[<>]\s|\bversus\b|\bvs\.?(?=\s)|\brelative to\b|\bcompared (?:with|to)\b",
    re.I)

#: An analysis name that names no contrast, condition or effect: empty, "(not stated)",
#: "results", "fMRI results", "activation", "peaks".
_GENERIC = re.compile(
    r"^\W*(?:\(?not stated\)?|n/?a|none|unknown|untitled|results?|main results?|"
    r"(?:f?mri|imaging|whole[- ]brain|roi|behavioral|behavioural|neuroimaging|brain|"
    r"functional connectivity|connectivity|activation|group|additional|other)?\s*"
    r"(?:results?|findings?|analys[ie]s|activations?|peaks?|clusters?|regions?|coordinates?|"
    r"maxima|local maxima|effects?|data)?)\W*$", re.I)

#: What a name says of an effect, which a heading's words used as a name may do.
_EFFECT = re.compile(
    r"\b(?:interactions?|effects?|differences?|changes?|correlat\w*|associat\w*|minus|versus|"
    r"vs)\b|[×><]", re.I)

#: The heading or the passage's own words that put it in the methods: seeds, ROIs, spheres.
_METHODS_HEADING = re.compile(
    r"\b(?:methods?|materials|procedures?|preprocessing|pre-processing|data analys[ie]s|"
    r"image analys[ie]s|statistical analys[ie]s|fmri analys[ie]s|"
    r"(?:roi|region[s]? of interest|seed)s?\b(?:\s+\w+){0,2}\s+"
    r"(?:definition|selection|analys[ie]s)|"
    r"(?:definition|selection) of (?:the )?(?:rois?|regions? of interest|seeds?)|"
    r"connectivity analys[ie]s|ppi analys[ie]s)\b", re.I)
_DEFINES = re.compile(
    r"\b(?:sphere|spherical|radius|centered|centred|seeds? (?:was|were|region|regions)|"
    r"(?:rois?|regions? of interest|seeds?) (?:was|were) (?:defined|created|drawn|built|placed|"
    r"selected|derived|chosen)|(?:defined|created|drawn|built|placed) (?:as|around|at|on)|"
    r"masks?)\b", re.I)

#: Prior work named near the coordinates: "et al.", "previous studies", "meta-analysis", a
#: numbered citation ("[12]", "(23)").
_CITED = re.compile(
    r"\bet al\b|\bprevious(?:ly)?\s+(?:\w+\s+){0,2}(?:stud(?:y|ies)|work|reports?|reported|"
    r"identified|described|published)|\bprior (?:stud(?:y|ies)|work)|\bmeta-?analys[ie]s\b|"
    r"\bliterature\b|\breported (?:by|in)\b|\[\s*\d{1,3}(?:\s*[,–-]\s*\d{1,3})*\s*\]", re.I)
#: How far from a printed point prior work counts as cited for it.
CITED_NEAR = 120

#: A null result: what found nothing ("no other ..." and "no further ..." name no analysis).
_NULL = re.compile(
    r"\bno (?:significant|suprathreshold|supra-threshold|reliable|differential|correlations?|"
    r"differences?|effects?|activations?|interactions?|clusters?|voxels?|changes?|"
    r"associations?)\b|\bnot (?:significant|significantly|reach|survive|show|differ)\w*|"
    r"\bdid not (?:show|reveal|yield|survive|reach|differ|find|observe|detect|correlate)\b|"
    r"\bfailed to\b|\bnon-?significant\b|\bn\.s\.", re.I)

#: Where a passage keeps results apart that one analysis might merge: panel letters ("(A)",
#: "B)"), "respectively", "while", "whereas", "in contrast".
_APART = re.compile(r"\(\s*[A-H]\s*\)|(?<![\w(])[A-H]\)|\brespectively\b|\bwhile\b|\bwhereas\b|"
                    r"\b(?:in|by) contrast\b")

#: A lower threshold beside the main one: "lowered the threshold", "more lenient",
#: "less strict", "at a reduced threshold", "exploratory".
_THRESHOLD = re.compile(
    r"\blower(?:ed|ing)? (?:the )?threshold|\bthreshold was lowered|\b(?:more )?lenient\b|"
    r"\bless (?:strict|stringent|conservative)\b|\breduced threshold\b|\bliberal\b|"
    r"\bexploratory\b", re.I)

#: A statistic or size printed right after a point: "t = 4.3", "Z(15) = 3.1", "peak intensity:",
#: "k = 120", "120 voxels", "56 mm3".
_STAT_AFTER = re.compile(
    r"^[^;)\]]{0,40}?(?:\b[tzfTZF]\s*(?:\(\s*[\d,. ]+\))?\s*(?:max\s*)?[=:]\s*[-−]?\d|"
    r"\bpeak (?:intensity|value|t|z)\b|\b(?:t|z)[- ]?(?:score|value|max)\b)", re.I)
_SIZE_AFTER = re.compile(
    r"^[^;)\]]{0,60}?(?:\bk\s*[=:]\s*\d|\d[\d,]*\s*(?:voxels|mm\s*(?:3|\^3|³)|mm³)|"
    r"\bcluster(?: size)?\s*[=:]\s*\d)", re.I)
#: ... or right before it, in the same clause: "cluster = 62, peak z = 0.227, MNI: -32 -82 36".
_STAT_BEFORE = re.compile(
    r"(?:\b[tzfTZF]\s*(?:\(\s*[\d,. ]+\))?\s*(?:max\s*)?[=:]\s*[-−]?\d[\d.]*|"
    r"\bpeak (?:intensity|value|t|z)\s*[=:]?\s*[-−]?\d[\d.]*)[^;()\[\]]{0,40}$", re.I)
_SIZE_BEFORE = re.compile(
    r"(?:\bk\s*[=:]\s*\d[\d,]*|\d[\d,]*\s*(?:voxels|mm\s*(?:3|\^3|³)|mm³)|"
    r"\bcluster(?: size)?\s*[=:]\s*\d[\d,]*|\bvoxels\s*[=:]\s*\d)[^;()\[\]]{0,40}$", re.I)
#: How far after (and before) a point its statistic or size is looked for.
AFTER_POINT = 80
BEFORE_POINT = 60


# --- The answer ------------------------------------------------------------------------------

def _analyses(candidate: str) -> List[Dict[str, Any]]:
    try:
        return [a for a in json.loads(candidate).get("analyses") or [] if isinstance(a, dict)]
    except (ValueError, AttributeError):
        return []


def _space(candidate: str) -> Optional[str]:
    try:
        return json.loads(candidate).get("space")
    except (ValueError, AttributeError):
        return None


# --- The rules -------------------------------------------------------------------------------

def _not_printed(passage: str, points) -> bool:
    return any(xyz is not None and not spans(xyz, passage) for xyz in map(_xyz, points))


def _outside(points) -> bool:
    return any(xyz is not None and any(abs(v) > r for v, r in zip(xyz, BRAIN))
               for xyz in map(_xyz, points))


def _space_conflict(space: Optional[str], passage: str, heading: str, around: str) -> bool:
    """The answer's space against the one the passage, its heading or the text around it names:
    MNI where only Talairach (or SUIT) is named, Talairach where only MNI is."""
    text = " ".join((passage, heading, around))
    tal, mni, suit = (bool(rx.search(text)) for rx in (_TAL, _MNI, _SUIT))
    if space == "MNI":
        return (tal or suit) and not mni
    if space == "TAL":
        return (mni or suit) and not tal
    return False


def _slice(passage: str, points) -> bool:
    """A point printed just after a slice or section is named, or a lone axis ("z = 20") beside
    a slice word in the passage."""
    for xyz in map(_xyz, points):
        for a, _ in (spans(xyz, passage) if xyz is not None else []):
            if _SLICE.search(passage[max(0, a - 40):a]):
                return True
    return bool(_SLICE.search(passage) and _AXIS_ALONE.search(passage)
                and _lone_axes(passage, points))


def _lone_axes(passage: str, points) -> bool:
    """Some "x = 4" is printed outside every point's triple."""
    taken = [s for xyz in map(_xyz, points) if xyz is not None for s in spans(xyz, passage)]
    return any(not any(a <= m.start() < b for a, b in taken)
               for m in _AXIS_ALONE.finditer(passage))


def _contrasts(passage: str) -> int:
    return len(_CONTRAST.findall(passage))


def _generic(name: str, heading: str) -> bool:
    """A name that names nothing (`_GENERIC`), or the heading's words where they name no
    contrast or effect."""
    plain = " ".join((name or "").lower().split())
    if not plain or _GENERIC.match(plain):
        return True
    return (bool(heading) and plain == " ".join(heading.lower().split()).strip(" .:")
            and not (_CONTRAST.search(f" {plain} ") or _EFFECT.search(plain)))


def _cited(passage: str, points) -> bool:
    for xyz in map(_xyz, points):
        for a, b in (spans(xyz, passage) if xyz is not None else []):
            if _CITED.search(passage[max(0, a - CITED_NEAR):b + CITED_NEAR]):
                return True
    return False


#: A sign spaced from its number ("− 3.3"), and a thousands group set off by a space ("12 009").
_SPACED_SIGN = re.compile(r"([-−–])[^\S\n]+(?=\.?\d)")
_SPACED_GROUP = re.compile(r"(?<=\d)[ \u00a0\u2009\u202f](?=\d{3}(?!\d))")


def _value_not_printed(passage: str, points) -> bool:
    """A point's statistic or size that is no number the passage prints (`table_audit.gate`'s
    reading of a line's numbers, with spaced signs and thousands groups closed up)."""
    numbers = line_numbers(passage) + line_numbers(
        _SPACED_GROUP.sub("", _SPACED_SIGN.sub(r"\1", passage)))
    for p in points:
        for v in (p[4] if len(p) > 4 else None, p[5] if len(p) > 5 else None):
            if v is not None and not (isinstance(v, (int, float)) and not isinstance(v, bool)
                                      and any(close(v, n) for n in numbers)):
                return True
    return False


def _printed_unread(passage: str, points) -> bool:
    """A triple the passage detector finds (`prose_passages.find`) that no point of the answer
    is, signs included."""
    have = {tuple(round(v, 1) for v in xyz) for xyz in map(_xyz, points) if xyz is not None}
    return any((round(h.x, 1), round(h.y, 1), round(h.z, 1)) not in have
               for s in sentences(passage) for h in find(s))


def _stat_unread(passage: str, points) -> bool:
    """A point read without a statistic (or size) that the passage prints right after it, or
    right before it in the same clause."""
    for p in points:
        xyz = _xyz(p)
        if xyz is None:
            continue
        stat = p[4] if len(p) > 4 else None
        size = p[5] if len(p) > 5 else None
        for a, b in spans(xyz, passage):
            tail, head = passage[b:b + AFTER_POINT], passage[max(0, a - BEFORE_POINT):a]
            if stat is None and (_STAT_AFTER.search(tail) or _STAT_BEFORE.search(head)):
                return True
            if size is None and (_SIZE_AFTER.search(tail) or _SIZE_BEFORE.search(head)):
                return True
    return False


def _null_unread(passage: str, analyses) -> bool:
    """A sentence reports a null result, prints no coordinate, and the answer has no empty
    analysis for it."""
    if any(not a.get("points") for a in analyses):
        return False
    return any(_NULL.search(s) and not find(s) for s in sentences(passage))


def smells(item: Mapping[str, Any]) -> List[str]:
    """The smells of one passage's answer, in `ALL`'s order. `item`: passage, heading, before,
    after, candidate (`answer.candidate`)."""
    passage = item.get("passage") or ""
    heading = item.get("heading") or ""
    around = " ".join((item.get("before") or "", item.get("after") or ""))
    candidate = item.get("candidate") or "{}"
    analyses = _analyses(candidate)
    points = [p for a in analyses for p in a.get("points") or []]
    with_points = [a for a in analyses if a.get("points")]
    found = {
        POINT_NOT_PRINTED: _not_printed(passage, points),
        OUTSIDE_BRAIN: _outside(points),
        SPACE_CONFLICT: _space_conflict(_space(candidate), passage, heading, around),
        SLICE_POSITION: _slice(passage, points),
        ONE_POINT_ANALYSES: sum(len(a["points"]) == 1 for a in with_points) >= 4,
        CONTRASTS_MERGED: (any(len(a["points"]) > 1 for a in with_points)
                           and _contrasts(passage) > len(with_points)),
        RESULTS_MERGED: (any(len(a["points"]) > 1 for a in with_points)
                         and bool(_APART.search(passage))),
        GENERIC_NAME: any(_generic(str(a.get("name") or ""), heading) for a in analyses),
        METHODS_PASSAGE: bool(_METHODS_HEADING.search(heading) or _DEFINES.search(passage)),
        CITED_COORDINATES: _cited(passage, points),
        VALUE_NOT_PRINTED: _value_not_printed(passage, points),
        PRINTED_POINT_UNREAD: _printed_unread(passage, points),
        NULL_RESULT_UNREAD: _null_unread(passage, analyses),
        THRESHOLD_VARIANT: (bool(_THRESHOLD.search(passage))
                            and any(len(a["points"]) > 1 for a in with_points)),
        PRINTED_STAT_UNREAD: _stat_unread(passage, points),
    }
    return [name for name in ALL if found[name]]


def chosen(found: Sequence[str], selecting: frozenset = SELECTING) -> bool:
    """Whether the auditor reads this passage: some selecting smell is set."""
    return any(name in selecting for name in found)
