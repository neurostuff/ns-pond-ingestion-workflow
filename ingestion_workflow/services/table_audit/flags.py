"""Deterministic smells of one table's answer, and shapes of its input, for choosing tables to audit.

Ported from the auditor bake-off (beast /data2/james/auditor-bakeoff-20261205/flags.py,
2026-12-05). The table is read through `table.parse` (nspond_tables) since 2026-12-11, not the
bake-off's own line parser, so a feature may differ from the one `selector.json`'s weights were
fit on; the score is unused while `audit_min_score` is unset, and only which flags are set
chooses tables (`selector.smelly`). `flags` reads only the serialised table, caption, footer and
the extraction model's answer; `shapes` reads only the table.
"""
import collections
import json
import re

from .table import cell_at, in_blocks, parse, texts, value

NULL_WORDS = re.compile(r"\b(n\.?s\.?|no significant|none|not significant|no suprathreshold|no voxels?)\b", re.I)
STAT_COL = re.compile(r"\b(t|z|f)\b|t[-_ ]?(value|score|stat)|z[-_ ]?(value|score|stat)|f[-_ ]?value|statistic")
SIZE_COL = re.compile(r"\b(k|ke|size|extent|voxels?|volume|mm3|mm³|mm\^3|μl|cluster size)\b")


def row_value_checks(t, cpts):
    """Compare each answer point's statistic and cluster size with the cells printed on its own row."""
    by_xyz = collections.defaultdict(list)
    for p in cpts:
        if None not in p[:3] and all(isinstance(v, (int, float)) for v in p[:3]):
            by_xyz[tuple(round(float(v), 1) for v in p[:3])].append(p)
    triples = t.triples

    def block_cols(i, pattern):
        _, last = triples[i]
        end = triples[i + 1][0] if i + 1 < len(triples) else t.width
        own = [k for k in range(last + 1, end) if pattern.search(t.column_text(k))]
        return own or [k for k in range(0, triples[0][0]) if pattern.search(t.column_text(k))]
    out = {"printed stat missing": False, "stat not on its row": False,
           "printed size missing": False, "size not on its row": False}
    from nspond_tables.read import block_points
    for r in t.data:
        for i, block in enumerate(triples):
            for v in block_points(r, block, t.width):
                pts = by_xyz.get(tuple(round(x, 1) for x in v))
                if not pts:
                    continue
                for field, pattern, missing, wrong in ((4, STAT_COL, "printed stat missing", "stat not on its row"),
                                                       (5, SIZE_COL, "printed size missing", "size not on its row")):
                    vals = [value(cell_at(r, k)) for k in block_cols(i, pattern)]
                    vals = [x for x in vals if x is not None]
                    if not vals:
                        continue
                    got = [p[field] for p in pts if len(p) > field and p[field] is not None]
                    if not got:
                        out[missing] = True
                    elif not any(isinstance(g, (int, float)) and any(abs(abs(g) - abs(x)) <= 1e-6 + 1e-3 * abs(x) for x in vals) for g in got):
                        out[wrong] = True
    return out


def flags(it):
    table = it["table_serialised"]
    t = parse(table)
    htext = t.header_text
    text = (htext + " " + (it.get("caption") or "") + " " + (it.get("footer") or "")).lower()
    cand = json.loads(it["candidate"])
    analyses = cand.get("analyses") or []
    cpts = [p for a in analyses for p in (a.get("points") or []) if isinstance(p, list) and len(p) >= 3]
    ckeys = collections.Counter(tuple(round(float(v), 1) for v in p[:3]) for p in cpts if None not in p[:3] and all(isinstance(v, (int, float)) for v in p[:3]))
    tpts = list(t.points)
    tkeys = collections.Counter(tpts)
    f = {}
    f["unextracted coordinate row"] = bool(tkeys - ckeys)
    f["answer point not on table"] = bool(tkeys) and bool(ckeys - tkeys)
    f["side-by-side coordinate blocks"] = t.block_count > 1
    f["banner rows (group blocks)"] = any(t.banner(r) for r in t.body)
    f["spanned label cells"] = any(p.cell.rowspan > 1 for r in t.body for p in r[:2])
    rows = t.data
    banners = [t.banner(r) for r in t.body]
    f["null marker row"] = any(NULL_WORDS.search(" ".join(texts(r))) for r in rows) or \
        any(b and (i + 1 == len(banners) or banners[i + 1]) for i, b in enumerate(banners))
    f["cluster N rows"] = any(re.match(r"\s*cluster\s*(#|no\.?)?\s*\d", p.cell.text, re.I) for r in t.rows for p in r)
    f["hemisphere column"] = bool(re.search(r"\b(hem|hemisphere|side|l/r)\b", htext))
    f["MNI and Talairach both named"] = "mni" in text and bool(re.search(r"talairach|\btal\b", text))
    named = "mni" in text or bool(re.search(r"talairach|\btal\b", text))
    f["space missing though named"] = cand.get("space") is None and named and bool(cpts)
    stat_hdr = bool(re.search(r"\b(t|z|f)\b|t[- ]?(value|score|stat)|z[- ]?(value|score)|f[- ]?value", htext))
    f["stat column but no stat values"] = stat_hdr and bool(cpts) and all(len(p) < 5 or p[4] is None for p in cpts)
    size_hdr = bool(re.search(r"\b(k|ke|size|extent|voxels?|volume|mm3|mm³|μl|cluster size)\b", htext))
    f["size column but no sizes"] = size_hdr and bool(cpts) and all(len(p) < 6 or p[5] is None for p in cpts)
    f["ambiguous stat header (max/peak/value)"] = bool(re.search(r"\b(max|peak|value)\b", htext)) and not stat_hdr
    f["no coordinates parsed from table"] = not tpts
    f["answer has empty analyses"] = any(not (a.get("points") or []) for a in analyses)
    f.update(row_value_checks(t, cpts))
    expected = table_blocks(t)
    got = len(analyses)
    f["fewer analyses than table blocks"] = expected is not None and got < expected
    f["more analyses than table blocks"] = expected is not None and got > expected
    labels = label_column_values(t)
    f["fewer analyses than label-column values"] = labels >= 2 and got < labels
    return f


NOT_LABEL = re.compile(r"region|area|structure|location|anatom|gyrus|label|lobe|\bba\b|brodmann|hem|side|"
                       r"cluster|peak|voxel|size|extent|coordinate|p\b|p-|q\b|fdr|fwe|\b(t|z|f)\b|stat|value|score|roi|network", re.I)


def label_column_values(t):
    """Most distinct values in a categorical column (group, direction, condition, measure) that repeats down the
    table: short non-numeric cells, 2-8 distinct values, at least one value on two or more rows. 0 when none."""
    if not t.triples:
        return 0
    best = 0
    for k in range(t.width):
        name = t.column_text(k)
        if in_blocks(t, k) or not name or NOT_LABEL.search(name):
            continue
        vals = [v for v in (cell_at(r, k) for r in t.data) if v]
        if len(vals) < 3 or any(value(v) is not None and re.fullmatch(r"[+\-−_]?\d+(\.\d+)?", v.strip())
                                or len(v) > 30 for v in vals):
            continue
        c = collections.Counter(vals)
        if 2 <= len(c) <= 8 and max(c.values()) >= 2:
            best = max(best, len(c))
    return best


SUB_BANNER = re.compile(r"^(left|right|bilateral|midline|inter-?hemispheric|l|r|lh|rh|left hemisphere|right hemisphere|"
                        r"(frontal|parietal|temporal|occipital|limbic|insular?|subcortical|cortical|cerebell\w*)( lobe)?)\b", re.I)


def table_blocks(t):
    """How many analyses the layout implies: blocks under banner rows (a banner with no coordinate rows under it
    still counts when the next row is another top-level banner or a null marker), times side-by-side coordinate
    blocks. Hemisphere and lobe banners are sub-banners, not blocks. None when the layout says nothing."""
    blocks, current, saw_banner = [], None, False
    for r in t.body:
        if t.banner(r):
            text = next(p.cell.text for p in r if not p.cell.is_filler and p.cell.text.strip()).strip()
            if SUB_BANNER.match(text):
                continue
            saw_banner = True
            current = {"rows": 0, "null": False}
            blocks.append(current)
        elif current is not None:
            if NULL_WORDS.search(" ".join(texts(r))):
                current["null"] = True
            elif any(value(p.cell.text) is not None for p in r if not p.cell.is_filler):
                current["rows"] += 1
    if not saw_banner and t.block_count < 2:
        return None
    n_blocks = sum(1 for b in blocks if b["rows"] or b["null"]) if saw_banner else 1
    n_blocks += sum(1 for b in blocks if not b["rows"] and not b["null"]) if saw_banner else 0  # empty banner = null block
    return max(1, n_blocks) * max(1, t.block_count)


def shapes(it):
    """Input-only shape features of the serialised table (no answer, no gold): layouts known to be hard to read."""
    table = it["table_serialised"]
    t = parse(table)
    triples, width = t.triples, t.width
    rows = t.data
    cellsx = [p.cell.text for r in rows for p in r if not p.cell.is_filler]
    xyz_vals = [v for r in rows for first, last in triples for p in r
                if first <= p.col <= last and (v := value(p.cell.text)) is not None]
    starts = sorted({p.col for p in t.header})
    stat_cols = [k for k in starts if STAT_COL.search(t.column_text(k)) and not in_blocks(t, k)]
    s = {}
    s["leading partial-span row"] = any(1 < r[0].cell.colspan < width and len(r) > 1 for r in t.body)
    s["packed x y z cell"] = any(a == b for a, b in t.blocks) or any(re.fullmatch(r"[\(\[]?\s*[+\-−_]?\d+(\.\d+)?\s*[,; ]\s*[+\-−_]?\d+(\.\d+)?\s*[,; ]\s*[+\-−_]?\d+(\.\d+)?\s*[\)\]]?", x) for x in cellsx)
    s["decimal-comma cells"] = sum(bool(re.fullmatch(r"[+\-−_]?\d+,\d{1,2}", x)) for x in cellsx) >= 2
    s["footnote letters glued to numbers"] = sum(bool(re.fullmatch(r"[+\-−_]?\d+(\.\d+)?[a-z*†‡§]{1,2}", x)) for x in cellsx) >= 2
    s["underscore or unusual minus"] = bool(re.search(r"(^|[\s|(])[_–‐]\d", table))
    s["coordinate cell above 100 (symbol-as-digit?)"] = any(abs(v) > 100 for v in xyz_vals)
    s["over 60 data rows"] = len(rows) > 60
    s["over 14 columns"] = width > 14
    s["3+ header rows"] = len({p.row for p in t.header}) >= 3
    s["no header row"] = not t.header
    s["ragged rows (missing cells)"] = sum(sum(p.cell.colspan for p in r) < width for r in rows if len(r) > 1) >= 2
    s["BA column just before x"] = any(re.search(r"\b(ba|brodmann)\b", t.column_text(a - 1)) for a, _ in triples)
    s["two or more stat columns"] = len(stat_cols) >= 2
    s["statistic column before x"] = bool(triples) and any(k < triples[0][0] for k in stat_cols)
    s["plus-minus (mean ± SD)"] = "±" in table
    s["transposed (x/y/z as row labels)"] = sum(bool(re.fullmatch(r"\s*[xyz]\s*(\(mm\))?\s*", r[0].cell.text, re.I)) for r in t.rows) >= 2
    body = [tuple(texts(r)) for r in t.body]
    s["duplicate data rows"] = len(body) - len(set(body)) >= 2
    conflicts, labelled = hemisphere_sign_conflicts(it)
    s["hemisphere label contradicts x sign"] = conflicts >= 2 and conflicts * 3 >= labelled
    return s


LEFT = re.compile(r"^(l|lh|left|lt\.?)\b|\b(left|lh)\b|^l[\s.-]", re.I)
RIGHT = re.compile(r"^(r|rh|right|rt\.?)\b|\b(right|rh)\b|^r[\s.-]", re.I)


def hemisphere_sign_conflicts(it):
    """Rows whose hemisphere label disagrees with the sign of x (left with x > 0, right with x < 0), and labelled rows.
    A source that drops minus signs (ACE, symbol-font PDFs) leaves left-hemisphere peaks with positive x."""
    t = parse(it["table_serialised"])
    triples = t.triples
    if not triples:
        return 0, 0
    conflicts = labelled = 0
    side = None
    for r in t.body:
        if t.banner(r):
            text = next(p.cell.text for p in r if not p.cell.is_filler and p.cell.text.strip()).strip()
            side = "L" if LEFT.match(text) and not RIGHT.match(text) else "R" if RIGHT.match(text) and not LEFT.match(text) else None
            continue
        if len(triples) > 1:
            continue  # side-by-side blocks may be left and right columns; skip
        a = triples[0][0]
        x = value(cell_at(r, a))
        if x is None or abs(x) < 4:
            continue
        lab = None
        for text in (p.cell.text for p in r if p.col < a and not p.cell.is_filler and p.cell.text):
            if LEFT.match(text) and not RIGHT.match(text):
                lab = "L"
                break
            if RIGHT.match(text) and not LEFT.match(text):
                lab = "R"
                break
        lab = lab or side
        if lab:
            labelled += 1
            conflicts += (lab == "L" and x > 0) or (lab == "R" and x < 0)
    return conflicts, labelled
