"""Deterministic smells of one table's answer, and shapes of its input, for choosing tables to audit.

Ported unchanged from the auditor bake-off (beast /data2/james/auditor-bakeoff-20261205/flags.py,
2026-12-05): the selector's weights were fit on these features, so a change here is a change to
the selector (refit it with scripts/fit_audit_selector.py and bump `selector.SELECTOR_VERSION`).
`flags` reads only the serialised table, caption, footer and the extraction model's answer;
`shapes` reads only the table.
"""
import collections
import json
import re

NUM = re.compile(r"^[+\-−_]?\d+(?:\.\d+)?$")
NULL_WORDS = re.compile(r"\b(n\.?s\.?|no significant|none|not significant|no suprathreshold|no voxels?)\b", re.I)
CELL_PREFIX = re.compile(r"^#?(?:\^\d+:|<\d+:)*")


def cells(line):
    """Cells of a line with colspans expanded: list of (text, is_header)."""
    out = []
    for raw in line.split("|"):
        raw = raw.strip()
        header = raw.startswith("#")
        m = re.match(r"^#?(?:\^\d+:)?<(\d+):", raw)
        span = int(m.group(1)) if m else 1
        text = CELL_PREFIX.sub("", raw).strip()
        out.append((text, header))
        out.extend([("", header)] * (span - 1))
    return out


def num(text):
    t = text.replace("−", "-").replace("_", "-").replace(" ", "")
    return float(t) if NUM.match(t) else None


def is_header(line, r):
    """Every cell is a header cell, a '~' rowspan placeholder or empty, and at least one is a header."""
    raw = [c.strip() for c in line.split("|")]
    return any(c.startswith("#") for c in raw) and all(c.startswith("#") or c in ("~", "") for c in raw)


def axis(text, a):
    return re.fullmatch(rf"(peak|tal|mni|talairach)?\s*{a}(\s*\(?mm\)?)?", text.lower().strip()) is not None


def parse(table):
    lines = [l for l in table.splitlines() if l.strip()]
    rows = [cells(l) for l in lines]
    width = max(len(r) for r in rows)
    hidx = [i for i, (l, r) in enumerate(zip(lines, rows)) if is_header(l, r)]
    headers = [rows[i] for i in hidx]
    xcols, ycols, zcols, packed = set(), set(), set(), set()
    colname = collections.defaultdict(str)
    prev = None
    for i in hidx:
        r = rows[i]
        offset = 0
        if prev is not None and len(r) < width:
            # a sub-header row lists only the cells under a colspan above it: "#<3:MNI coordinate" then "#X | #Y | #Z"
            spans = [(j, int(m.group(1))) for j, c in enumerate(lines[prev].split("|"))
                     if (m := re.match(r"^\s*#?(?:\^\d+:)?<(\d+):", c))]
            starts, pos = {}, 0
            for c in lines[prev].split("|"):
                m = re.match(r"^\s*#?(?:\^\d+:)?<(\d+):", c)
                n = int(m.group(1)) if m else 1
                if m:
                    starts.setdefault(n, pos)
                pos += n
            offset = starts.get(len(r), 0) if spans else 0
        for j, (t, _) in enumerate(r):
            k = j + offset
            if t:
                colname[k] += " " + t.lower()
            if axis(t, "x"): xcols.add(k)
            if axis(t, "y"): ycols.add(k)
            if axis(t, "z"): zcols.add(k)
            if re.search(r"\bx\W*y\W*z\b|\(x,\s*y,\s*z\)", t.lower()): packed.add(k)
        prev = i
    triples = [(x, x + 1, x + 2) for x in sorted(xcols) if x + 1 in ycols and x + 2 in zcols]
    data, banners = [], 0
    for i, (line, r) in enumerate(zip(lines, rows)):
        if i in hidx:
            continue
        stripped = line.strip()
        if len(r) >= width and re.match(r"^<\d+:", stripped) and stripped.count("|") == 0:
            banners += 1
            data.append(("banner", stripped))
            continue
        data.append(("row", r))
    header_text = " ".join(t for r in headers for t, _ in r).lower()
    return lines, headers, header_text, (triples, sorted(packed), dict(colname), width), data, banners


STAT_COL = re.compile(r"\b(t|z|f)\b|t[-_ ]?(value|score|stat)|z[-_ ]?(value|score|stat)|f[-_ ]?value|statistic")
SIZE_COL = re.compile(r"\b(k|ke|size|extent|voxels?|volume|mm3|mm³|mm\^3|μl|cluster size)\b")
FIRST_NUM = re.compile(r"^[+\-−_]?\d{1,3}(?:,\d{3})+(?!\d)|^[+\-−_]?\d+(?:\.\d+)?")


def cell_value(text):
    m = FIRST_NUM.match(text.strip())
    return float(m.group(0).replace(",", "").replace("−", "-").replace("_", "-")) if m else None


def row_value_checks(cols, data, cpts):
    """Compare each answer point's statistic and cluster size with the cells printed on its own row."""
    triples, _, colname, width = cols
    by_xyz = collections.defaultdict(list)
    for p in cpts:
        if None not in p[:3] and all(isinstance(v, (int, float)) for v in p[:3]):
            by_xyz[tuple(round(float(v), 1) for v in p[:3])].append(p)
    def block_cols(i, pattern):
        a, b, c = triples[i]
        end = triples[i + 1][0] if i + 1 < len(triples) else width
        own = [k for k in range(c + 1, end) if pattern.search(colname.get(k, ""))]
        return own or [k for k in range(0, triples[0][0]) if pattern.search(colname.get(k, ""))]
    out = {"printed stat missing": False, "stat not on its row": False,
           "printed size missing": False, "size not on its row": False}
    for kind, r in data:
        if kind != "row":
            continue
        for i, (a, b, c) in enumerate(triples):
            if c >= len(r):
                continue
            v = [num(r[a][0]), num(r[b][0]), num(r[c][0])]
            if None in v:
                continue
            pts = by_xyz.get(tuple(round(x, 1) for x in v))
            if not pts:
                continue
            for field, pattern, missing, wrong in ((4, STAT_COL, "printed stat missing", "stat not on its row"),
                                                   (5, SIZE_COL, "printed size missing", "size not on its row")):
                vals = [cell_value(r[k][0]) for k in block_cols(i, pattern) if k < len(r)]
                vals = [x for x in vals if x is not None]
                if not vals:
                    continue
                got = [p[field] for p in pts if len(p) > field and p[field] is not None]
                if not got:
                    out[missing] = True
                elif not any(isinstance(g, (int, float)) and any(abs(abs(g) - abs(x)) <= 1e-6 + 1e-3 * abs(x) for x in vals) for g in got):
                    out[wrong] = True
    return out


def table_points(cols, data, table):
    triples, packed = cols[0], cols[1]
    pts = []
    for kind, r in data:
        if kind != "row":
            continue
        for a, b, c in triples:
            if c < len(r):
                v = [num(r[a][0]), num(r[b][0]), num(r[c][0])]
                if None not in v:
                    pts.append(tuple(round(x, 1) for x in v))
        for p in packed:
            if p < len(r):
                v = [num(t) for t in re.findall(r"[+\-−_]?\d+(?:\.\d+)?", r[p][0])]
                if len(v) == 3:
                    pts.append(tuple(round(x, 1) for x in v))
    if not triples and not packed:  # packed coordinates: "(-56, -64, 36)" or "-56, -64, 36" in one cell
        for m in re.finditer(r"[\(\[]?\s*([+\-−_]?\d+(?:\.\d+)?)\s*[,;/ ]\s*([+\-−_]?\d+(?:\.\d+)?)\s*[,;/ ]\s*([+\-−_]?\d+(?:\.\d+)?)\s*[\)\]]?", table):
            v = [num(g) for g in m.groups()]
            if None not in v and all(abs(x) <= 100 for x in v) and m.group(0).count(",") + m.group(0).count(";") >= 2:
                pts.append(tuple(round(x, 1) for x in v))
    return pts


def flags(it):
    table = it["table_serialised"]
    lines, headers, htext, cols, data, banners = parse(table)
    triples = cols[0]
    text = (htext + " " + (it.get("caption") or "") + " " + (it.get("footer") or "")).lower()
    cand = json.loads(it["candidate"])
    analyses = cand.get("analyses") or []
    cpts = [p for a in analyses for p in (a.get("points") or []) if isinstance(p, list) and len(p) >= 3]
    ckeys = collections.Counter(tuple(round(float(v), 1) for v in p[:3]) for p in cpts if None not in p[:3] and all(isinstance(v, (int, float)) for v in p[:3]))
    tpts = table_points(cols, data, table)
    tkeys = collections.Counter(tpts)
    f = {}
    f["unextracted coordinate row"] = bool(tkeys - ckeys)
    f["answer point not on table"] = bool(tkeys) and bool(ckeys - tkeys)
    f["side-by-side coordinate blocks"] = len(triples) > 1
    f["banner rows (group blocks)"] = banners > 0
    f["spanned label cells"] = any(re.match(r"^\^\d+:", c.strip()) for l in lines if not l.strip().startswith("#") for c in l.split("|")[:2])
    rows = [r for k, r in data if k == "row"]
    f["null marker row"] = any(NULL_WORDS.search(" ".join(t for t, _ in r)) for r in rows) or \
        any(k == "banner" and (i + 1 == len(data) or data[i + 1][0] == "banner") for i, (k, _) in enumerate(data))
    f["cluster N rows"] = bool(re.search(r"(^|\|)\s*(<\d+:)?\s*cluster\s*(#|no\.?)?\s*\d", table, re.I | re.M))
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
    f.update(row_value_checks(cols, data, cpts))
    expected = table_blocks(cols, data, rows)
    got = len(analyses)
    f["fewer analyses than table blocks"] = expected is not None and got < expected
    f["more analyses than table blocks"] = expected is not None and got > expected
    labels = label_column_values(cols, rows)
    f["fewer analyses than label-column values"] = labels >= 2 and got < labels
    return f


NOT_LABEL = re.compile(r"region|area|structure|location|anatom|gyrus|label|lobe|\bba\b|brodmann|hem|side|"
                       r"cluster|peak|voxel|size|extent|coordinate|p\b|p-|q\b|fdr|fwe|\b(t|z|f)\b|stat|value|score|roi|network", re.I)


def label_column_values(cols, rows):
    """Most distinct values in a categorical column (group, direction, condition, measure) that repeats down the
    table: short non-numeric cells, 2-8 distinct values, at least one value on two or more rows. 0 when none."""
    triples, _, colname, width = cols
    if not triples:
        return 0
    coord_cols = {k for t in triples for k in t}
    best = 0
    for k in range(width):
        if k in coord_cols or NOT_LABEL.search(colname.get(k, "")) or not colname.get(k):
            continue
        vals = [r[k][0] for r in rows if k < len(r) and r[k][0] and r[k][0] != "~"]
        if len(vals) < 3 or any(num(v) is not None or len(v) > 30 for v in vals):
            continue
        c = collections.Counter(vals)
        if 2 <= len(c) <= 8 and max(c.values()) >= 2:
            best = max(best, len(c))
    return best


SUB_BANNER = re.compile(r"^(left|right|bilateral|midline|inter-?hemispheric|l|r|lh|rh|left hemisphere|right hemisphere|"
                        r"(frontal|parietal|temporal|occipital|limbic|insular?|subcortical|cortical|cerebell\w*)( lobe)?)\b", re.I)


def table_blocks(cols, data, rows):
    """How many analyses the layout implies: blocks under banner rows (a banner with no coordinate rows under it
    still counts when the next row is another top-level banner or a null marker), times side-by-side coordinate
    blocks. Hemisphere and lobe banners are sub-banners, not blocks. None when the layout says nothing."""
    triples = cols[0]
    blocks, current, saw_banner = [], None, False
    for k, r in data:
        if k == "banner":
            text = CELL_PREFIX.sub("", r).strip()
            if SUB_BANNER.match(text):
                continue
            saw_banner = True
            current = {"rows": 0, "null": False}
            blocks.append(current)
        elif current is not None:
            if NULL_WORDS.search(" ".join(t for t, _ in r)):
                current["null"] = True
            elif any(num(t) is not None for t, _ in r):
                current["rows"] += 1
    if not saw_banner and len(triples) < 2:
        return None
    n_blocks = sum(1 for b in blocks if b["rows"] or b["null"]) if saw_banner else 1
    n_blocks += sum(1 for b in blocks if not b["rows"] and not b["null"]) if saw_banner else 0  # empty banner = null block
    return max(1, n_blocks) * max(1, len(triples))


def shapes(it):
    """Input-only shape features of the serialised table (no answer, no gold): layouts known to be hard to read."""
    table = it["table_serialised"]
    lines, headers, htext, cols, data, banners = parse(table)
    triples, packed, colname, width = cols
    rows = [r for k, r in data if k == "row"]
    raw_rows = [l for i, l in enumerate(lines) if not is_header(l, None)]
    cellsx = [t for r in rows for t, _ in r]
    xyz = [r[k][0] for r in rows for a, b, c in triples for k in (a, b, c) if c < len(r)]
    xyz_vals = [v for v in (num(t) for t in xyz) if v is not None]
    stat_cols = [k for k, n in colname.items() if STAT_COL.search(n) and not any(k in t for t in triples)]
    s = {}
    s["leading partial-span row"] = any(re.match(r"^<(\d+):", l.strip()) and int(re.match(r"^<(\d+):", l.strip()).group(1)) < width
                                        and l.count("|") > 0 for l in raw_rows)
    s["packed x y z cell"] = bool(packed) or any(re.fullmatch(r"[\(\[]?\s*[+\-−_]?\d+(\.\d+)?\s*[,; ]\s*[+\-−_]?\d+(\.\d+)?\s*[,; ]\s*[+\-−_]?\d+(\.\d+)?\s*[\)\]]?", t) for t in cellsx)
    s["decimal-comma cells"] = sum(bool(re.fullmatch(r"[+\-−_]?\d+,\d{1,2}", t)) for t in cellsx) >= 2
    s["footnote letters glued to numbers"] = sum(bool(re.fullmatch(r"[+\-−_]?\d+(\.\d+)?[a-z*†‡§]{1,2}", t)) for t in cellsx) >= 2
    s["underscore or unusual minus"] = bool(re.search(r"(^|[\s|(])[_–‐]\d", table))
    s["coordinate cell above 100 (symbol-as-digit?)"] = any(abs(v) > 100 for v in xyz_vals)
    s["over 60 data rows"] = len(rows) > 60
    s["over 14 columns"] = width > 14
    s["3+ header rows"] = len(headers) >= 3
    s["no header row"] = not headers
    s["ragged rows (missing cells)"] = sum(len(r) < width for k, r in data if k == "row" and len(r) > 1) >= 2
    s["BA column just before x"] = any(re.search(r"\b(ba|brodmann)\b", colname.get(a - 1, "")) for a, _, _ in triples)
    s["two or more stat columns"] = len(stat_cols) >= 2
    s["statistic column before x"] = bool(triples) and any(k < triples[0][0] for k in stat_cols)
    s["plus-minus (mean ± SD)"] = "±" in table
    s["transposed (x/y/z as row labels)"] = sum(bool(re.match(r"^#?\s*[xyz]\s*(\(mm\))?\s*\|", l.strip(), re.I)) for l in lines) >= 2
    s["duplicate data rows"] = len(raw_rows) - len(set(raw_rows)) >= 2
    conflicts, labelled = hemisphere_sign_conflicts(it)
    s["hemisphere label contradicts x sign"] = conflicts >= 2 and conflicts * 3 >= labelled
    return s


LEFT = re.compile(r"^(l|lh|left|lt\.?)\b|\b(left|lh)\b|^l[\s.-]", re.I)
RIGHT = re.compile(r"^(r|rh|right|rt\.?)\b|\b(right|rh)\b|^r[\s.-]", re.I)


def hemisphere_sign_conflicts(it):
    """Rows whose hemisphere label disagrees with the sign of x (left with x > 0, right with x < 0), and labelled rows.
    A source that drops minus signs (ACE, symbol-font PDFs) leaves left-hemisphere peaks with positive x."""
    lines, headers, htext, cols, data, banners = parse(it["table_serialised"])
    triples = cols[0]
    if not triples:
        return 0, 0
    conflicts = labelled = 0
    side = None
    for k, r in data:
        if k == "banner":
            t = CELL_PREFIX.sub("", r).strip()
            side = "L" if LEFT.match(t) and not RIGHT.match(t) else "R" if RIGHT.match(t) and not LEFT.match(t) else None
            continue
        if len(triples) > 1:
            continue  # side-by-side blocks may be left and right columns; skip
        a = triples[0][0]
        if a >= len(r):
            continue
        x = num(r[a][0])
        if x is None or abs(x) < 4:
            continue
        cells = [t for j, (t, _) in enumerate(r) if j < a and t]
        lab = None
        for t in cells:
            if LEFT.match(t) and not RIGHT.match(t):
                lab = "L"
                break
            if RIGHT.match(t) and not LEFT.match(t):
                lab = "R"
                break
        lab = lab or side
        if lab:
            labelled += 1
            conflicts += (lab == "L" and x > 0) or (lab == "R" and x < 0)
    return conflicts, labelled
