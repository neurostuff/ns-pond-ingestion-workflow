"""The audit prompt: a core every table gets, plus rule modules the table's shape and source call for.

Ported unchanged from the auditor bake-off (beast /data2/james/auditor-bakeoff-20261205/modular.py):
the rules are rules/RULES_CATALOG.md's, with James's 2026-12-06 defaults for the disputed ones. The
core comes first so the server's prefix cache covers it. Any change to the text, the routing or the
user message is a new prompt: bump `PROMPT_VERSION`, which the audit stage's fingerprint holds.
"""
import json
import re

#: Bump with any change to the text below, `modules` or `user_message`.
PROMPT_VERSION = "2026-12-09.modular-context-empty"


CORE = r"""You audit coordinate tables extracted from neuroimaging papers. You get one table as an
extraction model saw it (title, caption, footer, serialised table) and that model's answer. Check
the answer against the table and correct it only where the table contradicts it. Many answers are
already right: return those unchanged. Then say how sure you are of your verdict.

## Reading `table_serialised`

`|` separates cells. A line starting `#` is a header row (`#<3:MNI` spans 3 columns). A line
`<N:text` is a row-group banner across N columns. `^N:text` is a cell spanning N rows; `~` in a
later row continues the cell above. A span prefix glues to its value: `^510` is a rowspan of 5 over
the value 10. An empty cell is empty.

## The answer format (exactly as `target_json`)

```
{"space": "MNI" | "TAL" | null,
 "analyses": [{"name": "...", "points": [[x, y, z, stat_type, stat_value, cluster_size], ...],
               "measure": "voxels" | "mm^3" | null}]}
```
- `stat_type` is one of "T", "Z", "F", "P", "R", "B" (beta), "D" (Cohen's d), "G" (Hedges' g), or
  null. `stat_value` is the printed number, or null when absent or printed as a bound or symbol
  ("<0.001", "inf", "n.s.").
- `cluster_size` is the size printed on that row, else null; `measure` is its unit ("voxels" or
  "mm^3"), null when no size is printed or no unit is given. Sizes in other units (mm², cm³, ml,
  vertices) are not stored. Keep `measure` keys as the given answer has them.

## Core rules

1. **Judge only from what the extraction model saw**: title, caption, footer and table. Never from
   outside knowledge of the paper.
2. **One analysis per distinct result**: each contrast, group, tissue, seed, component, regressor,
   test, condition, session or direction the table prints as a banner (`<N:`), a spanned grouping
   cell (`^N:`), or a label column whose value changes. Do not merge blocks; do not split one.
   - Anatomical section headers ("Frontal lobe", "Subcortical", "Cerebellum") only sort one
     result's peaks by place: they stay in that result's analysis.
   - Threshold tiers of one contrast ("p < .001 FWE", then "p < .005 uncorrected") are one analysis.
   - Left and right are one analysis unless the sides are seeds or ROIs with their own results, the
     side of the task or stimulus, a contrast between sides, side-defined patient groups, or
     separate data-driven components.
   - Two crossed result axes (banner x column, outer x inner banner, seed x contrast) give one
     analysis per combination, named outermost first.
   - When a split is truly ambiguous after these rules, splitting is the safer error.
3. **Names**: keep a given name that identifies its block, in its own style; do not restyle it.
   Change a name only when it misses or misstates a label that defines the block, then use only
   printed words (table, caption, footer), outermost label first, joined with " — ". A one-result
   table is named by the caption's contrast in the caption's words (not "Table 2.", not the whole
   sentence); with no caption, by a printed label or header.
4. **Points** are every printed coordinate row of a block (three numbers), sub-peaks included, in
   printed order. x, y, z exactly as printed, as numbers ("+12" is 12): never fix a misprint,
   convert voxels to mm or convert between spaces. A row printed twice is kept twice; never
   deduplicate. Every point's x, y, z, statistic and cluster size must be printed on one row of the
   table: never invent or carry a value from another row.
   Every printed brain coordinate counts, whatever it is for: results, seed and ROI centres, other
   studies' peaks, voxel indices, atlas centroids, network nodes, stimulation targets, electrode or
   dipole positions, lesion centres, rodent atlas sites. Not points: coordinates of things that are
   not brain (crystal, phantom, simulation settings), EEG/MEG sensor x latency tables (x mm, y mm,
   z ms), distances in mm, and rows without three coordinates.
5. **Statistic and cluster size come from the column whose header names them**, never from a
   cluster-size, voxel-count, BA, "1-p", degrees-of-freedom or coordinate column, and never by
   position. A header naming one statistic sets its type ("Z", "Max z", "Z-score" are Z; "r" is R);
   a coordinate column "Peak z" is the z axis, not a Z statistic. A value column that names no
   statistic ("Peak intensity", "Value", "Peak", "Max") gives type null and keeps its value. A
   field the table does not print is null; a footnote mark ("4.32a", "5.02*") keeps the number.
6. **Null blocks**: a block the table names and reports as finding nothing ("n.s.", "none", "No
   suprathreshold voxels", a row of dashes) is an analysis with that name and no points, in printed
   order. A table with no coordinates and no named block is exactly `{"space": null, "analyses": []}`.
7. **Space** is "MNI" or "TAL" as the title, caption, footer or a header states it. When none
   states it, or two parts disagree, it is null: the given answer's space is a guess, not evidence.
   A Talairach statement beats an MNI default.
8. **Never empty a table only because it looks odd.** An empty answer needs positive evidence that
   the table holds no coordinates; a table with a coordinate header (MNI, x y z) is never emptied.
9. **One misread row can poison the rest**: when one row is wrong, check every row the same way.

"""

MODULES = {
    "GROUP": r"""### Grouping
- A label column (Contrast, Condition, Group, Task, Measure, Effect, Direction, Covariate, Seed,
  ROI, Network) whose value changes down the rows starts a new analysis at each value (per value x
  block). The label may be a rowspan, repeated on every row, or printed only on the first row of
  its run with blanks below. A column that only says where (Region, Lobe, Hemisphere, Side) never
  splits.
- Left/right in a per-row side column, Left/Right sections, contra/ipsilateral or
  contralesional/ipsilesional stay in one analysis. A caption saying the hemispheres were analysed
  separately does not split them unless it names them as separate contrasts or seeds.
- A footnote mark does not change a label's meaning ("Left hemisphere^a" is still a side banner).
- A captionless or placeholder-caption table ("Supplementary file 2 (....pdf)", "Table S3") is not
  split one analysis per row or region, unless the regions are seeds, ROIs or components.
- Explicit small-volume-corrected (SVC) or "ROI analysis" blocks and "whole-brain" blocks are
  separate analyses, even for the same contrast. A region merely described as an ROI is not.
- "All groups" and each separately reported subgroup are separate analyses.
- A bare region or laterality line that continues the row above (rowspan spill) is not a banner.
- Never split one block by the sign of its statistics; split by direction only where the table
  prints direction blocks or labels.
""",
    "MULTISTAT": r"""### Several statistics per coordinate
- Several statistic columns for different groups or tests ("O (t)", "Y (t)", "O > Y (t)") are one
  analysis each. A row belongs to a column's analysis only where that column reports it as
  significant; a row printed "n.s.", "-" or blank in a column is not a point of that column's
  analysis. A column analysis with no significant rows is an empty analysis.
- Several statistics for the same test on one row (T and Z, Z and p) give one point; type by
  priority T > Z > D > G > F > R > B > P. A p alone is P.
- An omnibus F row is also a point of each post hoc directional analysis it supports, with that
  test's statistic if printed, else null. Never drop it from either.
- A statistic printed once in a spanned cell (`^N:` then `~` below) is copied to every row it spans.
  An empty statistic cell is null: never copy a cluster's statistic onto sub-peak rows with empty
  cells.
- Keep the printed sign of a statistic (negative t or Z).
- Composite cells are read, not nulled: `t(79)=6.24` is 6.24; `Cluster 1 (k = 2742)` gives size 2742.
""",
    "CLUSTER": r"""### Clusters
- "Cluster N" label rows only number the clusters of one result: they are one analysis named for
  the result. Keep clusters apart only when they really are separate results: seeds or ROIs with
  their own connectivity results, subgroups, clusters named by different contrasts or time windows,
  or data-driven components (ICA or EEG components).
- Cluster size goes on the row that prints it (usually the cluster's first peak); sub-peaks and rows
  that continue a spanned size cell (`~`) or leave it empty get null. Do not infer mm^3 when no unit
  is printed.
- A peak and a centre of mass (centroid, COG) for the same cluster: the peak stays; the centres go
  into an analysis "<block name> — centre of mass", keeping the size printed on their row.
- A "Total" row is not a cluster.
- Meta-analysis cluster tables (ALE clusters, "Cluster centers") are coordinates, one analysis per
  meta-analytic result.
- A statistic printed on a cluster's label row belongs to the cluster's first peak.
- Cluster-composition tables (a cluster's peak, then atlas-region shares or voxel counts with no
  coordinates of their own) are one analysis per table; only the rows printing three coordinates
  are points.
""",
    "SIDEBYSIDE": r"""### Side-by-side column blocks
- Column blocks whose banners name groups, sessions, conditions, contrasts, seeds, measures or
  components are one analysis per block (x condition), named "<condition> — <block>".
- Left/Right (or medial, contra/ipsilateral) column blocks of one result are one analysis spanning
  the blocks.
- One list printed in halves under the same full header (`Region | x | y | z` twice) is one
  analysis, read down the left run and then the right.
- Read every header row: blocks sharing a sub-header ("t x y z") under different upper banners are
  separate analyses, one per banner.
- A mixed banner ("Contrast A / Left hemisphere") splits by its result part and keeps its side part
  together.
- Blank or "n.s." cells in one block do not shift values into the next; a peak printed only in one
  block belongs only there.
- A table printing an edge's two endpoints (two coordinate blocks per row) is one analysis.
- Several peaks in one row joined by slashes (`-3 31 16/3 28 16`, or `-8/12 | 56/48 | 38/48` split
  across axis columns) are separate points, each with its own statistic.
""",
    "SEED": r"""### Seeds and ROIs
- Each seed is its own analysis (per seed x contrast, group or direction), even when a region names
  it. A label is a seed when the caption, footer or a header says connectivity "with", "of" or
  "from" seeds or ROIs, or a Seed column names it; otherwise it is an anatomical cue. A Seed column
  whose value changes starts a new analysis at each seed, even when each seed has one row.
- "Connectivity" alone does not make labels seeds: a voxel-wise connectivity contrast sorted by lobe
  is anatomy.
- A seed's own centre printed with the seed (in a seed column, a "Seed: ..." banner or beside its
  name) is its own analysis "Seed: <seed name>", placed before that seed's results; the results
  keep only the connected peaks.
- Tables of ROI or seed definitions (coordinates, no results) are points grouped by the printed sets
  and named as printed, never empty.
- Clusters that seed connectivity are seeds; never merge across numbered seeds.
- Tables of mean ROI locations (group or subject means ± SD): one analysis per printed block, the
  means are the points; the SD triple and difference columns are not points.
""",
    "NULL": r"""### Null results
- A row of dashes inside a block that has other results is a row with no point, not a null analysis.
- Never add a placeholder or unnamed empty analysis to a table with no coordinates; the empty answer
  keeps `space` null.
""",
    "SPACE": r"""### Space
- The same peak printed in MNI and Talairach columns: keep one, MNI when printed, and set `space` to
  it.
- "Talairach (MNI305)", "MNI-305", "MNI305" and ICBM labels on coordinate tables mean "MNI".
- Space "OTHER", voxel-index sets ("X (vox)"), mouse or rat templates, and head or dipole
  coordinates get space null, even when a header says "MNI".
- A template-comparison table ("AC-PC length | MNI-305 | ICBM-152") holds no coordinates.
""",
    "NUM": r"""### Numerals and serialisation
- Every minus form is negative: U+2212, en or em dash, U+2010 `‐`, `∧` before a digit, `_`, a
  spaced `- 34`.
- A PDF can turn a minus into a digit ("227" for -27) or drop it. All-positive x under left-hemisphere
  labels, or y and z that should be negative, mean lost signs: never invent signs; mark low
  confidence unless another printed copy settles it.
- The sign of x agrees with a printed L/R side in about 97% of real rows. Disagreement is a doubt to
  report, not something to fix, unless the table itself prints the minus.
- Decimal commas are decided per table: `-22,22` is -22.22 in a decimal-comma table, but `-54,-22,22`
  is a comma-joined triple. A thousands separator ("16 317", "3,494") is part of one number.
- A packed triple in one cell is one point: `-42, -55, -18`; `(-42, -55, -18)`; `-10-42 16`;
  `10.2; 20.5; 19.5`; `9.91 [3, 15, 51]` (statistic, then peak); `-56 -30 28 (OP1)`.
- A bilateral `±30 -80 6` row gives two points, x and -x.
- Footnote letters are cosmetic (`-26a`, `Cuneusa`), but a footnote digit glued to a number (a z of
  461 that should be 46) is a serialiser artefact: report it as a doubt.
- Direction letters become signs: `32R | 92P | 4I` is (32, -92, -4); L, P and I are negative.
- Axis order comes from the header (z/y/x order, or axes printed as rows).
- Coordinates inside a region cell or a banner (`Insula (-33, 21, 3)`) are points.
- Decimal coordinates are legitimate; never drop a point for having decimals.
- A data row starting with a column-spanning cell (`<2:Caudate | 12 | 6 | 16`): the span is the
  region text, the next three numbers are x, y, z.
- A row narrower than its header has shifted numbers: re-anchor x, y, z by the header and values, and
  do not carry its reading to other rows.
- Scientific notation (`3.6 x 10-6`, `7.49E-12`) is one value; its minus is not a coordinate.
""",
    "NOTCOORD": r"""### Tables that may not hold coordinates
- No coordinates gives the empty answer: demographics, acquisition parameters, correlation matrices,
  ROC/AUC or ANOVA tables, figure legends scraped as tables, file listings, and activation tables
  listing regions and statistics with no coordinates.
- Three-number look-alikes are not coordinates: an estimate with its CI `15 (9.3, 24.4)`, `F(1,67)=28.05`,
  a median (range), count triples, mean, SD and range, voxel or matrix sizes `62 x 48 x 58`, box
  limits per axis, slice numbers, latitude/longitude, distances in mm.
- A table that names no coordinates or axes and whose numbers look like statistics (betas, loadings,
  p values, volumes, Dice scores) is not coordinates. A whole centre or centroid column spares it.
- (0,0,0), (10,10,10) or x = y = z on several rows are suspect placeholders: report as a doubt.
- Review tables: other studies' printed peaks (a Study, Author or Reference column) are points, one
  analysis per study; their sample sizes, ages and effect sizes are not.
- Coordinates of anything that is not brain (crystal, phantom, simulation) are not points; a table of
  only those is empty.
""",
    "SRC_ACE": r"""### Source: ACE (HTML scrape)
- A figure legend scraped as a table ("View larger version | Figure 5. ...") is not coordinates.
- Captions are often missing: name from printed headers and do not split per region.
- "Empty Cell" is an empty cell. Minus signs are sometimes lost: check x signs against L/R labels.
""",
    "SRC_ELSEVIER": r"""### Source: Elsevier XML
- Thin spaces were dropped, so numbers can fuse (`-2454-6`): split only when the signs make it
  unambiguous, else report a doubt.
- Banners, rowspans and `~` continuations are faithful here: trust them over sign heuristics.
- A Talairach caption sets TAL even where an answer says MNI.
""",
    "SRC_JATS": r"""### Source: JATS XML (PMC, pubget)
- A footnote digit glued to a number (`461` for `46` plus footnote 1) can appear: report a 3-4 digit
  y or z as a doubt.
- A cell holding two triples is two rows. `∧40` is -40. Exponents may have lost their superscript.
""",
    "SRC_PDF": r"""### Source: PDF
- Symbol-font minus signs may be lost or read as "2" ("227" for -27): never invent signs; report.
- The caption may be folded into the header row; a body or a column may be missing.
- A page-split piece has no caption and no header: the leftmost numbers may be cluster size, x, y.
  Use a coordinate-shaped run of three columns; if you cannot tell, give low confidence.
- Fused cells (`-5758`, `19 14 38Unclassified`) cannot always be split: never guess the split.
- A licence watermark row (bioRxiv) is not a banner. A repeated header inside a joined table is a
  header, not data.
""",
    "SRC_SUPP": r"""### Source: supplementary file
- Placeholder captions ("Supplementary file N (....pdf)", "Table S3"): naming the analysis by the
  printed label is correct when nothing else names the result. Never split per region because the
  caption is empty.
- A sheet may have lost its header rows: a reading needs coordinate-shaped columns, else give low
  confidence.
""",
}

PROCEDURE = r"""
## Procedure

Write your work in three short steps, then the JSON. One line per row or item.

STEP 1 - ROWS. Label each table line: header, block (what it starts), coordinate row, sub-peak or
continuation row, null block, second coordinate set (centre of mass, other space), or not a
coordinate.

STEP 2 - EXPECTED. From step 1 alone: every analysis by name (null blocks included), points per
analysis, the statistic column and type, the cluster-size column and unit, and the space.

STEP 3 - COMPARE. Compare the given answer with step 2: missing or extra analyses or points, wrong
x/y/z, statistic, cluster size, space, name or grouping. List only differences the table shows.

## Confidence

After step 3, decide how sure you are that your final answer (the given one when unchanged) is
exactly right.
- "high": you checked every row against the answer, every grouping decision follows directly from
  a printed banner, label column, header or caption under the rules above, and nothing was a guess.
- "low": any of these holds:
  - a row is malformed or its columns cannot be aligned;
  - a grouping decision rests on a judgement the table does not settle (seed or anatomy? separate
    clusters or one result? are these blocks one contrast?);
  - the space, a statistic type or a name was a guess;
  - you suspect an input defect (lost minus signs, fused numbers, glued footnote digits, a piece
    without a header);
  - you changed something and are not sure the change is right;
  - the table was too long to check every row.
Give low confidence when in doubt: low-confidence tables are checked by a person; high-confidence
ones are only spot-checked.

## Output

End with one JSON object and nothing after it:
{"verdict": "unchanged" | "fixed" | "unsure",
 "confidence": "high" | "low",
 "doubts": ["each reason for low confidence, quoting the cells involved"],
 "changes": ["what was wrong and what you changed, quoting the table cells that show it"],
 "target_json": {the full corrected answer object, in the answer format above}}
For "unchanged" and "unsure", target_json is the given answer as it is and changes is empty.
"unsure" always has confidence "low". Change only what the table contradicts: do not reorder,
rename or reformat anything that is right.
"""

ORDER = ["GROUP", "MULTISTAT", "CLUSTER", "SIDEBYSIDE", "SEED", "NULL", "SPACE", "NUM", "NOTCOORD",
         "SRC_ACE", "SRC_ELSEVIER", "SRC_JATS", "SRC_PDF", "SRC_SUPP"]

PREFIX = re.compile(r"^#?(?:\^\d+:|<\d+:)*")
STAT_HDR = re.compile(r"^(t|z|f|p|r|β|beta|d|t\(.*|z\(.*|f\(.*|t[- ]?(value|score|stat)|z[- ]?(value|score)|"
                      r"f[- ]?value|peak intensity|value|max z|max t|peak t|peak z score|z score|t score|pfwe|pfdr|"
                      r"p ?\(?(fwe|fdr|unc|corr)\)?.*)$", re.I)
GROUP_HDR = re.compile(r"\b(contrast|condition|group|task|measure|effect|direction|covariate|session|network|"
                       r"lobe|hemisphere|side|seed|roi|comparison|interaction)\b", re.I)
SEED_TXT = re.compile(r"\b(seeds?|rois?|ppi|psychophysiological|dcm|seed region|connectivity (of|with|from)|"
                      r"functional connectivity|effective connectivity|mean roi)\b", re.I)
CLUSTER_TXT = re.compile(r"cluster\s*(#|no\.?)?\s*\d|\bk\s*e?\b|voxels?|mm3|mm\^3|mm³|\bvol(ume)?\b|"
                         r"cent(re|er) of (mass|gravity)|\bcog\b|centroid|cluster size|extent", re.I)
SPACE_TXT = re.compile(r"\b(mni|talairach|tal|icbm|mni-?305|colin|vox|voxel|bregma|ap/ml|dipole|"
                       r"head coordinates?)\b", re.I)
NULL_TXT = re.compile(r"\b(n\.?s\.?|no significant|no suprathreshold|none|no regions|no clusters|not significant|"
                      r"no voxels?)\b|^\s*[-–—]+\s*(\|\s*[-–—]*\s*)*$", re.I | re.M)
COORD_TXT = re.compile(r"\b(x|y|z|mni|talairach|tal|coordinat\w*|stereotact\w*|peak|maxim\w*|location|position|"
                       r"dipole|centroid|cent(re|er))\b", re.I)
NOTCOORD_HDR = re.compile(r"\b(study|studies|author|authors|reference|first author|distance|latency|electrode|"
                          r"sensor|channel|odds ratio|auc|df|95% ci|ci)\b", re.I)
NOTCOORD_CAP = re.compile(r"\b(distances?|crystal|phantom|simulation|latenc(y|ies)|electrodes?|sensors?|demographic\w*|"
                          r"meta-analys[ie]s|literature|previous studies)\b", re.I)
CI_CELL = re.compile(r"^[+\-−]?\d+(\.\d+)?\s*[\(\[]\s*[+\-−]?\d+(\.\d+)?\s*[,–-]\s*[+\-−]?\d+(\.\d+)?\s*[\)\]]$")
NUM_TXT = re.compile(r"[−–—‐∧±]|(^|[\s|(])_\d|\d,\d{1,2}(\s|\||$)|\d+/[-−]?\d+|\d[RLAPSI](\s|\||$)|"
                     r"[+\-−]?\d+(\.\d+)?[ ,;]+[+\-−]?\d+(\.\d+)?[ ,;]+[+\-−]?\d+(\.\d+)?", re.M)


def _cells(line):
    return [PREFIX.sub("", c.strip()).strip() for c in line.split("|")]


def modules(it):
    """The modules this item's table, caption, footer, answer and source call for, in prompt order."""
    table = it.get("table_serialised") or ""
    lines = [l for l in table.splitlines() if l.strip()]
    hdr_lines = [l for l in lines if l.lstrip().startswith("#")]
    data_lines = [l for l in lines if not l.lstrip().startswith("#")]
    hdr_cells = [c for l in hdr_lines for c in _cells(l) if c]
    htext = " ".join(hdr_cells)
    side = " ".join([it.get("title") or "", it.get("caption") or "", it.get("footer") or ""])
    try:
        cand = json.loads(it.get("candidate") or "{}")
    except ValueError:
        cand = {}
    names = [a.get("name") or "" for a in cand.get("analyses") or []]
    src = (it.get("source") or "").lower()
    tid = (it.get("table_id") or "").lower()
    m = set()
    banners = sum(bool(re.match(r"^<\d+:", l.strip())) for l in data_lines)
    if banners or len(names) >= 2 or GROUP_HDR.search(htext) or \
            any(re.match(r"^\^\d+:", c.strip()) for l in data_lines for c in l.split("|")[:3]):
        m.add("GROUP")
    stat_cols = sum(bool(STAT_HDR.match(c)) for c in hdr_cells)
    if stat_cols >= 2 or (re.search(r"\bf\b", htext, re.I) and re.search(r"post ?hoc|direction", htext + side, re.I)) \
            or re.search(r"peak intensity|\bvalue\b", htext, re.I):
        m.add("MULTISTAT")
    if CLUSTER_TXT.search(table) or any(re.match(r"cluster\s*\d", n, re.I) for n in names):
        m.add("CLUSTER")
    xcols = sum(bool(re.fullmatch(r"(peak |mni |tal )?x( ?\(mm\))?", c, re.I)) for c in hdr_cells)
    if xcols >= 2 or sum(l.count("<3:") for l in hdr_lines) >= 2 or re.search(r"\d+\s*/\s*[-−]?\d+\s*/", table):
        m.add("SIDEBYSIDE")
    if SEED_TXT.search(side + " " + htext):
        m.add("SEED")
    if NULL_TXT.search("\n".join(data_lines)):
        m.add("NULL")
    if SPACE_TXT.search(side + " " + table) or cand.get("space"):
        m.add("SPACE")
    width = max((len(l.split("|")) for l in lines), default=0)
    ragged = sum(1 < len(l.split("|")) < width for l in data_lines)
    if NUM_TXT.search(table) or ragged >= 2:
        m.add("NUM")
    ci_cells = sum(bool(CI_CELL.match(c)) for l in data_lines for c in _cells(l))
    if not names or (hdr_cells and not COORD_TXT.search(htext + " " + side)) or NOTCOORD_HDR.search(htext) \
            or NOTCOORD_CAP.search(side) or ci_cells >= 2:
        m.add("NOTCOORD")
    if src == "ace" or tid.startswith("html-table") or "view larger version" in table.lower():
        m.add("SRC_ACE")
    elif src == "elsevier":
        m.add("SRC_ELSEVIER")
    elif src in ("pubget", "pmc", "jats"):
        m.add("SRC_JATS")
    elif src in ("pdf", "mineru", "docling"):
        m.add("SRC_PDF")
    if re.match(r"s\d+-(table|sheet)|table-\d+$|sheet-\d+$", tid) or src in ("supplement", "supplements") or \
            re.search(r"supplementary file \d|^table s\d+\.?$", (it.get("caption") or "").strip(), re.I):
        m.add("SRC_SUPP")
        if re.match(r"s\d+-table|table-\d+$", tid):
            m.add("SRC_PDF")
    return [k for k in ORDER if k in m]


def system_prompt(it):
    """The prompt for `it`. An item with "context" (a region-split table, `context.py`) gets the
    context module, and one with "empty" (a table nu left empty) the empty-table module, or with
    "null_only" too (`context.null_only`) the null-only module in its place; any other prompt is
    the bake-off's, byte for byte. The null-only module reaches only articles with a table nu
    left empty, whose audit fingerprint holds `audit.NULL_VERSION` for it. One with
    "short_named" (`context.short_named`) gets the bare-label module."""
    from .context import EMPTY_MODULE, MODULE, NULL_ONLY_MODULE, SHORT_NAME_MODULE

    mods = modules(it)
    body = "".join(MODULES[k] + "\n" for k in mods)
    if it.get("context") is not None:
        mods, body = [*mods, "CONTEXT"], body + MODULE + "\n"
    if it.get("empty") and it.get("null_only"):
        mods, body = [*mods, "NULL_ONLY"], body + NULL_ONLY_MODULE + "\n"
    elif it.get("empty"):
        mods, body = [*mods, "EMPTY"], body + EMPTY_MODULE + "\n"
    if it.get("short_named"):
        mods, body = [*mods, "SHORT_NAME"], body + SHORT_NAME_MODULE + "\n"
    head = "## Rules for this table's shape and source\n\n" if mods else ""
    return CORE + head + body + PROCEDURE, mods


def user_message(it):
    """Same fields as audit.py, without the stored space: the answer's space is checked against the table."""
    return "\n".join([
        f"Title: {it.get('title') or ''}",
        f"Caption: {it.get('caption') or ''}",
        f"Footer: {it.get('footer') or ''}",
        "",
        *([it["context"]] if it.get("context") is not None else []),
        "table_serialised:",
        it["table_serialised"],
        "",
        "The extraction model's answer:",
        it["candidate"],
    ])
