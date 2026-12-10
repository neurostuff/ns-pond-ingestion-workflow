"""The prose audit prompt: a core for passages, plus the table prompt's modules that apply.

The answer format, the rule modules (`table_audit.prompt.MODULES`) and the output are the table
audit's, so its reply parsing (`table_audit.reply`) reads these replies too; the core and the
procedure are written for a passage of running text. Any change to the text, the routing or the
user message is a new prompt: bump `PROMPT_VERSION`, which the prose audit's fingerprint holds
(with the table prompt's, whose modules it reuses).
"""

from __future__ import annotations

import re
from typing import Any, Dict, List, Tuple

from ingestion_workflow.services.table_audit import prompt as table

#: Bump with any change to the text below, `modules` or `user_message`.
PROMPT_VERSION = "2026-12-09.prose"

#: The table prompt's answer format, word for word: one format for both audits.
FORMAT = table.CORE[table.CORE.index("## The answer format"):table.CORE.index("## Core rules")]

CORE = r"""You audit coordinates extracted from a passage of a neuroimaging paper's text. You get the
paper's title, the passage's section heading, the passage, the text just before and after it, the
paper's methods sentences on seeds, ROIs or sides, and an extraction model's answer for the
passage. Check the answer against the passage and correct it only where the passage contradicts
it. Many answers are already right: return those unchanged. Then say how sure you are of your
verdict.

""" + FORMAT + r"""## Core rules

1. **Points come from the passage only.** Every point's x, y, z, statistic and cluster size must
   be printed in the passage itself, x, y, z in that order. The text before and after the passage,
   the methods and any other context only help decide what the passage's points are and how they
   group: they never add, move or change a point.
2. **Every printed brain coordinate counts**, whatever it is for: results, seed and ROI centres,
   other studies' peaks, atlas centroids, stimulation targets, lesion centres. Not points: voxel
   sizes and resolutions ("3 × 3 × 3 mm"), matrix or image dimensions, smoothing kernels, ranges,
   distances in mm, and triples that are not three coordinates of one location.
3. **x, y, z exactly as printed**, as numbers ("+12" is 12, "−42" is -42): never fix a misprint,
   convert voxels to mm or convert between spaces, and never change a sign the passage prints. A
   point printed twice for two results is kept in each.
4. **One analysis per distinct result**: each contrast, group, seed, condition, session,
   threshold variant or direction the passage reports peaks for. Peaks the passage lists for one
   result ("in the left SFG (...) and IPL (...)") are one analysis; regions and sides only say
   where one result's peaks lie. Do not merge results the passage keeps apart; do not split one.
5. **Names**: keep a given name that identifies its result, in its own style. Change a name only
   when it misses or misstates what defines the result, then use the passage's own words.
6. **Statistic and cluster size** are the ones printed with that point ("t = 4.2", "Z = 3.7",
   "peak F = 14.25", "k = 19", "cluster size = 19 voxels"); a field the passage does not print for
   the point is null. Never carry a value from another point.
7. **Null results**: a result the passage names and reports finding nothing for is an analysis
   with that name and no points. Never add a placeholder analysis.
8. **Space** is "MNI" or "TAL" as the passage, its heading or the text around it states it; when
   none states it, keep the given answer's space.
9. **Never empty a passage only because it looks odd.** An answer with points becomes empty only
   when none of its points is a printed brain coordinate.

The rule modules below were written for tables: read "table" as the passage, "row" as one printed
coordinate triple, and "caption" or "header" as the passage's heading and the text around it.

"""

PROCEDURE = r"""
## Procedure

Write your work in three short steps, then the JSON. One line per item.

STEP 1 - TRIPLES. List every three-number group the passage prints, quoting it, and say what it is:
a coordinate (of which result), a size or dimension, or not a coordinate.

STEP 2 - EXPECTED. From step 1 alone: every analysis by name (null results included), its points,
each point's statistic and cluster size as printed, and the space.

STEP 3 - COMPARE. Compare the given answer with step 2: missing or extra analyses or points, wrong
x/y/z, statistic, cluster size, space, name or grouping. List only differences the passage shows.

## Confidence

After step 3, decide how sure you are that your final answer (the given one when unchanged) is
exactly right.
- "high": you checked every triple against the answer, and every grouping decision follows directly
  from the passage's words.
- "low": a grouping rests on a judgement the passage does not settle; the space, a statistic type or
  a name was a guess; you suspect an input defect (lost minus signs, fused numbers); or you changed
  something and are not sure the change is right.

## Output

End with one JSON object and nothing after it:
{"verdict": "unchanged" | "fixed" | "unsure",
 "confidence": "high" | "low",
 "doubts": ["each reason for low confidence, quoting the passage"],
 "changes": ["what was wrong and what you changed, quoting the passage words that show it"],
 "target_json": {the full corrected answer object, in the answer format above}}
For "unchanged" and "unsure", target_json is the given answer as it is and changes is empty.
"unsure" always has confidence "low". Change only what the passage contradicts: do not reorder,
rename or reformat anything that is right.
"""

#: Added when the 27B record's analyses are offered (`audit_prose_record`).
RECORD = r"""### Another model's reading of the paper
- Beside the passage you may get the analyses another model's reading of the whole paper lists
  under the names the given answer uses. It is an opinion, not a source of truth: it may be absent;
  it was made from an earlier parse of this text, and it can be wrong.
- Use it only to decide how the passage's points group into analyses and what the analyses are. It
  never adds, moves or changes a point. Where it disagrees with the passage, the passage wins."""

#: The table modules a passage can call for, in prompt order.
ORDER = ["MULTISTAT", "CLUSTER", "SEED", "NULL", "SPACE", "NUM"]


def modules(it: Dict[str, Any]) -> List[str]:
    """The table modules this passage's text and answer call for, in prompt order."""
    passage = it.get("passage") or ""
    side = " ".join([it.get("heading") or "", it.get("before") or "", it.get("after") or ""])
    m = set()
    if len(re.findall(r"\b(t|z|f)\s*(\(\d+(,\s*\d+)?\))?\s*=", passage, re.I)) >= 2 and re.search(
            r"post ?hoc|interaction|main effect", passage, re.I):
        m.add("MULTISTAT")
    if table.CLUSTER_TXT.search(passage):
        m.add("CLUSTER")
    if table.SEED_TXT.search(passage + " " + side):
        m.add("SEED")
    if table.NULL_TXT.search(passage):
        m.add("NULL")
    if table.SPACE_TXT.search(passage + " " + side) or '"space": "' in (it.get("candidate") or ""):
        m.add("SPACE")
    if table.NUM_TXT.search(passage):
        m.add("NUM")
    return [k for k in ORDER if k in m]


def system_prompt(it: Dict[str, Any]) -> Tuple[str, List[str]]:
    """The prompt for passage `it`, and the modules it holds; an item with "record" (the
    record's lines, offered) gets the record module."""
    mods = modules(it)
    body = "".join(table.MODULES[k] + "\n" for k in mods)
    if it.get("record") is not None:
        mods, body = [*mods, "RECORD"], body + RECORD + "\n"
    head = "## Rules for this passage\n\n" if mods else ""
    return CORE + head + body + PROCEDURE, mods


def user_message(it: Dict[str, Any]) -> str:
    return "\n".join([
        f"Title: {it.get('title') or ''}",
        f"Section heading: {it.get('heading') or ''}",
        "",
        it["context"],
        "Passage:",
        it["passage"],
        "",
        "The extraction model's answer:",
        it["candidate"],
    ])
