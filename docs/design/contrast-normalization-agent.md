# Contrast normalization agent (design, 2026-12-05)

The workflow it belongs to (objects, stages, decisions, gates) is specified in [the PRD](../prd/normalization-workflow.md).

Status: prototype. The gate run (below) decides between the candidates; results are filled in when it finishes.

## Question

Which unit should a tool-using Qwen3.8-27B label, and where does it sit in the normalize stage, so that each
analysis's contrast identity (`normalization/identity.py`) is right and contrasts that mean the same thing get the
same identity across papers?

## The codebase's analogue

The normalize stage (`pipeline/stages/offloaded.py`, `normalization/api.py`, PR #258) already has this shape:

- a model labels each **task's design** (factors, context, each condition's kind and atoms) from a prompt built by
  `design.item_of` (the task, its conditions and terms, the analyses' names, and a ~1.5k-character excerpt);
- `design.read` turns the answer into vocabulary-3.1 atoms;
- `structure.assemble` and `identity.identities` derive every analysis's identity (kind, measure, task or family,
  baseline type, manipulated axes, sides, key v2, canonical text). No model writes an identity;
- answers are cached in an answer store keyed by served name, template and prompt.

The agent follows it: it returns the same design object (guide c4 shape), so `design.read` and everything after it
stay as they are. What changes is how the answer is produced: the agent reads the whole paper and the corpus
instead of the excerpt.

## What fails today (task-design-v4)

Measured on the normalize-v2 gate (100 tasks, Claude labels as gold; `experiments/contrast_agent/score_contrasts.py`
assembles identities from both designs with the stage's own code):

| Level | Measure | v4 |
|---|---|---|
| task | task id (`score_design.py`) | 71/100 |
| task | manipulated axes, per condition pair | 197/587 (33.6%); Claude agrees with itself on 61% |
| analysis (472) | task | 377 (79.9%) |
| analysis | key v2 | 364 (77.1%) |
| analysis | manipulated axes | 370 (78.4%; includes analyses with none) |
| analysis | canonical text, exact | 236 (50.0%) |

The 236 mismatched analyses (48 tasks) are the eval seed (`runs/contrast-score-v4/rows.jsonl` on beast). Failure
modes, with real cases:

1. **Task id wrong, or family only** (95 analyses): go/no-go under TMS read as `family:motor_performance`;
   a resting scan as `family:pseudo_tasks`; subsequent-memory encoding as `old_new_recognition_memory`.
2. **The right split under another axis name** (renames): `response_switch=switch` vs `response_change=change`,
   `direction=decrease` vs `regulation=decrease`, `content=nude` vs `clothing=nude`, `reward_value` vs `reward`.
   Correct within the paper, but the contrast does not pool across papers. PR #258 counted 114 of 390 disagreeing
   pairs as renames.
3. **Wrong values or sides**: emotion regulation `regulation=look > suppress` where the paper's conditions are
   maintain and reappraise; `magnitude=5_euro > 1_euro` where the guide's graded rule gives `high > low`;
   degenerate `motor_mode=execution > motor_mode=execution`. In the corpus, 17 visual-search contrasts have
   identical sides.
4. **Missing axes**: a reward/punishment block factor dropped (`block_type`), so two contrasts collapse into one.
   PR #258: 180 of 390 disagreeing pairs are v4 naming fewer axes than Claude.

Most of 1, 3 and 4 need text the excerpt does not contain (a condition code defined in Methods, the block design);
2 needs knowing what other papers on the task call the dimension.

## Candidates

**A. The agent is the stage's answer source.** Same design schema; answers go in the answer store under their
own served name and template. Consumers change nothing. The identity, the key and the sidecars are unchanged.
Reserves: served name `qwen38-27b-agent`, one template id.

**B. The agent labels each contrast directly** (an identity plus evidence plus "same label as" links per analysis).
It would duplicate `identity.py` with a model doing what code does now, and give a second way to make an identity.
It is kept only if A cannot express something the gate shows matters; so far every failure above is a design error
that A fixes upstream of `identity.py`.

**C. Router over A.** v4 answers every task; the agent re-labels only the tasks v4 marks below "high" (19% of the
gate; v4 is right on 3 of those 19) or whose design fails a check (identical sides, family-only task, an axis the
corpus never uses for that task). This is a deployment choice over A, not a different interface: it changes
which tasks are asked, not what is returned.

Experiment that separates them (running 2026-12-05 evening, `run_gate.sh`): the same 100 tasks labelled by
Qwen3.8 with tools and Qwen3.8 without tools, scored at the task level (`score_design.py`) and the analysis level
(`score_contrasts.py`), plus seconds and tokens per task. Tools vs no tools says whether reading the paper is what
helps; agent vs v4 on v4's non-"high" tasks sizes C.

## Tools

All read-only, plain Python over SQLite FTS5 indexes on beast (`/data2/james/contrast-agent-20261205/index`).

| Tool | Returns | Over |
|---|---|---|
| `grep_paper(pattern)` | `[sid] (section) sentence` for regex hits | the paper (74,447 record papers, 27M sentences) |
| `read_paper(sid, before, after)` | consecutive sentences | the paper |
| `paper_outline()` | section headings with first sentence id | the paper |
| `search_literature(query)` | BM25 sentences with title and year, two per paper | the "900K": 945,318 ns-pond articles with text; every term, then ranked OR over the record papers; 20 s cap |
| `search_task_papers(task, query)` | the same, within papers a targeted search found for one task | the "300K": 292,185 construct-claims downloads; 938k paper-task tags over 215 tasks |
| `similar_contrasts(task, query)` | axis names used for the task with counts; most common contrasts, or matches of the query | 428,554 normalized analyses in the catalog (v4 labels) |
| `task_details(query)` | inventory definitions and inclusion tests | `inventory_v2.tsv` (what v4 and the gold use) |
| `axis_values(query)` | a vocabulary axis's values, or matching local axes in use | vocabulary 3.1, `local_axes.json` |
| `submit(label)` | accepted, or problems to fix (at most two rounds) | inventory ids and families, the input's condition ids, closed-axis values, aliases, atoms off the factors, two conditions with identical atoms |

The validator accepts all 100 gold labels, so it never pushes the agent off a correct answer.

## Loop and output

- Qwen3.8-27B (RedHatAI INT4) on vLLM 0.28, TP 4, 40,960 context, `--reasoning-parser qwen3
  --enable-auto-tool-choice --tool-call-parser qwen3_coder`; the loop also parses `<tool_call>` text, so it runs
  on a server without the parser. Thinking on with the bake-off's sampling (`reasoning_effort` medium,
  temperature 1.0, top_p 0.95, top_k 20). Reasoning is not sent back on later turns.
- System prompt: guide c4 verbatim (vocabulary table, local axes, rules), the inventory's ids and names, and a
  short procedure: find where the paper defines each condition, check candidate tasks' inclusion tests, reuse
  the corpus's axis names, at most 10 tool calls, then submit.
- Output: the guide-c4 label plus `evidence: {condition id: [sentence ids]}`; the trace keeps every call, a
  300-character result preview and the token usage per turn.

## Calling other models (options, not built)

| Option | What for | Cost |
|---|---|---|
| Qwen3-Embedding-0.6B (cached on beast) | semantic search where BM25 misses paraphrases | one GPU slice or CPU; 27M sentences x 1,024 dims fp16 is ~55 GB (~21 GB truncated to 384 dims) |
| task-design-v4 as a first draft | the agent edits a draft instead of starting blank | one more server (TP 2); shorter agent turns |
| Claude | adjudicating cases the agent marks unsure | API key needed; James has none (2026-12-04) |

## Pipeline fit and cost

Answer source for the normalize stage (A), or for the routed subset (C). Cost per task is measured by the gate
run. At the bake-off's ~2 minutes per item with thinking and 4 in flight, the 68,684 tasks that the catalog's
analyses point to would take about 24 days of beast's GPUs, so the full corpus needs C, LS6, or distilling the
agent's answers into a small model (as construct-reader did for constructs).

## Eval plan

- Gold: the gate's 100 Claude labels (guide c4, vocabulary 3.1). Ceiling: Claude's self-agreement, 61% on axes.
- Task level: `score_design.py`. Analysis level: `score_contrasts.py` (task, key, manipulated axes, canonical).
- Seed: the 236 analyses v4 gets wrong, by failure mode above.
- Cost: seconds, tool calls and tokens per task from the traces.
- Linkage (next): for seed contrasts, whether the agent's identity matches other papers' identities for the same
  comparison (`similar_contrasts`), checked against blind judges' 0.90 within-task merge precision.

## Notes

- `docs/design` is new; the brief asked for this path.
- Code: `experiments/contrast_agent/` (agent, index builders, scorers, serve and gate scripts). Indexes, logs and
  runs stay on beast.

## Facet test (2026-12-05)

Question: would a closed layer of nine facets above the axes (stimulus, presentation, demand, trial role, phase,
response, behaviour sort, outcome, agent/social; HED-aligned), with axis names and values left open, reconcile v4's
disagreements with the gold? `experiments/contrast_agent/facet_test.py` assigns all 97 vocabulary axes and the 107
local axes used in two or more tasks to a facet, and scores the gate's 587 condition pairs (v4 vs Claude) with each
axis replaced by its facet, as a multiset so a dropped axis still disagrees. "Heuristic" also assigns the gate's
other local axes by name.

| | axes | facets (strict) | facets (heuristic) |
|---|---|---|---|
| condition pairs agreeing | 197 (33.6%) | 211 (35.9%) | 246 (41.9%) |
| per-task mean (75 tasks) | 47.7% | 52.9% | 57.1% |

Gold factors (127) against v4's factors with the same split of conditions: 57 same name; 13 renamed within a
facet (`response_switch`/`response_change`, `lexical_category`/`word_class`, `reward_value`/`reward`,
`content`/`clothing`); 19 renamed into another facet, mostly stimulus vs demand (the guide's content vs
judgment/operation confusion); 38 with no factor splitting the conditions the same way. Separately, in 151 of the
587 pairs (25.7%) v4 names a strict subset of the gold's axes.

Required slots in the gold labels: stimulus modality in 68 of 100 tasks, response modality in 8, phase in 15.

Reading: facets as a merge scope recover about a tenth of the gold's factors. The larger value is that every axis
must state its facet, which turns the most common cross-name disagreement (stimulus vs demand) into an explicit,
checkable choice. Neither touches the biggest error, missing axes and splits (38 factors, 151 pairs); that is what
reading the paper is for. Making response modality and phase required would need new labels: the gold rarely fills
them.

## Proportion congruent and condition interactions (2026-12-05)

Vocabulary 3.2.0 adds one axis per scope of proportion congruent, so the proactive/reactive distinction is in
the label rather than lost in `congruency` or a generic `probability`: `proportion_congruent` (list-wide;
sustained, proactive control), `item_proportion_congruent` (item sets in one list; reactive control) and
`context_proportion_congruent` (signalled by a context such as location). Values `mostly_congruent`,
`mostly_incongruent`, `balanced`, or a share as `<n>_pct`. Before this, the catalog's 15 proportion-congruent
analyses (5 papers) carried it four ways: `congruency=mostly_incongruent`, local `proportion` and `environment`,
and `contingency`. No alias maps those yet: `congruency=mostly_*` does not say whether the proportion was
list-wide or item-specific.

`identity.py` rendered a condition interaction from the union of its cells, so a 2x2 put every level on both
sides (`congruency=congruent+incongruent > congruency=congruent+incongruent`) and had no manipulated axes. The
structure now keeps each crossed term's sides (`crossed`), and the identity renders them as the group-by-condition
kind already does: `(item_proportion_congruent=mostly_congruent > item_proportion_congruent=mostly_incongruent) x
(congruency=incongruent > congruency=congruent)`. The key is unchanged. In the catalog this affects 8,293
condition-interaction analyses in 3,273 papers, 3,428 of which had no manipulated axes. On the gate (few condition
interactions) v4's analysis-level scores are unchanged but for manipulated axes, 78.4% to 78.2%.

The new vocabulary version and code change the normalize stage's `version`, so every normalization reads stale
until the stage runs again.

## Gate results (2026-12-05 evening)

Qwen3.8-27B (RedHatAI INT4, thinking, the bake-off's sampling), 100 gate tasks, 4 in flight on beast's 4x RTX
3070. "No tools": the same guide and packet, answered in one turn.

Task level (`score_design.py`):

| | v4 | Qwen, no tools | Qwen + tools |
|---|---|---|---|
| task (gate >= 85%) | 71/100 | 82/99 | **87/100** |
| manipulated axes, condition pairs (gate >= 80%; Claude self-agreement 61%) | 33.6% | 51.0% | **54.8%** |
| family | 86 | 17 | 92 |
| condition kind | 95.7% | 96.5% | 97.2% |
| factor structure, same grouping | 175/236 | 208/241 | 238/257 |
| invalid or cut | 0 | 1 | 0 |

Analysis level (`score_contrasts.py`, 472 analyses):

| | v4 | Qwen, no tools | Qwen + tools |
|---|---|---|---|
| task | 79.9% | 83.9% | **93.0%** |
| key v2 | 77.1% | 80.9% | **91.3%** |
| manipulated axes | 78.2% | **85.2%** | 79.0% |
| canonical, exact | 50.0% | 59.3% | **60.8%** |

Cost with tools: median 93 s per task (mean 115, max 505), 3 turns, 4 tool calls; median 35k prompt and 2.5k
completion tokens per task. 90 of 100 answers cite evidence sentences. Tool use over the run: `task_details` 109,
`similar_contrasts` 63, `grep_paper` 44, `search_literature` 39, `axis_values` 32, `read_paper` 16,
`search_task_papers` 13, `submit` 133 (33 fixes after the validator). The no-tools family score is low because
only `submit` checks the family against the task.

Reading: the tools are what take the task past the gate (87 vs 82, and 93% of analyses). On manipulated axes the
tools help at the pair level but lose to no tools at the analysis level (79.0 vs 85.2); the traces need reading
before calling that a cost of `similar_contrasts` steering axis names toward the corpus's (v4's) names. At 115 s
per task and 4 in flight, the 68,684 tasks would take about 23 days on beast, so the corpus run needs routing
(candidate C), LS6, or distillation.
