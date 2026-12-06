# Contrast agent notebook

Lab notebook for the Qwen3.8 contrast-normalization work (James, 2026-12-05 onward). Qwen3.8-27B (RedHatAI INT4,
vLLM, beast GPUs 0-3) does the reading and labelling; Claude designs tools, spot-checks and records. Each entry:
hypothesis, method, result, what it changes. Newest last. Work dir: beast `/data2/james/contrast-agent-20261205`.

## Standing facts

- Gold: normalize-v2 gate, 100 Claude-labelled tasks (guide c4). Claude agrees with itself on 61% of manipulated axes.
- Indexes: `index/records.sqlite` (74,447 record papers, 27M sentences), `all.sqlite` (945,318 articles, the
  "900K"), `tasks.sqlite` (292,185 task-targeted downloads, the "300K", with `article_tasks`), `contrasts.sqlite`
  (428,554 catalog analyses with v4 identities).
- Construct choices: all 1,015 Cognitive Atlas concepts (`ca:`) plus 61 atlas-only nodes (`c:`).
- GPU etiquette: start only when `nvidia-smi` is empty; log start/stop in `~/GPU_NOTES.md`; a `YIELD-GPUS` file in the
  work dir stops my runs; the weekly ns-pond job needs the GPUs Saturday 2026-12-12 from 19:30.

## 2026-12-05

**H1. Reading the paper beats the excerpt for task design.** Gate, 100 tasks.
Result: confirmed. Qwen + tools: task 87% (v4 71%, no tools 82.8%); manipulated axes 54.8% of pairs (v4 33.6%,
no tools 51.0%); key v2 91.3% of analyses (v4 77.1%); canonical 60.8% (v4 50.0%). Cost: median 93 s, 4 tool calls,
35k prompt + 2.5k completion tokens per task.

**H2. Tools hurt manipulated axes per analysis (79.0% vs 85.2% without tools).**
Result: naming, not reading. 22 of 42 regressed analyses are one paper (BMLL: `voluntariness` invented where
`engagement=active/passive` fits). Cause in part a tool bug: `axis_values` matched only the whole query string.
Fixed (word-overlap ranking over names, values, definitions). Not yet re-measured.

**H3. A closed facet layer would reconcile renames.** Result: small. Facet-level agreement 35.9% strict / 41.9%
heuristic vs 33.6% axes; 13 of 127 gold factors renamed within a facet, 19 across facets (mostly stimulus vs
demand), 38 with no matching split. Value: every axis naming its facet makes stimulus-vs-demand explicit.

**H4. Condition interactions render degenerate.** Result: confirmed and fixed in `identity.py` (PR #290): 3,428
of 8,293 catalog condition interactions had no manipulated axes. Now rendered as crossings.

**H5. Proportion congruent needs its own axes.** Added vocabulary 3.2.0: `proportion_congruent` (list, proactive),
`item_proportion_congruent` (reactive), `context_proportion_congruent`.

## 2026-12-06

**H6. Contrast labels are fragmented within tasks.** Result: confirmed. n-back 7,987 analyses over 2,265 signatures
(1,401 singletons; top 10 cover 35%); MID 4,793 over 1,270.

**H7. Qwen can propose a standard contrast vocabulary per task from label statistics.** Pilot, 8 tasks (one call
per task, ~6 tool calls, no papers read). Result: directions and phases right (Stroop interference vs facilitation
vs inhibition; MID incentive vs outcome kept apart; magnitude vs probability kept apart), but almost no pooling (one
member per type), emotional-Stroop valence contrasts kept as Stroop types (upstream task error inherited), and one
direction flipped without evidence (MID `probability: low > high` filed under `high > low`). Coverage of comparison
analyses: 20-43% per task.

**H8. Ignoring material/response axes pools Stroop.** Result: small (+2 points, 36 analyses: `incongruent > neutral`
where neutral uses shapes/symbols/letters). Per task and per axis, never per facet (valence would wrongly go).

**H9. Group x condition contrasts can pool under the condition comparison.** Result: WRONG, reverted. They are
interactions (where the effect differs between groups), a different meta-analytic question. Now their own unit,
"group difference in [X]", with the group pair as an attribute; no constructs. A contrast held at one group
(`restricted_to`) already pools with X; its population is dropped from the identity (open).

**H10. Pooled Stroop interference is large enough for a meta-analysis.** Result: 373 analyses / 171 papers
pooled; whole-brain + no patient group + fMRI/PET: 191 analyses / 102 papers, vs published colour-word Stroop ALEs of
27-46 experiments (Laird 2005; Huang 2020; Muller 2024 colour-word inc-con 42 per a secondary source).

**H11. The pooled analyses really are colour-word Stroop incongruent > congruent with their own coordinates.**
Spot check, 30 analyses (one per paper, seed 20261206), judged by independent reviewers from packets
(`runs/spotcheck-stroop-inc-con.jsonl`). Before judging: 5 of 30 link to a coordinate set absent from the
paper's current parse (record read an older parse), 2 own no set.
Result: REJECTED. Three independent reviewers (Claude subagents, packets only): **10 correct, 16 wrong, 4 unclear**.
Failures (overlapping): 13 not colour-word Stroop (face-word, emotional face-word, auditory pitch, counting,
arrow-word, size-word, crossmodal AV, colour flanker, affective go/no-go, lexical valence; one pools social and colour
tasks); 7 without usable coordinates (stale or no set); 4 wrong sides (semantic-only incongruent, PPI asymmetry index,
subsequent memory, expectancy x conflict); 4 not whole-brain though `spatial_scope` says so (ROI / small-volume); 1
extraction error mixing two directions from another task's column. Implication: the strict pool (102 papers) holds
perhaps a third that are usable, about 35-40 papers, comparable to, not larger than, published colour-word ALEs. The
dominant error is upstream: `hedtsk_stroop_color_word` absorbs every Stroop-like paradigm. Verdicts:
`runs/verdicts-stroop-inc-con-claude.json`.

**Infrastructure (2026-12-06 01:00-01:30).**
- Construct phase stalled (4 of 89 types in 34 min, GPUs idle): every paper read scanned the FTS table, since
  `article_id` is unindexed. Fix: `build_spans.py` (each article's rowid range; sentences are contiguous), and
  `agent.rows_of` / `sentence_of` read by range. Sentence lookups went from a 27M-row scan to instant.
- `runner.sh`: one vLLM server, jobs from `queue/pending.txt` (append any time), yields when `YIELD-GPUS` exists.
- `verify_contrast.py`: Qwen applies the spot-check rubric with the full paper (calibrate on the 30 above first).
- `judge_quotes.py`: Qwen classes each cited sentence for a construct (claims this direction / comparison only /
  topic only / unrelated).

**H16. Reading the member papers, Qwen's dossier notes catch the task and label errors that label statistics miss.**
Early result (first 12 Stroop notes, all clean submits, 8-10 tool calls each, sentence ids cited): yes. Unprompted by
the hand verdicts, the notes flag size-word Stroop (azd2xv7zttlr) and a valence multiplication task (g4sccfffpzzr)
under colour-word Stroop, face-word emotional Stroop papers inside congruent > incongruent, a Stroop/negative-priming
paper whose group contrast is active-minus-neutral priming, and a heterogeneous neutral baseline (non-colour words vs
shapes vs symbols) under incongruent > neutral. They keep interference, inhibition and facilitation apart and
describe congruent > incongruent as a deactivation contrast. Full review when the run ends.

**H17. Dossier citations are real and support their claims.** 12 claims sampled from the Stroop and MID notes
(`show_refs.py`, seed 20261206), each with its cited sentences printed. Result: confirmed with caveats. 12/12 cite
sentences that exist verbatim at that id; about 10/12 support the claim as stated. Misses: a MID claim about the
consumption phase cites a sentence listing both phases under an anticipation signature; a Stroop sequential-congruency
claim restates the cited mechanism but muddles which trial pair it names. One ref was a table row. Two MID notes are
on error > correct and other ride-along signatures, which the notes flag as such.

**H14 (part 1). Stale links can be re-linked by quoted coordinates, without re-recording.** The record's evidence
spans quote the rows it read; every three consecutive numbers are a candidate point, matched exactly against each
current-parse set (`relink.py`). Proposal when the quotes cover at least half a set's points and no set ties.
Result on the Stroop interference pool (375 analyses; 38 own only sets missing from the current parse, 13 own none):
**18 of 38 re-link to one current set** (most at full coverage: 5/5, 15/15, 6/6). The other 20 quote too few of the
rows (e.g. 1/23). The re-link also exposes record errors: of the first 12, one current set is captioned
"incongruent ... compared with neutral trials" (the record says congruent), and one record analysis named
"congruent > incongruent" matches the set "incongruent > congruent" at 2/2. Next: the adjudicator takes re-links as
a fourth reading and flags name or direction conflicts between the record and the set it re-links to.

**H15 (setup). Qwen as the record/parse adjudicator.** `adjudicate.py`: PR #286's 88 judged cases (60 design, 28
validation), the two groupings shown blind as A/B, FIX_BRIEF rules 1-6 in the prompt, the paper text the judges read
behind grep/read tools; the answer is A, B or neither (with its own grouping), quotes checked verbatim. Gold, strict
(only "yes"): table model right in 12, record right in 43, neither in 33. Baseline: PR #286's trust rules (37 cases
pass; take the record there, else the table model). Queued after verify-calibrate.

## Queue (Qwen does the bulk)

Running: dossier pilot (8 tasks). Then runner: pool constructs (resume), inverse scrutiny, verifier calibration,
quote judging, gate rerun (H2). Next to build:
- H12: Qwen verifier agrees with the hand verdicts well enough (>= 80% on verdict) to audit whole pools.
- H13: a Stroop-variant task re-label (colour-word vs counting/numerical/spatial/face-word/emotional/auditory/
  crossmodal) by Qwen reading the paper removes most of H11's task errors.
- H14: re-recording papers whose parse changed (stale links) recovers the 7/30 without coordinates.
- H15: record/parse alignment adjudicator on the PR #286 judged regrouping cases.
