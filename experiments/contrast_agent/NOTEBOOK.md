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

## Queue (Qwen does the bulk)

1. Pool pilot: constructs per pooled type + inverse scrutiny (running) -> check quote accuracy.
2. Dossier pilot: notes per comparison from the papers, vocabulary + dossier per task, links between tasks
   (queued after 1) -> review Stroop, MID.
3. Gate rerun with the fixed `axis_values` (H2).
4. Record/parse alignment: an adjudicator over the PR #286 judged regrouping cases.
5. Task naming: re-label tasks the notes flag as filed under the wrong task.
