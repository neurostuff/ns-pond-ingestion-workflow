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

**H13 (baseline). Keyword rules spot Stroop variants.** Variant regexes (counting, numerical, spatial/arrow,
face-word, emotional, auditory, crossmodal, size, flanker, picture-word; 3+ hits in the paper) against the 30 hand
verdicts' task field. Result: **22 of 30 agree** (one hand verdict is "unclear"). 3 false alarms on real colour-word
papers (a 4-2 mapping design that mentions flankers, an emotional-state manipulation), 4 misses (counting Stroop,
affective go/no-go, size-word, a pooled social/colour analysis). The Qwen re-labeller (relabel-calibrate) has to beat
22/30 to be worth its GPU time.

**H14 (part 1). Stale links can be re-linked by quoted coordinates, without re-recording.** The record's evidence
spans quote the rows it read; every three consecutive numbers are a candidate point, matched exactly against each
current-parse set (`relink.py`). Proposal when the quotes cover at least half a set's points and no set ties.
Result on the Stroop interference pool (375 analyses; 38 own only sets missing from the current parse, 13 own none):
**18 of 38 re-link to one current set** (most at full coverage: 5/5, 15/15, 6/6). The other 20 quote too few of the
rows (e.g. 1/23). The re-link also exposes record errors: of the first 12, one current set is captioned
"incongruent ... compared with neutral trials" (the record says congruent), and one record analysis named
"congruent > incongruent" matches the set "incongruent > congruent" at 2/2. Next: the adjudicator takes re-links as
a fourth reading and flags name or direction conflicts between the record and the set it re-links to.

**H14 (part 2). The re-link scales to the catalog.** `relink_catalog.py`, CPU, 3 minutes. 74,546 normalized records,
332,935 analyses with linked sets; **39,458 analyses (11.9%) in 16,097 papers own only sets missing from the current
parse**. 20,143 (51%) re-link to one current set. Tiers:

| re-link | analyses |
|---|---|
| full coverage, names share a word, 2+ points | 9,732 |
| full coverage, names share a word, 1 point | 6,151 |
| full coverage, names differ | 2,862 |
| partial coverage (>= half) | 1,398 |
| no proposal (quotes cover too little, or a tie) | 19,315 |

77 re-links pair a record name "A > B" with a set named "B > A". In a 15-row sample, 13 look right, one pairs
"HC > nRBD pre" with "RBD post > HC", and one partial (1/2) pairs a region row with an ANCOVA set. Proposed use: the
first two tiers (15,883) re-link automatically; the rest, and every direction conflict, go to the adjudicator;
no-proposal analyses keep no coordinates (or are re-recorded) rather than being guessed.

**H15 (setup). Qwen as the record/parse adjudicator.** `adjudicate.py`: PR #286's 88 judged cases (60 design, 28
validation), the two groupings shown blind as A/B, FIX_BRIEF rules 1-6 in the prompt, the paper text the judges read
behind grep/read tools; the answer is A, B or neither (with its own grouping), quotes checked verbatim. Gold, strict
(only "yes"): table model right in 12, record right in 43, neither in 33. Baseline: PR #286's trust rules (37 cases
pass; take the record there, else the table model). Queued after verify-calibrate.

**H18. Qwen's per-task vocabularies are usable as written.** Dossier pilot (`runs/dossier-pilot`, 01:24-04:28):
195 reading notes over 8 tasks (194 submitted clean, about 4,100 completion tokens each, 2.5 h at 4 parallel);
synthesis hit its 30-minute limit after 4 tasks (Stroop 19 types, MID 18, n-back 25, go/no-go 17). Result:
partly. Stroop's vocabulary is sound in structure: incongruent > congruent with its inverse, the neutral,
low-level and rest baselines kept apart, every group comparison its own interaction type, the valence
signatures rejected as emotional Stroop. Its S1 note still names RI-CO and SI-CO (response- and semantic-
incongruent minus congruent) and a size-congruity example as plain interference: the variant problem of H11.
New checks in the synthesis step (`canonical_problems`) found 0 problems in Stroop and 13 in the other three:
go/no-go `go > go` for go-versus-baseline, five go/no-go group types written without the `group difference in
[...]` wrapper, n-back `task > load: 2` (not a comparison), an n-back inverse that is not mutual, and a MID
canonical with two comparisons. These three are queued to be rewritten under the checks (v1 kept in
`runs/dossier-pilot/v1`).

**H19. Cross-task links.** Candidates were pairs with the same axis string, which gave 7 pairs from 4 tasks, 6 of
them error > correct. Qwen's verdicts were sensible where the conditions differ (go/no-go commission error vs MID
miss: analogous, with the ERN/FRN distinction cited), but one was wrong: a go/no-go group difference in
error > correct was called `same` as MID's within-subject error > correct. Changes: the connect check now refuses
`same` between a group interaction and a within-subject type, and a new propose step has Qwen read both tasks'
vocabularies (no tools, one call per task pair) and name candidate pairs whose axes are named differently
(nogo > go vs stop > go). Queued after the synthesis rerun.

**H17 (continued). Citation support varies by task.** `show_refs.py` on 6 claims each: go/no-go 5 of 6
supported; the miss attaches a sibling contrast's result (blunted LMFG for failed > correct inhibition) to
failed > baseline. Theory of mind about 2 clear, 2 partial, 2 wrong: the quotes are real, but the claim belongs to
another signature (a social vs random group effect filed under nonsocial > social; a regret vs relief result in a
theory-of-mind bucket). Failure mode: the quote is verbatim and on topic, but not about the contrast it is
filed under. The quote judge should score claim-to-signature fit, not only quote-to-claim support.

**Cost of a dossier for all 237 tasks.** At 25 notes a task, about 46 s of wall time a note at 4 parallel: about
76 h of the 4 GPUs, plus about 6 min of synthesis a task. With 10 notes a task (the most common signatures only),
about 30 h. Not started: James to choose.

**H20 (setup). Qwen can settle the uncertain re-links.** `relink_judge.py`: 75 re-links from the catalog census,
stratified: 15 from the tier proposed for re-linking without review (full coverage, names share a word, 2+
points; a control), 20 with full coverage but names sharing no word, 20 partial coverage, 20 where the record's
sides and the set's are swapped. Census counts by stratum: auto 9,723, auto with one point 6,142, names differ
2,815, partial 1,392, direction 71. Qwen reads the paper and answers same / reversed / different / unclear, names
another parse set if that one is the analysis, says whether the record's name is right, and quotes the paper
(checked verbatim). The sample already shows why review is needed: an auto-tier pair whose set adds a
postpartum group comparison the record's name lacks, and an "increase" record matched to a "decrease" set. A
one-case smoke test (go > no-go, 13 of 13 points) came back `same` with the paper's sentence. Queued after the
adjudicator; I spot-check 20 of its verdicts against the papers.

**H21. Construct links with quotes, and a contrast and its inverse.** `pool_agent.py constructs` over the 89
pooled types of the 8 pilot tasks (27 min): 82 types got 125 construct links, 7 none. The inverse check found 4
pairs sharing a construct: stop-signal failure > success kept error detection on the failure side only, and
recognition correct > error kept memory retrieval on the correct side (both right). For both n-back pairs (1 > 3
and 3 > 1, 1 > 2 and 2 > 1) Qwen kept working memory on both directions; the 1 > 3 quote says the contrast
"assessed areas of reduced activation to memory load". That claim is about working memory, but the inverse
polarity: pooled with 3 > 1 it would mix activation with deactivation. My hand check of 12 random links: 8
right, 2 partial (a methylphenidate effect cited for stop failure; a hippocampal repetition-suppression result
cited for MID gain > neutral), 2 wrong (stop success > failure given error detection, a failure-side process).
Change: every construct link now carries a polarity, `engages` or `decreases_with`; a contrast and its inverse
share a construct with one polarity only for a symmetric comparison (left > right). Constructs and the inverse
check are queued again under the new rule (`runs/pool-pilot-v2`), then the quote judge over v2.

**H18/H19 (rerun). Rewritten vocabularies and Qwen-proposed links.** The rewrite of 7 vocabularies under the
canonical checks (44 min) gave clean vocabularies for MID (17 types), emotion regulation (24), recognition (21)
and stop-signal (15), but none for 3 tasks. Go/no-go and n-back submitted JSON that does not parse (go/no-go
closed its `types` array early and wrote stray keys after it), and the check answered only "submit {types, ...}",
so Qwen never learned what was wrong. Theory of mind spent its whole 8,000-token budget thinking, three turns
running, and wrote nothing. Fixes in the shared loop (`pool_agent.run`): a bad JSON submit is answered with the
parse error and the text around it, and a turn that runs out while thinking is told to submit now.

Group interactions came out in three spellings: `group: out_group > in_group on regulation: reappraise > look`
(emotion regulation; Qwen took the *membership* axis, in-group vs out-group faces, for clinical vs healthy),
`[novelty: old > new x group]` (recognition), and `group x congruency: ...` (Stroop), while every member
signature already reads `group difference in [axis: a > b]`. The check now accepts only that form, with no
group wording inside the brackets; it flags 11 types in emotion regulation and recognition, and Stroop's 8 were
rewritten mechanically. The 3 failed tasks plus those 2 are queued for synthesis again.

Links (5 tasks, 10 task pairs): the propose step named 29 candidate pairs, and the key match found 1 more.
Verdicts: 26 analogous, 2 unrelated, 1 same. No group difference was called `same` as a within-subject
contrast. The one `same` is emotion regulation negative > neutral with recognition negative > neutral (valence
main effect in both): defensible for a valence pool, though the tasks differ. MID correct > error vs recognition
correct > error is `unrelated` (a reward-task hit vs a memory judgement): right, and a case a key match alone
would have pooled. Most analogous links are plausible (reappraise > look ~ stop > go as control; remembered >
forgotten ~ stop success > failure as successful outcome), but some share only a baseline (encoding > implicit ~
go > implicit; encoding > implicit ~ Stroop task > rest), and 26 of 29 in one bin says the relation is too
coarse. Changes: a `baseline_only` relation; `analogous` must name one process that both compare high > low
demand on; each verdict says whether a cited paper relates the two tasks (`direct`) or the link is `inferred`;
the propose step skips baseline-only pairs, and a link's inverse (b > a ~ d > c) is not checked again.

**H12 (result). The Qwen verifier agrees with the hand verdicts.** `verify_contrast.py` on the 30 hand-checked
Stroop incongruent > congruent packets (9.5 min): verdict 25/30 by its own rule, task 29/30, sides 26/30,
direction 27/30, coordinates 27/30. Three of the five disagreements were a rule mismatch, not a misreading: the
prompt said an analysis with no coordinates is `wrong`, my reference said `unclear`. The verdict mixed two
questions, so they are now apart: the label verdict comes from task, sides and direction only, and a pool uses an
analysis when that verdict is `correct` and its coordinates are `yes`. Scored that way (both sides derived from
the field answers): label 25/30, usable-for-the-pool 28/30. Two of the label disagreements are fields I marked
unclear that Qwen settled from the paper. The one false accept is a semantic-incongruent vs congruent (SI-CO)
contrast in a paper that names RI-CO as the traditional Stroop effect; the prompt now says a sub-type contrast is
`no` when the paper names another contrast as the standard effect. H12 passes (>= 80%). The verifier is queued
over all 375 pool packets (it re-runs the 30, so it also tests the sub-type rule).

**H22. Within-task merges need member-level checks, not only canonical-level ones.** The second synthesis rerun
(5 tasks, 30 min) gave clean vocabularies for emotion regulation (25 types) and theory of mind (16), n-back 25
with 7 problems, and still nothing for go/no-go and recognition. Two causes were mine. (1) After the `group x`
form was dropped, `group x load: 2 > 0` parsed as an ordinary comparison on an axis named "group x load", and the
check's suggested fix told Qwen to write `group difference in [group x load: 2 > 0]`, which it then did on
every retry. (2) The large vocabularies (11-16k characters) came back as nearly-valid JSON: recognition's answer
was complete apart from one extra closing brace. The parser now takes the first whole JSON object and ignores
what trails it (recognition's last two submits then parse with 23 types), and refs written with the prompt's
literal `article:` placeholder are accepted.

Reading the clean vocabularies by hand found merges that every canonical-level check passed:
- theory of mind `mentalizing: mental > physical` absorbed `mentalizing=mental > implicit` and
  `mentalizing=physical > implicit`; the second has the *physical* condition as its test side;
- theory of mind `valence: negative > positive` absorbed `outcome: loss > gain` (a monetary outcome, not a
  stimulus valence);
- emotion regulation `regulation: reappraise > look; valence: negative` absorbed
  `regulation: reappraise > look; valence: negative > neutral`, a member that compares on two axes at once;
- MID `incentive: gain > neutral` absorbed `incentive=gain; phase=anticipation > implicit`.
Two new checks over each member: a member may not compare on more real axes than its type (a one-sided
`success > -` or a held `loss > loss` is a qualifier, not a comparison), and a member against a baseline may not
join a type that is not. Over the current vocabularies they flag exactly these four and nothing else (Stroop
and stop-signal pass). Emotion regulation, MID and theory of mind are queued to be synthesized again under them.
Lesson: Qwen's pooling errors are local (one member in the wrong bucket), so checks have to look at members.

**H23. A targeted repair beats rewriting the whole vocabulary.** Synthesis of the 3 failed tasks then
went through (go/no-go 17 types, recognition 20, n-back 20) and the 3 flagged tasks were rewritten (emotion
regulation 24, MID 17, theory of mind 21), but Qwen still wrote `group x axis: a > b` for group types through
every retry. The prompt never stated the group form: it now does, and a deterministic rewrite turns the known
spellings (`group x A`, `[group x A]`, a `(group interaction)` suffix) into `group difference in [A]` before the
check, since retries were being spent on spelling. Canonicals may now compare on two axes at once: go/no-go false
alarm > hit is (nogo, error) > (go, correct), and the one-comparison rule had pushed Qwen to call `nogo` a
qualifier shared by both sides.

The full check then still found 18 real problems in 4 tasks: emotion regulation had 5 signatures filed in two
types and 9 inverses naming no type (my earlier check script ran only the canonical checks and missed them),
go/no-go and recognition each a two-axis member inside a one-axis type, and theory of mind a
`physical > physical` type. New mode `dossier.py repair`: Qwen gets the problems, the types they name (with
their inverses), every type's id and canonical, and the notes for the signatures involved, and submits only
replacements, additions and removals, checked by the same function. All 4 passed on the first submit, in 4.5 min
for the 4 tasks (about 4-14k completion tokens each, against 40+ min and failed JSON for full rewrites). By hand:
go/no-go now keeps false alarm > hit as two axes; recognition gave match: mismatch > match; novelty: new > old
its own type; theory of mind turned `physical > physical` into `complexity: structured > random`, which is what
its notes say those papers contrast. Emotion regulation gamed the check: it answered "inverse X is not a type
id" by creating X with no members (9 empty types). A type must now have a member (an unreported inverse is
`inverse: null`); the 9 were dropped. All 8 vocabularies pass (154 types), and links are running on them.
Lesson: a check Qwen can satisfy by adding structure will be satisfied that way; each check needs the cheapest
wrong fix ruled out too.

**H24 (setup). Group interactions should be defined from the record's cells, not the canonical string.**
James asked whether the record defines group interactions. Partly: the catalog's design normalizer marks an
analysis `group_by_condition` when an effect term's levels are groups, and writes the canonical
`(A > B) x (condition)` from it; `pooling_signature` then re-detects the group from that string's shape, and the
two agree on all 30,204 such analyses. But the cells say more than the canonical keeps. A rough read of every
group_by_condition analysis's cells (`scratch/group_cells2.py`, 21 s, catalog-wide; group levels matched to the
record's group names):
- 17,879: a group term crossed with a two-sided condition term, and the canonical names the condition;
- 3,341: interaction-shaped cells, but the canonical's condition is only `task > ...` (the comparison is lost,
  though the cells have it);
- 4,983: a group term only (a group main effect, not an interaction; noisy: term ids with a module prefix and
  abbreviated group names defeat the name match);
- 839: a group term with the condition held at one level (a group difference within one condition);
- 816: no term has two participant groups;
- 3,454 canonicals name the same group on both sides (`parkinson_disease > parkinson_disease`): drug on vs off,
  hypnosis vs normal, sessions, but also two subtypes mapped to one condition (bipolar SA vs PC).
So about 30% of what pools as "group difference in [X]" is something else or has lost X. `group_judge.py`: 60
cases, 10 from each of 6 strata (one paper each), with the record's groups, the analysis's groups and its
cells; Qwen reads the paper and says interaction / group at one condition / group main effect / within-subject
factor / not a group comparison, gives the groups, the condition comparison and whether the group order is right,
and quotes the paper. Queued after the links; I spot-check its answers against the papers. If it holds, the fix
belongs in the design normalizer (read the cells' shape: crossed, held, group-only, one participant group), and
pooling keeps these as separate units: `group difference in [a > b]`, `group difference at [a]`,
`group difference`, and within-subject factors as ordinary axes (`drug: active > placebo`).

**Method (from James, 2026-12-06): verify the record against the main text.** A judge must say what the paper
did, using the record only to find the place. `pool_agent.evidence_context` locates each of the record's
evidence spans in the paper's indexed sentences (by the span's character offset, checked against its words, else
by its words), and returns the sentences around it with their ids; spans found in neither are table cells and
are shown as table text. On the 60 group-judge cases, 45 of 51 name spans landed on the right sentence by offset;
the misses were table cells. The group judge now gets the record (labelled as an extraction that can be wrong)
plus these passages, and its prompt tells it to start there and then read the methods that define the
participants and the design, and the results sentence or table for the analysis. Example: the bipolar
`SA vs. PC` case comes with its table rows, whose last column reports `PC>SA`, the opposite of the record's
name order.

**Rule (from James, 2026-12-06): group main effects get no constructs for now.** Before, the construct job
skipped only types whose canonical starts with `group difference`. Every pilot task's signature list holds group
main effects (`healthy_controls > patients_schizophrenia`; 1,739 analyses of kind `group_difference` and 270 of
`group_by_condition` across the 8 tasks), and none happened to become a member of a type that got constructs (the
89 v1 construct rows include no group or main-effect type), but nothing enforced it. Now
`pool_agent.no_construct_reason` excludes a type when its canonical is a group difference or when any member
analysis's record-derived kind is `group_difference` or `group_by_condition`, and each excluded type is written to
`no-construct.jsonl` with the reason. Checks: 0 of the 121 pool types are excluded (as found), 41 of the 154
dossier types are excluded by canonical, and adding one group main-effect analysis to a `load: 2 > 0` type
excludes it ("1 of 3 member analyses are group comparisons"). Interactions stay excluded too. The group judge's
`group_main` cases (H24) need no extra handling: they are group comparisons either way.

**Rule refined (from James): within-group contrasts may get constructs; only between-group comparisons are
excluded.** The kind alone is wrong both ways. `pool_agent.between_group` decides from the record: an analysis is
between-group when its effect cells put different participant groups on opposite sides, or name two groups as
undirected (a group F-test), or it has a group kind and uses two or more groups. A contrast held at one group (one
group used: drug vs placebo in patients, hypnosis vs normal, pre vs post training) or pooled over groups (every
group on the same side) is not. Group names match a cell's level exactly, as a substring, or by initials
(`HC` = "Healthy Control"). Known cases: Parkinson drug on/off and hypnosis are within-group; the bipolar SA vs PC
subtypes and "2-Back > 1-Back -- VSG vs. Healthy Controls" (a group x time F-test filed as `main_effect`) are
between-group. Over the 8 tasks' 35,850 analyses: 7,093 group-kind analyses are between-group, 44 group-kind
analyses are within one group (now allowed), and 1,545 analyses of other kinds compare groups (now excluded;
mostly "main effect of group", "group by task interaction" and "X vs. Y" between diagnoses filed as `main_effect`,
`conjunction` or `no_contrast`). Two earlier versions of the rule were wrong in visible ways (needing opposite
signs missed F-tests; needing any two named groups excluded contrasts pooled over both groups). 10 cases of each
disagreement were added to the group judge, which reads the paper and scores the rule.

**H19 (result on the clean vocabularies). Links between tasks.** `dossier.py connect` over the 8 clean
vocabularies (154 types, 67 min): the propose step and the key match gave 97 candidate links (inverse pairs
checked once). Verdicts: 37 unrelated, 36 analogous, 16 baseline_only, 8 same; 27 say `direct` evidence. The
relation is no longer one bin (it was 26 of 29 analogous). No group difference is `same` as a within-subject
contrast. The 8 `same` links are sound: negative > neutral across emotion regulation, recognition and theory of
mind; group differences in negative > neutral across 3 tasks; go/no-go error > implicit with stop failure >
implicit; go/no-go commission error > correct within no-go with stop failure > success; go/no-go false alarm >
hit with failed stop > go (group versions). Borderline: go > implicit in go/no-go and stop-signal is `same`, though
both are against a baseline. The analogous links read well where the literature pairs the tasks (nogo > go with
stop > go: response inhibition).

But `direct` is overclaimed. Reading the cited sentences for 5 direct links: n-back 2 > 0 ~ Stroop
incongruent > congruent cites a paper that runs both, as different functions ("an N-back task (working memory), a
Stroop task (inhibitory control)"); go/no-go ~ Stroop cites a meta-analysis that separates them ("Response
Inhibition (Go/No-go and Stop Signal) and Interference Control (Stroop and Flanker)"), evidence against the link;
MID gain > neutral ~ n-back gain > neutral cites studies that ran both tasks but relate no contrasts; MID gain >
loss ~ theory of mind positive > negative cites no theory-of-mind paper; emotion regulation decrease > look ~
stop > go is weakly supported ("the inhibition of motor responses helped to downregulate emotional
reactivity"). 1 of 5 holds. Change: `direct` now needs a verbatim `direct_quote` from a cited sentence that relates
the two contrasts; running both tasks is not direct; a paper that separates them goes in `against`. The 35 direct
or same links are queued to be checked again (`dossier.py recheck`).

**H24 (result). What a "group x condition" analysis really is, read from the papers.** `group_judge.py` on
80 cases (22 min), Qwen starting from the record's evidence in the main text. Verdicts by stratum (strata from
the rough cell classifier):
- interaction-shaped cells, condition named: 8 interaction, 1 group at one condition, 1 group main effect;
- interaction-shaped, canonical condition lost (`task > ...`): 7 interaction (the condition is recoverable;
  several are group x time, pre vs post an intervention), 2 group main effect, 1 group at one condition;
- a group term only: 4 group at one condition, 4 group main effect, 1 not a group comparison, 1 interaction (so
  9 of 10 are not interactions, as the cells said);
- a group term with a held condition: 8 group at one condition, 2 interaction;
- no term with two participant groups: 10 interaction (my name match failed, not the record);
- same group on both sides (`A > A`): 8 interaction, 2 group at one condition.
**Correction.** I wrote above that `A > A` canonicals are mostly within-subject factors. They are not: reading
the 10 papers, all compare two distinct groups that the record does list (suicide attempters vs patient
controls, aerobic vs stretching, COMT genotypes, medicated vs unmedicated, modafinil vs placebo cohorts, ketamine
vs saline cohorts). The canonical reads `A > A` because both groups map to the same medical-condition term, so
the normalizer loses the groups' identity. 3 of the 10 also have the group order reversed against the paper
(the bipolar table reports `PC>SA`).
The between-group rule (H24b): of 10 analyses it newly excluded, 9 compare groups (agrees). Of 10 it newly
allowed (group kind, one recorded group), 6 are within-subject (hypnosis vs normal, ADHD on placebo vs
methylphenidate, after subthalamotomy) but 4 are subgroups split within one recorded group (median split into
hard vs easy, fast vs slow stoppers, medicated vs not, JME with vs without HIMAL). The record cannot tell these
apart, so the rule now answers "undecided" for a group kind with one recorded group, and such an analysis gets
no construct until the group judge says it is within-subject. The 34 unjudged undecided analyses in the 8 tasks
(44 in all) are queued for the judge. For the normalizer: a group's canonical label should come from the
record's own group, not its condition term, and the condition of a group x time design is time.

**H24c. The undecided group analyses, judged.** All 34 unjudged "group kind, one recorded group" analyses of
the 8 tasks (9.5 min): 24 within-subject (hypnosis vs normal state, drug-on vs drug-off, methylphenidate vs
placebo in a crossover, pre vs post training or surgery, cocaine vs saline administration), 10 between-group
subgroups (median split into hard vs easy stoppers, medicated vs unmedicated patients, JME with vs without
HIMAL, men vs women). Reading the quotes, the within-subject calls rest on the design sentence ("Each patient was
studied twice", "a paired t test across the whole brain for each subject", "within-participant reductions ...
associated with MPH") and the between calls on the subgroup definitions. The 24 may now get constructs; the 10
stay out. Two side findings: one case is an ALE meta-analysis paper (triage should drop it), and one record named
"Easy > Hard" where the paper reports Hard > Easy.

**H19 (recheck under the direct-quote rule).** 34 links re-judged (21 min): direct evidence fell from 28 to 11,
`same` from 8 to 6. The 11 direct quotes are all verbatim, and `against` now holds the papers that separate the
tasks; the meta-analysis that had been cited for go/no-go ~ Stroop is now cited against it. By my reading 9 of 11
direct quotes relate the two contrasts (go/no-go and stop-signal "engage overlapping but also different brain
activations during successful inhibition"; right IFG "supports motor inhibitory control in the stop-signal task
and affect inhibitory control in the reappraisal task"). Two are weak: stop failure ~ Stroop error quotes a
stop-signal-only sentence, and go/no-go ~ Stroop stays `analogous` on "the cognitive process assessed by the two
tasks is not the same". Before the rule, 1 of 5 checked direct links held.

**H15 (result). Qwen as the record/parse table adjudicator: better than the trust rules where they do not
trust the record, level where they do.** `adjudicate.py` on the 88 judged PR #286 cases (60 min): Qwen picks the right grouping in 52 of
88 against 39 for the trust rules alone; on the 60 design cases 33 vs 19, but on the 28 validation cases 19 vs 20.
Qwen answered `neither` 31 times; its own grouping matched the rules' exactly in only 7. Reading its misses: the
gold is right and Qwen over-splits. 7 of 36 misses split one contrast's cluster list into an analysis per
cluster (FDG-PET "Cluster 1..6"; a 91-cluster VBM table), citing rule 1's "a column whose value changes"; most of
the rest split by hemisphere, ROI row or statistic column. The table rules never say clusters are peaks of one
contrast. The adjudicator's prompt now adds two readings (clusters are not results; count results the way the
paper does, so region, hemisphere and ROI rows of one result stay together unless the paper tested each ROI
separately); a rerun over the same 88 is queued last. Not yet good enough to be the final adjudicator before
upload: it beats the rules by 13 cases overall but loses on validation.
What the two sets are (from `record-regrouping-20261204/REPORT.md`): the 60 design cases are the stratified
sample whose reading produced PR #286's trust rules, and 51 of them fail those rules (so the baseline takes the
table model's grouping, often wrong). The 28 validation cases are a fresh blind sample from other papers, all of
which pass the trust rules (so the baseline takes the record's regrouping, which the judges found right in 20 of
28 outright). "19 vs 20 on validation" is therefore not a failure to generalize: those are tables where the rules
are already good, and Qwen roughly matches them; the gain is on the hard, untrusted tables (33 vs 19). Gold is
the Claude judges' "right by the rules" (design) and blind A/B yes/partly/no (validation; only "yes" counts here).
The two smoke-test cases of H15b are in the scored set (one of each), so the rerun is not clean on those two.

**H15b (setup, from James: a less literal prompt).** The first prompt gave the table rules as the definition of
an analysis, so Qwen fired on every layout cue ("a column whose value changes" made each cluster an analysis),
and my first fix (a "clusters are not results" exception) only added another rule to apply literally. Rewritten
instead: the prompt now says what an analysis is (one statistical result the authors computed and report as its
own finding, usually one thresholded map) and why it matters (a split turns one experiment into several fake
ones; a merge mixes effects; both errors cost the same); it asks Qwen to work out from the caption, methods and
results which results the table reports before grouping rows, and it presents layout as evidence that can mark
separate results (contrast, group, seed, direction columns) or only sort one result's peaks (cluster numbers,
lobes, regions, hemispheres, peak vs subpeak, threshold tiers), with the table rules as guidance to apply with the
question "did the authors compute these as separate tests?". The answer must list those results, each with a
verbatim quote, and the check refuses an answer whose number of analyses differs from the number of results it
listed. The cluster exception was removed. Smoke test: both cluster cases Qwen had split now come out right, with
"the 91 numbered clusters are merely the spatially connected components (thresholded blobs) of that one map, not
91 separate tests". The full 88 are queued (`adjudicate-v3`), to be compared case by case with the first run,
watching for the opposite error (merging distinct results).

**H20 (result). Qwen settles re-links of stale record analyses, and the "no review" tier needs review.**
`relink_judge.py` on 75 stratified re-links (25 min), Qwen starting from the record's evidence in the main text:
- auto (full coverage, names share a word, 2+ points; the tier proposed for re-linking without review), 15:
  same 10, reversed 2, different 2, no answer 1;
- names differ, 20: same 16, different 3, no answer 1;
- partial coverage, 20: same 15, different 5;
- sides swapped, 20: reversed 11, same 6, different 3.
In 10 cases Qwen named another parse set as the record's analysis. My check of 18 verdicts against the quoted
sentences: all 18 right. The auto tier's 4 are real: two reversed (the record says younger > older, the set holds
the paper's older > younger peaks), two a neighbouring contrast (SilT > SemT matched to the LexT > SemT points;
an NRS-5 analysis matched to the NRS-3/5 set, where Qwen named the right set). The 6 sides-swapped `same` verdicts
are reworded names ("controls > MDD patients: positive > rest" vs "positive > rest: controls > patients"), and
two catch a wrong name (the record's "HCU > controls (lower ReHo)" is HCU < controls; a set named "unimodal
bilinguals > monolinguals" whose points the paper reports for monolinguals > bilinguals). The `different` verdicts
name what the proposed set is (left vs right visual field, increase vs decrease, a 2-point subset of a 15-point
table, symbolic vs nonsymbolic, a regression vs a category contrast). The one failure was Qwen's JSON carrying a
raw tab copied from a table row; the parser now accepts control characters in strings.
So matching on quoted points re-links the wrong analysis about 4 times in 14 even in the safest tier: re-links
should be judged before they are applied. Cost at 20 s a case (4 parallel): the 4,278 non-auto candidates about
24 GPU-hours, the 9,723 auto ones about 54, all 20,143 about 112. Not started: James to choose.

**H25 (setup). One reconciliation per paper instead of four separate judges.** The table adjudicator, re-link
judge, contrast verifier and group judge each settle one disagreement between the record and the coordinate
parse, and each was right the same way: reading the main text. `reconcile.py`: per paper, Qwen gets the focus
tables (rows numbered, from `parsed_paper.json`), the current parse's sets on them (rows, from
`coordinate_parse.json`), the record analyses that touch them (linked to those sets, quoting their points, or the
focus analysis) with their evidence located in the main text, and the paper's sentences. It returns the analyses
the paper reports: name, task, positive and negative sides, design (within / interaction / group_at_condition /
group_main / correlation / conjunction / other), rows per table, parse sets and record analyses it corresponds
to, overrides, and verbatim quotes; every record analysis shown must be placed or listed as not found. Cases:
the 30 Stroop gold papers (focus: the gold analysis; 19 have a focus table, 11 are prose) and the 88 adjudicator
tables (design graded by rows, validation by coordinates). Scoring: Stroop by a derived label (colour-word Stroop,
incongruent > congruent, within) and usable (label plus coordinates) against the hand verdicts; tables by the
partition of the rows involved against the judged-right grouping. Packets: median 6k characters, largest 41k.
Smoke test, 3 papers (6 min, sharing the GPUs): the design table right; the Stroop paper re-linked its stale
prose analysis to the current set with the same IPL point (fixing the missing coordinates), but labelled "high
conflict > low conflict" in an expectancy x congruency design as incongruent > congruent (overreach); the
validation table (amygdala ROI x contrast) came out as one analysis per contrast with both ROIs' peaks, where the
gold, following the table rules, wants one per ROI x contrast. That is a definition question, not a misreading.

**ROI census (James asked how many analyses are ROIs; I misread it as a request to filter pools, and the pool
filter is off by default again: `members_of(keep_roi=False)` applies it).** Census of the record's `spatial_scope` over
the catalog (428,554 analyses): whole_brain 325,496 (76.0%), roi 90,380 (21.1%, in 20,245 papers), not
extracted 5,032, searchlight 3,839, and 500+ free-text values (white-matter skeleton, partial volume, "whole_brain
and ROI"...). Of the 334,882 analyses with coordinate sets, 48,603 (14.5%) are roi; in the 8 pilot tasks 6,918 of
35,850. The field under-labels ROI: all 6 analyses of the amygdala-ROI table of H25's smoke test ("Left amygdala
ROI (Anger vs shapes)") are recorded as whole_brain, and of the 30 hand-checked Stroop analyses 3 that I noted as
ROI are recorded as whole_brain (ROI centres of mass; a single ACC peak footnoted "ROI analysis"; small-volume
correction in 15 mm spheres). 5,522 whole_brain analyses with coordinates have ROI wording in their own name or
definition. `pool_agent.roi_reason`: an analysis is ROI when the record's scope says ROI, small volume or partial
volume, or its name or definition says ROI, region of interest, small volume, SVC, VOI or an N mm sphere;
`members_of(keep_roi=False)` leaves them out of a pool (logged in `pool-excluded.jsonl`). The misses that only
the methods, caption or footer reveal need the paper read: the reconciliation now reports each analysis's scope
(whole_brain / roi / small_volume / partial_coverage / unclear) with a verbatim quote.
**Bug fixed on the way.** `members_of` yielded (article, name, definition), and the between-group rule read the
name as the analysis id, so in real runs it excluded nothing (my test had built members by hand). Members now
carry the analysis id, and between-group analyses leave pools one by one, like ROI ones, instead of a type losing
its constructs because 2 of its 368 members compare groups. Pilot pools: 6,594 analyses, of which 949 leave as ROI
by scope, 205 as ROI by wording, 77 as between-group; 4 of 121 types (small recognition types) are left with no
members. The Stroop incongruent > congruent pool: 375 analyses in 177 papers -> 300 in 158 (73 ROI in 28 papers,
2 between-group).

**The target (from James, 2026-12-06).** What has to work well is the Cognitive Construct Atlas as a Cognitive
Atlas replacement: studyset `SEQAMjFz8pit` (15,216 studies; 52,719 atlas analyses carry constructs in its
annotation), built on beast in `/data2/james/atlas-catalog-20261128/build-v4j`. The contrast normalization,
construct linking and record/parse audits here are judged by whether they make those analyses and links right.

**ROI analyses in the atlas.** Every one of the 52,719 atlas analyses maps to a record analysis
(`export/export.tsv.identities.jsonl`, base study -> article via the catalog). None has the record's scope `roi`:
the export already drops those. But 1,181 (2.2%, in 675 papers) are recorded as whole_brain while their own name
or definition says the analysis was restricted: small-volume correction 553 ("with small-volume correction in
medial temporal lobe", "SVC-corrected"), ROI or ROIs 446, regions of interest 65, VOI 39, a priori region 7. In a
sample of 10 flagged by their definition, 9 are restricted analyses; the miss is a localizer run "to localize
candidate prefrontal ROIs". List: `runs/atlas-roi-wording.tsv` (Neurostore analysis and study ids, article,
record analysis, cue, name, definition). The rest are not visible from the record: of the 30 hand-checked Stroop
analyses, all recorded whole_brain, 3 are ROI or small-volume, shown only in the methods or a footer (about 10%,
with a wide interval on 30). Reading the paper is the only way to find those; the reconciliation's quoted scope
measures it on its 118 papers.

**H26 (setup). Audit the atlas's own analyses.** The atlas's entries come from automated readers: a contrast
identity (task, positive, negative and held atoms, frame, direction) per analysis, and constructs per analysis
from one of several rules (`constructs/analysis_constructs.json`: own reading 19,332, carried from another
analysis 14,319, the task's constructs 13,125, a table reading 5,270, deactivation 1,238, claims 837, coarse 632,
pool 279). `atlas_audit.py`: for one atlas analysis, Qwen starts at the record's evidence in the main text and
judges the contrast identity (correct / wrong / unclear), the spatial scope (whole_brain / roi / small_volume /
partial_coverage / unclear), the design, and each construct link (supported: the paper says this contrast
measures or engages it; weak: only the task is said to, or the quote only describes the task; unsupported;
wrong_polarity), plus up to 3 constructs the paper names for this contrast that the atlas lacks, all with
verbatim quotes. Sample: 130 analyses, 10 per construct source (7 sources; the deactivation analyses' papers are
not in the sentence index) and 60 at random from the 48,454 atlas analyses whose papers are indexed. Smoke test
(2 analyses, 4.5 min): a music > speech contrast's identity, scope and links check out; a Know > Remember
(placebo group) analysis is linked to encoding (unsupported: a retrieval contrast) and recognition, and lacks
familiarity, the construct the paper defines Know by ("the recognition being based primarily on feelings of
familiarity"). Qwen called recognition `supported` on a sentence describing the task instructions; the prompt
now says that is `weak`. Queued after the reconciliation; the pilot-task construct jobs follow, and the gate and
Stroop-verifier reruns moved to the end of the queue.

**Rule (from James, 2026-12-06): a task is a paradigm; stimuli and response are its implementation.**
Colour-word, counting, numerical and other Stroop tasks whose main contrast is incongruent > congruent are one
task, the Stroop paradigm; the stimuli, what conflicts with what, and the response and its modality are recorded
per paper as implementation facets, not a separate task. A variant follows from the contrasts a paper runs: a
valence contrast makes the emotional variant, still within the Stroop paradigm (James: a task is partly defined by
its contrasts). Changes: the re-label job (H13) now returns the paradigm (the two Stroop inventory ids map to
one), the implementation (stimuli, conflict, response, modality) and a contrast-defined variant, scored at the
paradigm level; the contrast verifier asks whether the task is an instance of the pool's paradigm and records the
implementation; the reconciliation's Stroop scoring and the atlas audit judge the paradigm, not the stimuli.
The hand reference was re-decided under the rule (`verdicts-stroop-inc-con-paradigm.json`, originals kept as
`task_colour_word`): 27 of the 30 analyses are the Stroop paradigm (face-word, arrow-word, counting, crossmodal,
auditory, size-word and emotional face-word versions included); 3 are other paradigms (an affective go/no-go, a
valence-by-sign conflict task, a colour flanker). The verifier run made under the old colour-word rule agrees with
the new reference on task 20 of 30 (it called those versions `no`); it is queued again under the new rule, before
the run over all 375 Stroop analyses, which now names the paradigm. Whether the inventory should merge
`hedtsk_stroop_color_word` and `hedtsk_emotional_stroop` into one paradigm is James's call (shared with the atlas).

**H25 (result). One reconciliation per paper works, but its sides must be written in the paradigm's atoms.**
`reconcile.py` over 118 papers (about 2 h of the 4 GPUs, two runs): all 118 submitted and passed the checks.
- Tables: 36 of 59 gradable design tables grouped as the judges said (the separate adjudicator: 33 of 60; the
  trust rules: 19); 13 of 20 gradable validation tables.
- Scope: of the 30 Stroop gold analyses (all recorded whole_brain), Qwen found 5 restricted with a quote (2 small
  volume, 2 ROI, 1 partial coverage); my hand notes had 3.
- Stroop label against the paradigm-level reference: the string scorer says 20 of 30, but reading the 10
  disagreements, 7 are the scorer failing on Qwen's wording ("IC words" vs "CC words", "interferent" vs
  "congruent", "RI (response-incompatible)" vs "CO", a task named "face-word congruency task" without the word
  Stroop, a held "response-repetition blocks" qualifier tripping my exclusion of "response"); 1 is Qwen fixing
  the gold's own complaint (the parse set mixed incongruent > congruent rows with congruent > incongruent rows;
  Qwen split it at the printed "Congruent > incongruent" header, so the reconciled analysis is right); 2 are
  cases the gold calls unclear (one is the "high conflict" overreach of the smoke test). By my reading about 28
  of 30 agree.
Lesson: free-text sides cannot be scored or pooled exactly. Next: the reconciliation writes each analysis's sides,
held context and implementation in the paradigm's condition atoms from `atlas_vocab.py` (H27), so the record's
conditions, the atlas identity and the audit all speak one vocabulary.

**H27 (setup). Each paradigm's condition vocabulary, in the atlas's own atoms.** James: records list each task's
conditions; an analysis combines conditions with signs, and "contrast" is a reductive word for how conditions are
compared; for the atlas the focus is simple within-subject comparisons, with a simple vocabulary per task and
facets that can be compared. The atlas identity already has that shape (positive atoms vs negative atoms, held
atoms, material atoms; Stroop: 564 atlas analyses, 147 incongruent > congruent, 46 incongruent > neutral, 22
negative > neutral, 75 with empty sides; `stimulus:words` 379, `stimulus:numbers` 13). My dossier vocabularies
used another string form, so they do not apply to atlas analyses directly. `atlas_vocab.py`: per paradigm, every
atom with counts and the record's condition phrases behind it (cell levels paired with the atoms on their side),
every identity with counts, and examples of empty-sided analyses; Qwen writes axes with roles (comparison,
context, implementation, baseline), aliases, simple contrast types as positive vs negative atom sets (inverse,
baseline, variant), and rejections; checks require every identity reported by 3+ papers to be a type or
rejected; `apply` assigns each atlas analysis to a type deterministically and keeps its held and implementation
atoms as facets. Stroop pilot (5 min): 13 types (the congruency core and inverses, incongruent and congruent >
neutral, previous-trial congruency, naming vs reading, and the emotional variant's valence types marked
`variant: emotional`); stimulus, modality, judgment and articulation as implementation; 318 of 564 analyses typed,
75 empty, 82 comparing only context or implementation atoms (switch > repeat, gain > neutral inside a Stroop),
89 untyped. Faults the checks now catch or the prompt now rules out: mostly-congruent blocks filed as a congruency
value (a block property is its own context axis), fixation and rest filed as implementation (a `baseline` role),
and `key=value` strings left as values. All 8 paradigms are queued first.

**Rules (from James, 2026-12-06), refining the task rule above.** (1) The analysis is the first-class citizen;
a task is a downstream consequence of what its analyses compare, identified by which contrasts they normalize
onto. Stimuli and response stay implementation facets (colour-word, counting, numerical Stroop with incongruent >
congruent are one task), but contrasts can make another task: valence comparisons in a "Stroop" paper mean the
emotional Stroop, a separate task, and contrasts atypical for a task may motivate a variant or a new task. James
accepts the circularity (the same data can be analysed differently): tasks are grouped by what their contrasts are
about. (2) A contrast and its inverse may share a construct with the relationship inverted: this is the polarity
of H21 (`engages` / `decreases_with`), kept as is. (3) Evidence for a contrast-to-construct link may come from any
paper that ran the contrast, whole-brain or ROI, any population; only group-difference types get no constructs.
Changes: the construct job gathers its evidence papers from every member analysis again (ROI and group studies
included); the re-label job treats the emotional Stroop as its own task, chosen when the paper's analyses compare
valence; the vocabulary step no longer tags variants inside a task: a comparison that belongs to another task is
rejected naming that task (a related inventory id, or `new: <name>`), and `atlas_vocab.py retask` lists analyses
whose comparison fits another task's vocabulary (or is rejected toward it) rather than their own. The vocabulary
run now covers the conflict family too (emotional Stroop 98 atlas analyses, flanker 211, Simon 98, generic
interference 206, MSIT 87) next to the 8 pilot tasks, so contrasts can be compared across those tasks.

**Order (James corrected me).** Not "normalize the analyses first": (1) text-based matching assigns tasks (the
atlas's current assignment stays the start); (2) each task's contrasts are found from its own analyses (the
per-task vocabulary); (3) an audit moves analyses between tasks by the contrasts they report, or splits them off:
if a number of papers in the Stroop task report a valence contrast, those papers and that contrast support an
emotional Stroop task of their own. `atlas_vocab.py retask` (per analysis) is replaced by `split`, which works on
task instances (one paper's task as the record lists it): an instance whose analyses report a comparison the
vocabulary rejected toward another task, or `new: <name>`, points there; it is proposed to move when that is all
it reports, or marked `mixed` when it also reports the task's own types (a paper may run both tasks); a move or
split is proposed when 3+ papers support it, with the papers and contrasts listed for review.

**H26 (interim finding). Missing-construct suggestions mix claims with mentions.** James asked whether a
suggested construct is one Qwen reasons the contrast measures, or merely mentioned. Reading 14 of the audit's
suggestions with their quotes: about 8 are claims about this contrast or its design (novel > repeated shapes ->
priming, "Activity associated with priming was isolated by comparing novel versus repeated shapes"; RAPM > easy
control -> problem solving; O2 > N -> temporal resetting, the study's aim), about 3 are background literature
("A growing literature now demonstrates that recollection involves contextual reinstatement"), and about 3 are
not constructs (a repetition decrement, a dopamine-gene effect, a group difference). The check verified only that
quotes are verbatim, not what they say. Now every quote in the atlas audit and in the construct-linking step
carries its kind: `design` (the comparison was built to isolate it) or `result` (the authors interpret this
contrast's result as reflecting it) can support a link; `task` and `background` make it weak at most; a
suggestion must be a cognitive process or function, not a finding, region, gene or group difference. The running
audit started under the old prompt, so its link and suggestion verdicts are re-judged under the new one.

**H26 (result, old evidence rule). About a fifth of atlas contrasts look wrong.** `atlas_audit.py` over 130 atlas
analyses (66 min): contrast identity wrong in 35 (27%); in the 60 sampled at random, 14 (23%). Scope: 8 recorded
whole_brain are ROI or small volume (2 of the 60 random). Design: 124 within, 5 interaction, 1 group main effect.
Links (lenient prompt, before the evidence-kind rule): 131 of 321 supported, 94 weak, 87 unsupported, 9 wrong
polarity; these are re-judged by `atlas-audit-v2` under the evidence-kind rule. My check of 10 "wrong contrast"
verdicts against the quotes: about 8 are right. Wrong task 3 (a passive face-viewing paradigm filed as face
identity matching; persuasive gambling messages as risky decision; naming-to-definition as semantic judgment),
garbled or empty identity 3 (a positive - negative outcome contrast recorded as all atoms > nothing; a
correct-trials > baseline contrast with `accuracy:error` on its positive side; unfamiliar > familiar music with
empty sides), reversed 1 (think/no-think: the paper's table reports suppress > recall), wrong sides 1 (semantic >
phonemic fluency where the paper reports difficult > easy letter fluency). Two look like overcalls (an old > new
contrast that matches; a self > baseline whose negative side is arguably the physical judgment). Wrong tasks are
a large share, which supports doing task identity before contrasts.

**H27 (result). Per-task vocabularies in atlas atoms, and the first move/split proposals.** `atlas_vocab.py run`
over 13 tasks (28 min): 11 clean, n-back empty (each answer hit the 12,000-token limit: 381 atoms, 452
identities), go/no-go out of fix rounds (the check did not say an empty negative side is the implicit baseline);
both rerun with 18,000 tokens, a clearer message and 3 fix rounds. Stroop: 7 types (interference and its inverse,
incongruent > neutral, facilitation, naming > reading, previous-trial congruency and its inverse); stimulus,
modality, judgment, articulation and writing system as implementation; mostly-congruent blocks aliased to a
`proportion` context axis; valence comparisons rejected as "the emotional/affective Stroop". `split` (instances
= one paper's task): Stroop -> emotional Stroop, 21 papers (15 instances report only valence contrasts and move;
6 also report congruency types: crossed Stroop x valence designs such as "an affective Stroop task", left for a
ruling); stop-signal -> go/no-go, 7 papers (nogo > go); recognition -> a new "repetition priming" task, 9 papers
(repeated vs first presentation); recognition -> autobiographical memory, 3 papers (self > other). The moving
Stroop instances' titles are emotional Stroop papers ("Neural correlates of the individual emotional Stroop in
borderline personality disorder", "emotion-modulated Stroop interference", "linguistic cues related to death").
A bug made 38 emotion-regulation papers point to a "chanting" task: a rejection with empty comparison sides
matched every context-only analysis; empty sides now match nothing. Applied counts (8 pilot tasks): Stroop 269 of
564 typed, MID 310 of 766, go/no-go 405 of 696, emotion regulation 387 of 631, recognition 471 of 1,394, theory
of mind 423 of 1,574, stop-signal 180 of 429.

**H26 (result under the evidence-kind rule). A third of atlas construct links are supported by what papers say
about the contrast.** `atlas-audit-v2`, the same 130 analyses (74 min), every link quote labelled design / result
/ task / background: of 319 links, 106 supported (54 by a design statement, 52 by a result interpretation), 126
weak (81 task-level only, 26 background, 19 a design or result statement that only partly fits), 83 unsupported,
4 wrong polarity. The 60 random analyses: 57 of 173 links supported (33%). By the atlas's construct source
(15-22 links each, so rough): carried 50%, reviewed table 50%, reader 41%, coarse 35%, claims 33%, pool 25%,
inherited from the task 19%. Contrast wrong 38 of 130 again (18 of the 60 random); scope restricted 12 (6 of the
random). My check of 10 link verdicts against the quotes: all 10 read right -- the unsupported ones are an alcohol
> placebo drug contrast at neutral faces linked to emotion recognition (the atlas misread it as face perception
> baseline), motor > off linked to music perception, number addition > number control linked to cognitive
effort, foil > target linked to encoding where the paper says priming; the supported ones have design or result
statements about the contrast (encoding > recognition -> memory acquisition; painful hot > warm -> pain;
high > low demand -> cognitive load). So the atlas needs S8 (constructs judged per contrast type with quotes)
before release: inherited task constructs are mostly task-level, and a wrong contrast drags wrong constructs.
The n-back and go/no-go vocabulary rerun hit the server's context limit (an 18,000-token answer on top of
n-back's prompt) and the error ended the job; one task's request error now fails only that task, the packet size
is a setting, and the two run again at 14,000 tokens with a 42,000-character packet.

**H21 (result under polarity and evidence kind). Construct links per contrast type.** `pool_agent.py
constructs` over the 89 pooled types of the 8 pilot tasks (29 min), with polarity, evidence kind (design or
result only) and evidence from any member paper: 88 types got 116 links (78 design, 38 result; 101 engages, 15
decreases_with). n-back: every high > low load type links working memory `engages` and every low > high inverse
links it `decreases_with` (1 > 3, 0 > 2, 0 > 1...); baseline > 2-back links self-referential processing
`decreases_with`. Stop-signal: success > failure now links response inhibition (v1 gave it error detection, a
failure-side process); failure > success links error detection. The quote judge runs on these next.
**H27 (n-back, go/no-go).** At 14,000 tokens and a 42,000-character packet: n-back 30 types (the load ladder with
inverses, against control, fixation, rest and implicit baselines, high > low; typed 618 of 1,381), go/no-go 11
(typed 342 of 696). n-back also typed valence, emotion, incentive, congruency and cue-validity comparisons: by the
task rule these may mark emotional or reward n-back tasks the inventory lacks (James to decide). The check
forbade baseline atoms on a positive side, so 5 deactivation contrasts (fixation > 2-back, control > 2-back) were
rejected in 4 tasks; a positive baseline side now makes a `deactivation` type (the inverse of its task > baseline
type, linked with the opposite polarity), and those 4 tasks are queued again.

**H21 (quote judge on the new links).** `judge_quotes.py` over the 116 links (13 min) classifies each cited
sentence: 135 claim the construct for this direction, 22 for the comparison only, 33 for another comparison, 82
topic only, 2 unrelated. Per link, 81 of 116 (70%) have a sentence claiming the construct for this contrast or
its direction; 21 cite only topic sentences ("describes activity during incongruent trials and associates it
with cognitive control demands" for incongruent > implicit), 14 only claims about another comparison (a negative
> positive valence claim about faces cited for a word-valence type). Against the atlas's own links (33%
supported, H26), judging constructs per contrast type with quotes roughly doubles the support rate, and the
quote judge still catches overclaims the evidence-kind rule lets through.

**H27 (stability).** The rerun meant only to admit deactivation types rewrote Stroop from scratch: 4 types,
where the run before had 7; the previous-trial congruency pair (the congruency sequence effect) was rejected as
"a context axis, not a trial-level comparison", and naming > reading as implementation. Temperature 1.0 makes
single runs disagree, and the earlier file was overwritten. Now each task gets 3 independent runs
(`vocab-<task>.r<k>.json`, all kept) and `consensus` merges them: the majority role per axis, aliases, types and
rejections kept when 2 of 3 runs agree (types matched by comparison atoms under the merged roles and aliases),
inverses recomputed, the same checks run on the merged vocabulary, and the share of types present in every run
reported as the stage's stability gate. The current single runs are run 0; runs 1 and 2 are queued first.

**H27 (consensus of 3 runs).** Runs 1 and 2 for the 13 tasks (53 min) plus run 0: 201 distinct types, 176 kept
by 2 of 3 runs, 148 (84%) in every run (Stroop 4/4, MID 18/20, n-back 27/32, go/no-go 12/14, emotion regulation
21/23, recognition 23/33, theory of mind 23/28, stop-signal 7/7). Typed after merging: Stroop 262 of 564, n-back
627, go/no-go 415, MID 314, emotion regulation 379, recognition 487, theory of mind 419, stop-signal 193. Split
proposals that survive: Stroop -> emotional Stroop 21 papers; stop-signal -> go/no-go 7; generic interference ->
emotional Stroop 5 (negative > neutral); repetition priming does not survive the merge. But consensus is only as
good as the rule: all 3 runs rejected Stroop's previous-trial congruency comparison (the congruency sequence
effect) as "a context axis", because my prompt named previous-trial congruency as the example of a context axis.
Likewise theory of mind's human vs computer agent (filed as implementation), recognition's retrieval vs encoding
(filed as context) and Stroop's naming vs reading. An axis's role now follows use: if 3+ papers compare its
values directly it is a comparison axis (it can still be held elsewhere), and the check refuses a rejection of
such a comparison unless it names the task it belongs to (faces > objects -> face perception). The v1 runs are
archived (`runs/atlas-vocab/archive-v1`); 3 fresh runs per task are queued.

**H27 (fresh runs under the use rule).** 3 new runs per task (78 min): Stroop now 7 types, 6 in every run
(interference and facilitation as inverses, incongruent and congruent > neutral, naming > reading, and the
congruency-sequence pair, post-congruent vs post-incongruent), valence rejected toward the emotional Stroop.
Stable: flanker 4/4, Simon 3/3, go/no-go 13/13, emotion regulation 21/23, n-back 27/33, MID 18/22. Unstable:
recognition 6 of 19 kept types in every run (14 problems after the merge), theory of mind 15/26, stop-signal 7/12;
recognition and theory of mind get 5 runs. Split proposals: Stroop -> emotional Stroop 21 papers; recognition ->
a new "emotional recognition memory" task, 19 papers (negative > neutral); generic interference -> emotional
Stroop 5; MID -> a flanker-type conflict task 3 papers (all mixed: papers crossing reward with congruency).

**H2 (rerun after the axis-tool fix): worse, not better.** `gate-tools-v2` on the normalize-v2 gate (100 tasks):
task 85/100 (87 before), manipulated axes 228/587 = 38.8% (54.8% before; the no-tools run had 51.0%), family 91,
condition kind 96.9%. The word-overlap ranking of `axis_values` (H2's fix) lowered agreement with Claude on axes
by 16 points: S2b's axes gate (80%) is further away. To look at: which axes the new ranking suggests, against
Claude's labels.

**Ops.** The runner exits when its queue is empty and stops the server (20:24): the verifier jobs had failed at
once because their pool description held parentheses, which the runner's shell parsed. The GPUs sat idle
until 20:26; the runner was restarted (GPU_NOTES logged). Next: construct links per atlas contrast type (S8 on the
consensus vocabularies: 141 types reported by 3+ papers in 12 tasks).

**S8 on the atlas vocabularies (construct links per atlas contrast type).** `atlas_vocab.py constructs` over the
141 consensus types reported by 3+ papers in 12 tasks (47 min): 132 types got 175 links (99 design, 76 result;
153 engages, 22 decreases_with), 9 none. The conflict tasks: Stroop incongruent > congruent -> cognitive control,
response conflict, inhibition of prepotent responses; congruent > incongruent -> response conflict
`decreases_with`; post-congruent > post-incongruent -> conflict adaptation and proactive control `decreases_with`;
emotional Stroop negative > neutral -> emotional processing, attentional bias; flanker and Simon incongruent >
congruent -> response conflict, stimulus-response conflict; error > correct -> error detection, performance
monitoring. The quote judge runs on them next.

**H27 (5 runs for recognition and theory of mind): more runs do not stabilize them.** Recognition 52 distinct
types, 27 kept, 4 in every run; theory of mind 30 distinct, 23 kept, 2 in every run (with 3 runs: 6 of 19, 15 of
26). The instability looks like a property of the task ids: each holds several paradigms (recognition mixes
encoding, retrieval and subsequent memory; theory of mind mixes false-belief stories, cartoons, animations, trait
judgement), so these need the split audit and paradigm work before a vocabulary.

**H12 (recalibration at the paradigm level).** `verify_contrast.py` against the paradigm reference: label 23/30,
usable 25/30, task 29/30, sides 23/30, direction 25/30; 4 analyses the reference calls wrong were accepted. Of the
7 disagreements, 3 are verifier errors: the sub-type rule failed to reject a semantic-incongruent vs congruent
contrast (the paper names RI vs CO as the standard effect) and was over-applied to reject a response-incompatible
vs congruent one that is that paper's standard contrast; a left vs right DLPFC connectivity laterality index was
accepted. The rest are borderline (a set mixing both directions, which the reconciliation splits; the valence x
sign task, which the paradigm reference counts as another paradigm; two the reference marks unclear). The morning
run (H12) was made with a queue line whose unquoted `>` cut the pool description short, so this is the cleaner
measurement; it misses the 80% usable gate's spirit on false accepts (4 of 30).

## 2026-12-07

**H21 at atlas scale (quote judge on the 175 atlas construct links).** `judge_quotes.py` on
`runs/atlas-vocab/constructs.jsonl`: 116 of 175 links (66%) have a sentence claiming the construct for this
contrast in this direction; 17 more (10%) claim it for the comparison without a direction; 15 cite a sentence about
another comparison and 27 only a sentence on the topic. The pilot was 81 of 116 (70%), so the rate holds on the
atlas's own vocabularies. Weakest: n-back (19 of 36 this direction, 9 topic only) and go/no-go (8 of 15); strongest
the conflict tasks and theory of mind (22 of 28). Summary script `scratch/jq_atlas.py`.

**H12 on the whole Stroop pool (375 analyses, 177 papers).** The paradigm-level verifier calls 273 correct, 101
wrong, 1 unclear. The wrong ones are almost all the Stroop contrast crossed with a second factor that the record's
cells do not carry: session or treatment change (29), connectivity (PPI, Granger; 26), masked or
difference-of-differences contrasts (the Chinese vs English Stroop paper alone gives several), memory outcome,
proportion congruent, previous-trial conflict, an inflammation challenge, group differences (7); 10 are another
paradigm (affective go/no-go, flanker). Crossed with the atlas: of 147 atlas analyses typed `stroop_interference`,
21 (14%) are called wrong; of the 226 pool analyses the atlas build left out, 80 (35%) are. So the build's filters
remove most of these, but a second factor that never reached the record's cells goes through as plain
interference.

**H28 (new): the second factor is the main contrast error, and reading the text finds it.** Hypothesis: for any
task, an analysis typed as a simple contrast is wrong mainly when the paper crossed it with another factor (time,
group, seed, mask, another task variable) that the record dropped, and the verifier's reading catches this. Test:
the same verifier on two harder tasks with the atlas types as pools, built by `spotcheck_packets.py --atlas`
(byte-identical to the old builder on the Stroop pool): incentive delay `reward_vs_neutral` (120 analyses, 70
papers) and theory of mind `mental_vs_physical` (160, 93). If the wrong verdicts are again mostly second factors,
a per-analysis second-factor check belongs between typing and construct linking (S-stage gate), and the record's
cells should be repaired from it. Note: the incentive-delay vocabulary pools cue and outcome phases into one type
with phase as a facet; the pool description says so.

**H28 result (two harder tasks): the second factor is Stroop's main error, not every task's.** Atlas types as pools,
paradigm-level verifier:
- Incentive delay `reward_vs_neutral`: 104 of 120 correct (16 wrong, 13%). Wrong: 8 another paradigm under the
  task id (social incentive delay, passive reward-anticipation tasks), 4 another condition (loss vs no-loss, the
  record's sides reversed), 2 parametric contrasts, 1 interaction (reward x repetition), 1 three-level motivation
  contrast.
- Theory of mind `mental_vs_physical`: 149 of 160 correct (11 wrong, 7%). Wrong: 9 another paradigm (empathy,
  animacy or rational-agent, cueing), 1 cue contrast, 1 parametric.
- Stroop's atlas-typed analyses for comparison: 21 of 147 wrong (14%), mostly second factors.
Hand check of 12 accepted analyses (6 per task) on the record and the sentences the verifier cited: all 12 right
(belief > photo localizers, Frith-Happe ToM > random, MID gain vs nongain anticipation, a child incentive delay
validated against MID). Not a main-text read, so false accepts are bounded only loosely (Stroop's calibration had 4
of 30). So the error mix depends on the task: crossed factors where papers build designs on top of a classic
contrast (Stroop), sibling paradigms under one task id where the task name is generic (incentive delay, theory
of mind). The split audit cannot see the second kind (a social incentive delay compares gain with neutral just
like MID), but the verifier's task question does. Both kinds are caught by one reading per analysis, so a
per-analysis verifier gate over every typed contrast is the general tool: `verify_types.py` runs it per type with
the vocabulary's label as the pool (queued for go/no-go, stop-signal, emotion regulation, flanker, Simon: about
1,050 analyses). Cost about 22 s per analysis with 4 workers. Running next: n-back 2-back > 0-back (203).

**Long-tail spot check (Stroop, 7 untyped analyses, one per contrast, read in the paper).** Question: can the
paper itself give the contrast a construct? Yes in all 7, each from a design or result sentence:
oddball colour > oddball control (gjer474qrvkv, s302 "isolated an attentional component ... distract attentional
resources": selective attention; atlas already has it); response switch > repeat (ditoltcaiwjm, s69 "motor control
component was measured as" RS - RR: motor control; atlas has it); Chinese congruent > English congruent
(673keekjbzs5, s213 occipital word-form regions: visual word or script processing; atlas has interference
resolution and automaticity, wrong for a no-conflict contrast); incongruent > neutral in mostly-congruent blocks
(674k2uvwc5i5, named "reactive control" in the paper: reactive control; atlas has interference resolution);
low > high expectancy of incongruent trials (inrx3xu2ig33, s4, s51: proactive control, decreases_with; atlas has
none); pseudohomophone > exception word (2klotuxfokpa, s198 "reflect differences in decoding strategy":
phonological decoding; atlas has lexical access, the other side's process); view > congruent > incongruent
(rcken3hsqukg, s267 amygdala and IFG "decreased as the goal-directed load increased": cognitive load,
decreases_with; atlas has emotion perception). Atlas constructs right in 2, defensible in 2, wrong or missing in
3. Three of the 7 are not really Stroop long tail: two are other paradigms under the Stroop id (a reading and
attention-cueing hybrid; an emotion-cognition load design) and one has garbled atoms (neutral items normalized to
stimulus:symbols; it is incongruent > neutral with context mostly-congruent as a facet). So per-analysis linking
from the analysis's own paper is workable for the long tail, after the verifier's task and sides check.

## 2026-12-07 — S8a pilot: per-analysis constructs from each analysis's own paper

James asked for single-paper linking of every analysis, typed or not. `own_constructs.py` runs one Qwen pass per
paper (10 analyses per call). Code first picks candidate sentences for each analysis: the words of its levels,
name and definition, and the paper's own expansions of abbreviations, weighted by rarity, plus a claim verb.
Qwen reads those, can grep and read the rest of the paper, and returns up to 3 constructs per analysis, each with
its evidence sentence ids, or a `none_reason`.

Two pilots: pilot 1 is the 7 long-tail Stroop papers I read by hand (52 analyses); pilot 2 is 12 random papers
across the 13 tasks (31 analyses). I graded every pilot 2 link against the paper.

| Version | Change | Hand cases (7) | Pilot 2 right or defensible (31) | Main error |
|---|---|---|---|---|
| v1 | — | 6 | 25 | 4 deactivation and inverse contrasts linked to "new: default mode network"; one polarity flipped |
| v2 | a construct is a mental process, never a region or network, never a property both sides share; analyses deduplicated | 6 | 25 + 5 defensible nones | Qwen leaves inverse contrasts unlinked; same polarity flip |
| v3 | Qwen names the side with more of the construct (`more_on`) and code maps it to engages/decreases_with; `links` mirrors a link onto the paper's reverse comparison with the polarity flipped | 7 | 28 | task-level framing sentences cited as evidence |

- **Polarity:** asking "which side has more of it" fixed the flip that "decreases_with" invited, on "view > congruent > incongruent".
- **Mirroring:** done in code, not by Qwen. An analysis left without a link takes the link of its reverse comparison in the same paper: sides swapped, the same held levels, polarity flipped, marked `mirrored:<ns>`. In v2 this linked 4 analyses that had none, e.g. sEnC−sChC from sChC−sEnC.
- **Duplicate identities:** 1,876 Neurostore analyses map to two or more record analyses (`_2` splits), so v1 asked about some up to 4 times. The build now keeps the first. The other record contrasts of such an analysis are not linked: this is open.
- **Remaining errors in v3:**
  - incongruent > baseline and congruent > baseline both cite the abstract's framing of the whole Stroop task (s3).
  - One link names the teacher, who is the partner on both sides ("social power").
  The quote judge (judge_quotes) is the planned check for the first; it already separates topic-only quotes from claims about this comparison.
- **Variance:** temperature 1.0 changes some answers between runs (oddball: selective attention, attentional capture, attentional control). Most are near-synonyms, but none-or-link flips also occur (congruent > baseline).
- **Cost of the full run:** 15,216 papers and 52,719 analyses, 15,789 calls. At the pilots' rate (8 to 11 calls in 4 to 7.5 min, 4 workers), that is 4 to 8 days on beast.

Next: a quote-judge pass over the v3 links. Then measure throughput at 8 workers once the GPUs are free; the modular-audit pilot holds them after this queue.
## 2026-12-07 — Quote judge on the S8a v3 links

judge_quotes.py over the 104 links that Qwen itself gave (not the mirrored ones) in the two v3 pilots. The input
is `scratch/own_to_judge.py`: the contrast as written in the analysis's own cells, plus its name. 54 are
supported (a cited sentence claims this comparison in this direction) and 50 unsupported. For the unsupported,
the best sentence is topic-only in 19, about another comparison in 13, and about this comparison but not its
direction in 11.

Against my grades of pilot 2:

| My grade | Judge: supported | Judge: unsupported |
|---|---|---|
| wrong (4) | 0 | 4 |
| right or defensible (33) | 21 | 12 |

- **It catches every bad link:** both task-framing citations (incongruent > baseline and congruent > baseline citing s3) and the shared "social power" facet.
- **Of the 12 I accepted and it rejected, about half it is right to be strict on.** Deactivations cite a literature sentence about the default mode network failing to deactivate; incongruent > congruent cites the abstract's framing of the task. I had accepted those as defensible.
- **The other half fail for lack of context.** The judge sees the paper's condition codes (TY > TN, pre-C > pre-IC) without their meaning, and one analysis has an empty positive side in its record.
- **How to use it:** store the verdict as a tier on each link (`claims_this_direction` versus topic or other) rather than dropping unsupported links. Then give the judge each analysis's definition and the paper's expansion of its codes, and measure again.
## 2026-12-07: Structure every analysis; sameness by definition; three facet vocabularies

James: every analysis should be expressible in a structured form, whether or not another analysis shares its
bucket, so that different grouping strategies can be tried (response limb may matter for one task and not
another). The hard part is deciding that INC>CON in one paper is, or is not, I>C in another. He chose all three
facet vocabularies (BrainMap/CogPO, HED, our own). PRD: D11–D13, S5b, S7 reworded.

- **Structure exists for most analyses.** 44,144 of 52,719 atlas analyses (84%) have positive atoms in the atlas identity; 3,023 (6%) are typed. Coverage should be counted as verified structure, not typed share.
- **Resolution quality: 26 random condition codes across the atlas** (`scratch/code_sample.py`, seeds 7 and 8)
  - 16 resolved right.
  - 5 partly: a compound level (`content:negative_past_counterfactual`), a dropped silence baseline, a genotype group inside a `level:` catch-all, `hits` given both `accuracy:correct` and `accuracy:error`, `how > why` as `inference_level:low > high`.
  - 5 unresolved or wrong: `DPM`/`DPNM` and `A`–`D` left empty; `PVSAT` empty; `VS > VC + AS + AC` with an empty positive side; `critical` read as a catch trial.
  - In all 5 the paper defines the code, often in one sentence (s36 DPM; s244–253 A–D; s39–41 VS/AS/VC/AC). The definition is what decides sameness, so each resolution should cite it (D12).
- **Factor census** (`scratch/factor_census.py` writes `runs/factor-census.json`)
  - 1,842 factor names. The top 10 hold 58% of atoms, the top 100 hold 90.5%, the top 400 hold 96.3%. 51 are used once.
  - Overlapping names in the top 70: `emotion`/`valence`/`content`; `novelty`/`familiarity`/`memory_outcome`; `incentive`/`outcome`; `attention`/`engagement`.
  - `level` (4,261 atoms) is a catch-all of `name=value` pairs, e.g. `level:hemisphere=left` or `level:rs1538979_genotype=…`.
  - Shared levels do not find merges: high/low/medium pairs `arousal` with `word_frequency` (Jaccard 0.6). Merges have to be judged from definitions.
  - A factor's role is per task: `valence` is a comparison in the emotional Stroop and an implementation facet elsewhere.
- **Facet vocabularies** (`vocab-src/`, outside the repo)
  - Downloaded:
    - HED 8.4.0 XML, 1,233 tags.
    - CogPO v1 OWL from cogpo.org (190 classes; the 2010 file is gone).
    - The BrainMap taxonomy page: 68 stimulus types, 17 stimulus contents, 10 response modalities, 22 response types, 46 instructions, 115 paradigm classes, behavioural domains and laterality.
    - BrainMapLex.xls (paradigm class and domain definitions).
  - `scratch/parse_vocabs.py` and `scratch/facet_map.py` flatten them to `vocab-src/terms.jsonl`.
  - **Lexical matching, restricted to the branch of the same kind** (stimulus → BrainMap Stimulus Type, CogPO Explicit Stimulus, HED Item; effector → Response Modality, HED Body-part; modality → Stimulus Modality, HED Sensory-presentation)
    - Over the 11 facet factors: an exact term for 72% of atom uses in BrainMap, 66% in CogPO, 66% in HED.
    - The misses need judgment (`modality:audiovisual`, `stimulus:speech`, `stimulus:money`, `articulation:covert`, `judgment:semantic`).
    - Some exact hits are wrong (`stimulus:letters` → HED `Document/Letter`; `side:right` is response or stimulus laterality depending on the analysis).

Next:
1. A Qwen pass that confirms or replaces each facet candidate from the term's definition. This waits until the GPUs are free after the modular-audit pilot.
2. A Qwen pass that resolves each paper label to an atom, citing the paper's defining sentence (D12), piloted on the 26 sampled codes.
3. Merge proposals for the top 100 factors (S5b).
## 2026-12-07: Label resolution with the defining sentence, pilot on the 26 sampled codes

`resolve_labels.py` makes one Qwen pass per paper. Its input is each label of the analysis's cells, with candidate
sentences containing that label; the record's conditions with their current atoms; and the top 149 factor names
from the census with example levels. For each label it returns atoms and the sentence ids defining it. A check
requires a cited sentence to contain the label.

All 26 papers submitted. The paper's definition was cited for every label resolved.

| | Existing atoms | resolve_labels |
|---|---|---|
| right | 16 | 22 |
| partly right | 5 | 2 (compound `content:negative_past_counterfactual` copied from the record; `how > why` as `inference_level`) |
| wrong or unresolved | 5 | 2 |

- **Fixed:**
  - `A`–`D` became operator movement × target domain, from s244–259.
  - `VS`/`VC`/`AS`/`AC` became modality × pacing.
  - `PVSAT` became numbers + arithmetic against fixation (s85: "the baseline visual task consisted of the presentation of a fixation cross").
  - `hits` became correct trials only.
  - The genotype groups moved out of the `level:` catch-all.
  - `HD`/`HS` became human × moving/static.
- **Still wrong, and both are the sameness problem:**
  - `DPM`/`DPNM` became `match:match`/`match:mismatch`. In this paper they sort trials by whether the eyes lingered on the matching face (s36), so they are memory expression in eye movements, not stimulus match. Sharing the atom would make this analysis "the same" as match > mismatch in other papers.
  - `critical` became `trial_type:catch`. In this paper the critical sounds are task-irrelevant speech presented in noise (s33), not catch trials.
  - In both cases Qwen picked a listed factor whose name fits and whose meaning doesn't, because the factor list has names and example levels but no definitions.
- **What follows:** sameness needs definitions on both sides, the paper's for its label and the vocabulary's for the atom. S5b (definitions for the top factors) comes before resolution at scale. Then a judge compares the two definitions and passes only labels whose definitions agree; a disagreement creates a new level.
## 2026-12-07: Quote judge with the contrast frame and joint evidence (D8 tiers)

Rerun of judge_quotes.py on the same 104 S8a v3 links, with two changes:
- **The frame:** the judge is told each contrast's frame. For `condition_vs_baseline`, a sentence saying what the task measures counts as a claim about the comparison.
- **Joint reading:** it reads the cited sentences together. A link is supported when one sentence or several together make the claim.

| | Earlier run | With frame and joint reading |
|---|---|---|
| supported | 54 | 62 |
| unsupported | 50 | 42 |

- **Frame (9 task-vs-baseline links):**
  - **Now supported:** incongruent > baseline → response inhibition (citing the paper's s3, "The Stroop task ... examines ... the ability to inhibit prepotent responses"); congruent > baseline → cognitive control (also s3); two deactivation links → attentional engagement; one Stroop link → interference control.
  - Under D8 tier 4 these are right, so I regraded them: the two s3 links I had marked wrong are now right.
  - **Still unsupported:** incongruent > baseline → cognitive control (topic-only); one deactivation link; one conflict-monitoring link.
- **Joint reading:** only 1 link was supported by sentences that each fall short alone (sChI > sEnI → interference resolution, s193 + s196). In most supported links the judge names a pair of sentences, but one of the pair already claims it.
- **Judge variance:** outside the task-vs-baseline links, 6 of the 35 pilot 2 links changed verdict between the two runs with nothing else changed, 3 each way. Examples:
  - `error detection` became unsupported while `performance monitoring` became supported on the same error > correct No-go analysis.
  - The shared-facet link "social power", which I graded wrong, became supported.
  A one-run verdict is noisy: about 1 in 6 flips between runs. Either judge at temperature 0 or take the majority of 3 runs before using verdicts as a filter.
- **Against my grades of pilot 2 (44 links; two links regraded under tier 4):** the judge passed 26 of the 42 links I graded right, and 1 of the 2 I graded wrong (the "social power" facet).
## 2026-12-07: S5b status, and one option held back

- **Running overnight:**
  - `factor_defs.py --top 400` (195 of 400 done at 19:00), then `scratch/s5b_chain.sh`: re-embed with Qwen3-Embedding-0.6B on CPU, centred; split-off factors mapped or kept; merge pairs checked; 1,430 tail factors mapped or kept.
  - The queue job `s5b-hold` keeps the runner and the server up until the chain ends. `verify-types-nback` timed out at 240 min with most types done and is requeued as `verify-types-nback-2` (it resumes).
- **Where the factors come from:** the inventory is corpus-wide (1,842 factors, 255,955 atom uses, all 15,216 papers). Each definition is written from a random sample of the record's generated condition descriptions: up to 6 per level for the defined factors, 4 per level for the tail. A meaning used in a small share of a factor's conditions can be missed; `switch` was not split into task and response switching.
- **Option, not run (James, 2026-12-07: keep it in case normalization goes poorly):** redefine the top 100 factors from examples spread across tasks. The full index (`runs/atom-conditions.jsonl`) allows one example per distinct task up to the same count. About 100 calls. Trigger: the combined pass's definition judge rejects many label-to-atom matches for a factor, or hand checks find senses merged under one name.
- **Combined pass prerequisite:** build the frozen vocabulary file (`factor-vocab-v1`: defined and split-off factors, aliases from merges and the tail, independent tail factors, the qualifier list) and point the pass at it. Each resolution records the vocabulary version. New factors proposed during the run go through map-or-keep afterwards.
## 2026-12-07: Facets per task instance from the methods (`facet_read.py`), pilot on the 12 pilot 2 papers

One Qwen call per paper. For each task instance it returns stimulus modality, stimulus type, response type,
effector, response laterality, stimulus laterality and instruction, each citing the sentences that state it, or
`not_reported`. The values can also be given per condition. Code supplies the methods sentences that mention
responses, effectors, stimulus delivery or laterality.

- **All 12 papers done.** 7 were clean on the first run. 5 answered in another shape the check rejected, and all 5 passed once the check accepted that shape.
- **Effector:** stated for 10 of 13 task instances, against 8% of analyses with an effector atom today and a record response field that says only `button_press`.
  - Quotes checked: "right index finger button press" (6hhfouvdot3j s55); "button box in the participant's right hand" (jxwlylapqre3 s98); "ring (key 1), middle (key 2), or index (key 3) finger of their left hand" (6ksflxwcdjt5 s50); "the corresponding button ... with the left and right index finger, respectively" (kkay5a4jjrfe s63).
  - Laterality by condition is recorded: left middle and index fingers for left and centre stimuli, right index finger for right stimuli (3hg5p4opscew s150–151).
- **`not_reported` used correctly:** the MSIT paper names the three fingers but not the hand, and the social decision task gives only "button press".
- **The passive localizer** is `response_type: none` with `effector: not_applicable`, not left blank.
- **Miss, 2 papers:** stimulus laterality was `not_applicable` where stimuli appear left or right of fixation. That is the Simon task (kkay5a4jjrfe s62), where stimulus side drives the effect, and the temporal-order task, where response hand follows stimulus side. The prompt said "only when stimulus side is part of the design". Now it asks for the stimulus position whenever the paper gives one, by condition when trials differ.
## 2026-12-07: LS6 throughput pilot (gpu-a100-dev, James approved)

The setup was a vLLM server on an LS6 A100 node, reached from beast's agent scripts through an SSH tunnel with an
API key. All data stayed on beast; only the weights (19 GB, to `$SCRATCH`) moved. It reused the
`$WORK/astra-distill/envs/serve` venv, which has beast's versions (vLLM 0.28.0+cu129, torch 2.13.0+cu129,
transformers 5.16.1). The job script is `$WORK/contrast-agent/serve3.sbatch`, and `agent.chat` sends the key from
`QWEN_API_KEY_FILE`.

- **Startup failures:**
  1. FlashInfer attention JIT-compiles with nvcc, which compute nodes don't have. Job 3652847, 11 min.
  2. Triton attention can't use the FP8 KV cache the model's recipe sets on an A100 (SM80). Job 3652904, 3 min.
  3. With `module load cuda/12.8`, FlashInfer + FP8 servers stayed at "Profiling CUDA graph memory" for 35 min and never started.

  **What works on LS6 A100: `--attention-backend TRITON_ATTN --kv-cache-dtype bfloat16`.** KV cache is 243,677 tokens per A100 (beast: 165,081 across four 3070s).
- **Result (job 3652924):** 150 random atlas papers, 508 analyses, 153 own_constructs calls on one A100, 15 concurrent requests.
  - Finished in 1,481 s (24.7 min). All 153 submitted, and 483 of 508 analyses got constructs.
  - That is about **372 calls per hour per A100**, including the drain at the end.
  - Generation ran 250–480 tokens/s while all 15 slots were busy. KV use peaked at 68%, so about 20 concurrent requests would fit.
  - Beast at the same time: 4 running (the `--max-num-seqs 4` cap), 7–8 waiting, KV 15–20% used, 75–180 tokens/s.
- **Estimate for the full run (15,789 calls of this size):** about 42 A100-hours, or about 14 hours on one 3-GPU `gpu-a100` node with Triton on all three. The combined pass makes bigger calls (labels, facets, constructs); at 1.5–2× that is about 21–28 node-hours, under a day when split over 2–4 nodes.
  - Dev time used: 55.6 node-minutes over three jobs. The balance read 1,207 SUs afterwards (1,209 before; it may lag).
- **On beast:** the 4-request cap, not memory, limits throughput. Raising `--max-num-seqs` to 8–12 should help without new hardware.
## Queue (Qwen does the bulk)

Running: dossier pilot (8 tasks). Then runner: pool constructs (resume), inverse scrutiny, verifier calibration,
quote judging, gate rerun (H2). Next to build:
- H12: Qwen verifier agrees with the hand verdicts well enough (>= 80% on verdict) to audit whole pools.
- H13: a Stroop-variant task re-label (colour-word vs counting/numerical/spatial/face-word/emotional/auditory/
  crossmodal) by Qwen reading the paper removes most of H11's task errors.
- H14: re-recording papers whose parse changed (stale links) recovers the 7/30 without coordinates.
- H15: record/parse alignment adjudicator on the PR #286 judged regrouping cases.
