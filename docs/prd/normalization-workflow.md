# PRD: the normalization workflow behind the Cognitive Construct Atlas

Status: draft, 2026-12-06. Owner: James Kent. Branch `qwen-contrast-normalization` (ns-pond PR #290).
Design notes: `docs/design/contrast-normalization-agent.md`. Evidence for every decision is in `experiments/contrast_agent/NOTEBOOK.md` (H1–H27) and
`docs/design/contrast-normalization-agent.md`.

## 1. Goal

Publish the Cognitive Construct Atlas as a replacement for the Cognitive Atlas: tasks, the contrasts papers run
in them, and the cognitive constructs those contrasts measure, each backed by coordinates from Neurostore and by
quotes from the primary literature. The current release is Neurostore studyset `SEQAMjFz8pit` (15,216 studies;
52,719 analyses carry constructs in annotation `T6Do8zg9kV2L`), built on beast in
`/data2/james/atlas-catalog-20261128/build-v4j` and published at
`neurostuff.github.io/cognitive-construct-atlas/reloaded/`.

What has to be true of the release:
1. Every analysis's task is right at the level the atlas groups by (section 3, decision D2).
2. Every task has a small vocabulary of simple contrasts, shared across papers, and each analysis maps to one of
   them while keeping what its paper actually did as facets.
3. Every contrast-to-construct link is supported by what papers say about that contrast, with polarity.
4. Every step's error rate is measured against gold and published with the release.

Non-goals for this release: complex designs (interactions, parametric, conjunction) as atlas units; group
comparisons as construct carriers; changing how ns-pond extracts records or parses tables (other sessions own the
table model and record regrouping).

## 2. Objects

Every stage reads and writes these, and nothing else. Field names are those in the files today.

| Object | What it is | Where it lives | Key fields |
|---|---|---|---|
| Paper | one article | ns-pond catalog (`catalog.sqlite`, `data/<base_study_id>/`) | article id, Neurostore base study id, text (`parsed_paper.json`), sentence index |
| Record | the LLM extraction of a paper | catalog blob, stage `normalize` | `tasks[]` (with `conditions[]`), `groups[]`, `analyses[]` (name, definition, `effect.cells` = condition levels with signs, `groups`, `spatial_scope`), `coordinate_sets[]`, evidence spans with character offsets |
| Coordinate parse | the table model's reading of the paper's coordinates | `data/<base>/parse/coordinate_parse.json` | `tables[]` with numbered rows, sets (`analyses[]`: key, name, table id, rows, points) |
| Task | an entry of the task inventory: a paradigm, defined by what its analyses compare | `data/task_inventory_v3.json` (237 tasks, v3.2) | id, name, family, definition, Cognitive Atlas crosswalk (81 tasks, unused) |
| Task instance | one paper's run of a task, as the record lists it | record `tasks[]` | inventory task id, conditions, implementation facets (stimuli, what conflicts, response, modality) |
| Condition | one condition of a task instance, as the paper defines it | record `tasks[].conditions[]` | name, description, kind (task_state / rest / fixation / control_state / implicit_baseline), atoms (`axis:value`) |
| Condition vocabulary | per task: the axes and values its conditions use | to be released per task | axes with a role (comparison, context, implementation, baseline), values, aliases |
| Analysis | one statistical result the authors computed and report, reconciled from record and parse | atlas identity today; reconciled analysis (stage S3) target | positive and negative condition atom sets, held atoms, implementation atoms, design, spatial scope, coordinate rows, quotes |
| Atom | one factor level, `factor:level`, with a definition | factor vocabulary (shared across tasks; per-task vocabularies select from it) | factor, level, definition, role (comparison, context, implementation, baseline), CogPO and HED terms for implementation facets |
| Atom resolution | one paper label read as an atom | reconciled analysis (S3) | paper label (e.g. `I`, `INC`), atom, the paper's sentence defining the label, verdict |
| Grouping strategy | a rule for when two analyses count as the same contrast | code, named and versioned | which slots and factors are compared (e.g. paradigm + positive and negative comparison atoms) and which are ignored (held factors, effector, stimulus) |
| Contrast type | one simple contrast of a task: a saved grouping under the default strategy | per-task vocabulary | positive and negative comparison atoms, inverse, baseline flag |
| Construct | a cognitive construct | Cognitive Atlas concept, or a proposed new one | id, Cognitive Atlas id or "new", definition |
| Construct link | an analysis (or a group of analyses) measures a construct | per-analysis link table; group aggregates | analysis or group, construct, polarity (`engages` / `decreases_with`), quotes, evidence kind, `tier` (own, mirrored, same_contrast, task_for_baseline, related), the grouping strategy for `same_contrast`, the source analysis or link for every tier but `own`, the quote judge verdict |
| Atlas entry | one Neurostore analysis in the release | studyset + annotation | type, constructs, facets, provenance |
| Release | what is published | Neurostore, GitHub Pages, data files | studyset, annotation, maps, vocabularies, evidence, error rates |

Rules that bind the objects (decisions in section 3):
- The analysis is first-class. A task is assigned from text first and then audited by what its analyses compare.
- An analysis is one statistical result: one contrast, group comparison, seed map, test or direction. Cluster
  numbers, regions, hemispheres, subpeaks and threshold tiers only sort its peaks.
- Implementation never changes a task or a contrast; it is a facet.
- A contrast and its inverse are different types; they may share a construct only with opposite polarity (or the
  same polarity for a symmetric comparison such as left > right).

## 3. Decisions

| # | Decision | Why (evidence) |
|---|---|---|
| D1 | The paper is the authority; record and parse are evidence. Every judge starts at the record's evidence located in the main text and must quote the paper verbatim; quotes are checked mechanically. | Judges were reliable only so: re-link judge 18/18 verdicts right by hand check (H20); verifier 28/30 usable-for-pool (H12); group judge quotes settle the design (H24). |
| D2 | Task = paradigm. Stimuli, response and modality are implementation facets. Contrasts can make another task (valence comparisons in a Stroop paper → emotional Stroop, its own task). Order: text-based task matching, then contrasts within each task, then an audit that moves task instances or splits them off when 3+ papers report a contrast foreign to their task. | James, 2026-12-06. Under the rule, 27 of the 30 hand-checked Stroop analyses are the Stroop paradigm (face-word, counting, auditory... included); 3 are other paradigms. |
| D3 | One contrast identity: the atlas's atom sets (positive, negative, held, material) over a per-task condition vocabulary. ns-pond's canonical text becomes display only. | Two identities exist today (ns-pond key v2 + canonical; atlas identity). The canonical text is exact only 50% vs Claude and fragments labels (n-back: 7,987 analyses over 2,265 signatures, H6). Free-text sides cannot be scored or pooled (H25: a string scorer read 20/30 where the reading is 28/30). |
| D4 | Per-task vocabularies are written by Qwen from the task's own analyses (condition atoms with the paper phrases behind them) and gated by mechanical checks; failures are fixed by targeted repair, not rewrites. | H18, H22, H23: checks at member level catch the merges canonical checks miss; repair cleared 18 problems in 4.5 min where rewrites took 40+ min and broke JSON; Qwen satisfies a check the cheapest way (empty types), so checks must exclude cheap fixes. |
| D5 | The group design is decided once, from the record's cells and groups: interaction, group at one condition, group main effect, within-subject (held at one group or pooled over groups), with a Qwen judgment when the record cannot tell (one recorded group). Group-difference types get no constructs; within-group contrasts do. | H24: about 30% of `group_by_condition` analyses are something else or lost their condition; `A > A` canonicals are real subgroups mapped to one condition term; the rule's undecided cases split 24 within / 10 between when read (H24c). |
| D6 | Spatial scope comes from the record field, the analysis's own wording, and a quoted reading of the methods. ROI and small-volume analyses stay out of atlas maps; they may still be evidence for construct links. | 1,181 atlas analyses recorded whole-brain say ROI / small volume in their own text (9 of 10 sampled are restricted); 3 of 30 hand-checked Stroop analyses are restricted only per the methods or a footer. |
| D7 | Record and parse are reconciled per paper by one Qwen pass (rows, sets, record analyses, sides, design, scope, overrides, quotes), replacing four separate judges; quoted-point matching only proposes candidates. | H25: 118 papers, all pass checks; tables 36/59 vs 33/60 for the separate adjudicator and 19 for the trust rules; it split a parse set that mixed a contrast with its reverse. H20: matching re-links the wrong analysis about 4 in 14 even in its safest tier. |
| D8 | Every analysis gets construct links in tiers, each link marked with its tier so a grouping strategy can include or exclude them: (1) `own`: a design or result sentence of its own paper about this comparison, with polarity; (2) `mirrored`: the same paper's reverse comparison (sides swapped, same held atoms), polarity flipped; (3) `same_contrast`: own-paper links of the analyses grouped with it under a named grouping strategy, from any paper that ran the contrast (ROI, any population), recording the strategy; (4) `task_for_baseline`: what the paper, or other papers, say the task measures, only when the contrast is the task against rest, fixation or a low-level baseline (frame `condition_vs_baseline`); never for condition-vs-condition contrasts, where task-level claims say nothing about the comparison; (5) `related`: analogous contrasts of other tasks with a direct quote (D9). Group-difference types get no links. A contrast and its inverse sharing a construct have opposite polarity. Evidence may be several sentences read together (one defines the paper's condition codes, another says the coded comparison reflects the construct); a link is supported when one sentence or the cited sentences together make the claim. Every link is judged against its quotes, and the judge is told the contrast's frame (a task-level sentence supports a task-vs-baseline contrast). | James, 2026-12-07 (single-paper linking for every analysis; the tiers). Long-tail check: in 7 of 7 untyped Stroop analyses the paper itself names the construct, and the atlas had it wrong or missing in 3. Task-inherited links were 19% supported (H26), but that mixed all frames; for task-vs-baseline contrasts a sentence about the task is about the comparison (S8a pilot: "incongruent > baseline" citing "The Stroop task ... examines ... the ability to inhibit prepotent responses", judged topic-only without the frame). Mirroring linked 4 of 4 reverse comparisons left without a link in the pilot. |
| D9 | Cross-task links (same / analogous / baseline-only) need a verbatim quote relating the two contrasts to count as direct; papers that separate the tasks are recorded as evidence against. | H19: 1 of 5 "direct" links held before the rule, about 9 of 11 after. |
| D11 | Every analysis is structured, not bucketed: paradigm, and each side (positive, negative) as a list of conditions, each condition a set of flat atoms (`factor:level`): atoms within a condition hold together, conditions on a side are pooled. Held atoms and implementation facets are recorded per condition the same way. Factors are made specific where two events of one condition systematically differ on a factor (stimulus vs response laterality, sample vs target modality, prime vs target); an event qualifier (`emotion[target]:fear`) is used for the remaining conditions with two events or channels that differ on one factor, e.g. a movie whose spoken word and whose face and voice carry opposite valence: `valence[verbal]:positive`, `valence[nonverbal]:negative` (James, 2026-12-07; friend-or-foe study nhfdlnddpsmk, s19). Qualifiers come from a controlled list (`experiments/contrast_agent/qualifiers.json`, 24 terms, each with a definition): event roles and stimulus roles from HED 8.4.0 (`Task-event-role`: cue, stimulus, feedback, outcome, response, instruction, warning; `Task-stimulus-role`: target, distractor, nontarget, prime, probe, go_signal, stop_signal) plus sample and context, and stimulus channels (verbal, nonverbal, face, voice, body, visual, auditory, tactile), with HED terms where they exist. A qualifier not on the list is allowed as free text with its definition, recorded as a proposal for the list. A factor applied to one event (`cue_valence`) is the plain factor inside a condition with that phase (`valence:negative` with `phase:cue`), kept as an alias. A contrast type is one grouping of these structures; grouping strategies are set queries over them (every positive condition has the query's positive atoms, every negative condition its negative atoms, the strategy's held factors agree), so strict and loose strategies (ignore effector for one task, keep it for another; pool levels through factor definitions) run on the same records. Coverage is the share of analyses with verified structure, not the share typed. | James, 2026-12-07. 44,144 of 52,719 atlas analyses (84%) have positive atoms; 3,023 (6%) are typed. Flat per-side sets cannot tell pooled conditions from one condition: 5,732 of 84,548 sides (6.8%) have a factor at two or more levels (`load:3,5`, `emotion:anger,fear`), mostly pooled. Within one record condition, 1,051 of 167,101 (0.6%) have a factor at two levels, about half real binding (Poffenberger RVF/LH, cross-modal sample and target, verbal vs non-verbal cue valence), most of it removed by specific factors. |
| D12 | Sameness is decided by definitions, not labels. Each paper label resolves to an atom citing the sentence where the paper defines it; two papers' labels share an atom only when their definitions agree (`I > C` is `incongruent > congruent` only if C is the congruent condition, not a neutral or control one). Unresolved labels stay as paper labels, never guessed. | 26 randomly sampled code labels across the atlas (2026-12-07): 16 resolved right, 5 partly (a compound level such as `content:negative_past_counterfactual`, a dropped baseline, a group in a `level:` catch-all, both outcomes on one side), 5 unresolved or wrong (`DPM`/`DPNM`, `A`–`D`, `PVSAT`, `VS`, `hits` given both correct and error). The paper defines the label in all 5 (e.g. s36 "disproportionate ... viewing the matching face (DPM trials)"). |
| D13 | Factors form one vocabulary across tasks, merged by definition: factor names that mean the same (`emotion`/`valence`/`content` for one condition, `novelty`/`familiarity`) become one factor or are kept apart with a definition saying why. A merged or mapped factor keeps its original name as an alias (`old:level` -> `kept:level`, the vocabularies' alias form), so proposals stay recoverable and a grouping strategy can still separate them. Implementation facets carry three names: ours, CogPO/BrainMap (stimulus modality and type, response modality and type, instructions, paradigm class) and HED. | 1,842 factor names in atlas identities; the top 100 hold 90.5% of atoms, so merging is bounded. Shared levels do not identify merges (high/low pairs `arousal` with `word_frequency`). James, 2026-12-07: use all three facet vocabularies. Sources in `vocab-src/` (CogPO v1 OWL, 190 classes; HED 8.4.0, 1,233 tags; BrainMap lexicon and taxonomy page). |
| D10 | Qwen3.8-27B (INT4, vLLM, 4x RTX 3070 on beast) does the bulk of the reading; Claude produces gold and spot checks; the small fine-tuned models stay as first passes where they are measured and cheap. | Bake-off 2026-12-05; H1 (task 87% vs 71% for task-design-v4). |

## 4. Stages

Status: **run** (in production), **pilot** (built, measured on samples), **planned**.

### Current pipeline (what runs today)

| Stage | Code | Method | Output | Measured |
|---|---|---|---|---|
| A0–A2 renormalize, medical/modality linking | ns-pond `pipeline/stages/offloaded.py:360`, `services/normalize_assign.py`, `normalization/api.py`, `medical.py` | pondie repairs; MONDO/ONVOC by lookup then SapBERT (accept ≥0.95) | repaired record, group conditions | MONDO 90%, ONVOC 96% precision (PR #259) |
| A3 task design | `normalization/design.py` | `task-design-v4`: NuExtract3-4B LoRA, greedy, ~1.8k-character excerpt, 237-task inventory and vocabulary 3.1 in the prompt | task id, family, conditions' kinds and atoms | task 71/100, manipulated axes 33.6%, condition kind 95.7% (PR #258 gate) |
| A4 atom normalization | `normalization/vocabulary.py:43` | deterministic aliases (vocabulary v3.1, 97 axes) | normalized atoms | — |
| A5 structure | `normalization/structure.py:205` | deterministic from the record's cells | contrast kind, baseline type, sides, groups | direction 99.3%, kind 87.2%, baseline 76% (PR #234) |
| A6 identity, key | `normalization/identity.py` | deterministic | key v2, canonical text | key v2 77.1%, canonical exact 50.0% |
| B1 export identities | atlas `application/export_contrasts.py`, `domain/contrast_identity.py` | deterministic from Neurostore record features | atom identity, poolable flag | merges right 0.85 (182 blind pairs) |
| B2 coarsen | atlas `domain/label_rules.py` | frequency rules (remap to axes used by ≥50 papers, drop atoms in <3 papers) | coarse identities | coherent labels 153 → 194 |
| B3 carry-over | atlas `application/carry_over.py` | trace previous release by id, key, revision, peaks | carried constructs | 79% traced |
| B4 claims | atlas `domain/claims.py`, DeBERTa-v3-large stance | regex + stance model | construct claims per contrast | claims source 0.325 (B5 bench) |
| B7 Cognitive Atlas mapping | atlas `legacy/contrast_hub/cogat_normalize.py` | Claude judges each node vs the CogAt list, hand overrides | CogAt mapping | 170 nodes hand-judged |
| B8 pool constructs | atlas `application/pool_constructs.py` | rule ladder: table, carried, pool, coarse, claims; task; deactivation | analysis constructs | pool 0.653, coarse 0.615, task baseline 0.278 |
| B9 reader fill | atlas `domain/reader_fill.py` | NuExtract3 LoRA `cr-v1` | constructs for the rest | high confidence 73% right; never answers "none" |

### Target workflow

Each stage names its inputs, outputs, code or model, and the gate that must pass before the next stage relies on
it. Gold sets: G1 the 30 hand-checked Stroop analyses (`verdicts-stroop-inc-con-paradigm.json`); G2 PR #286's 88
judged tables; G3 the normalize-v2 gate (100 tasks, Claude labels); G4 the 18 re-links checked by hand; G5 the
atlas audit sample (130 analyses, H26), checked by hand.

| # | Stage | In | Out | Code / model | Gate | Status |
|---|---|---|---|---|---|---|
| S0 | Extract | paper | record, coordinate parse | ns-pond extraction and table model (other sessions) | owned upstream | run |
| S1 | Repair and link | record | repaired record, MONDO/ONVOC groups | A0–A2, kept as is | PR #259 precision | run |
| S2 | First-pass task and condition atoms | record | task id per task instance, condition kinds and atoms | A3 `task-design-v4` kept as the cheap first pass; A4 kept | G3 task ≥ 85% (v4: 71%, so S2b is needed) | run |
| S2b | Task and atom read-through | record, paper | corrected task, implementation facets, atoms | Qwen agent reading the paper (PR #290 `agent.py`; `relabel_task.py` for the paradigm and implementation); where S2 confidence is low and for every atlas paper | G3 task ≥ 85% (Qwen: 87%), axes ≥ 80% (Qwen: 54.8%, not met) | pilot |
| S3 | Reconcile record and parse | record, parse, paper | analyses: rows, sets, record analyses, sides **in condition atoms, each label's resolution with the paper's defining sentence (D12)**, design, scope, quotes | `reconcile.py` (Qwen), replacing the adjudicator, re-link judge, verifier and group judge as separate stages; quoted-point re-link (`relink.py`) as candidate input | G1 label agreement ≥ 90% (reading: about 28/30), G2 grouping ≥ the separate adjudicator (36/59 vs 33/60), G4 | pilot; sides in atoms with label quotes: `resolve_labels.py` piloted (22/26), merged with S8a into the combined per-paper pass |
| S4 | Structure | reconciled analyses | kind, baseline type, group design | A5 kept for kind and baseline; group design from cells (`pool_agent.between_group`) with S3's reading when undecided | H24 sample agreement; kind decided once (drop B1's frame override and #279's retyping as separate deciders) | run + pilot |
| S5 | Per-task condition vocabulary and contrast types | each task's analyses (atoms, phrases, identities) | axes with roles, aliases, simple contrast types, rejections naming another task | `atlas_vocab.py` (Qwen) with `problems` checks; repair on failure; replaces B2's frequency rules as the source of aliases and roles | every identity reported by 3+ papers typed or rejected; hand review of each task's vocabulary | pilot (13 tasks queued) |
| S5b | Factor vocabulary across tasks | factor census (`runs/factor-census.json`), per-task axes, definitions | one factor set with definitions; merges and kept-apart pairs with reasons; facet values mapped to CogPO and HED | census by code; Qwen proposes merges per family of factor names from their definitions and levels in context; mapping to CogPO/HED terms by lexical candidates then Qwen | hand review of merges for the top 100 factors | planned |
| S6 | Task audit: move and split | task instances, vocabularies | moves and new tasks, each with 3+ papers and the contrasts behind them | `atlas_vocab.py split`, then a Qwen read of each proposal's papers | proposals checked against papers before applying | planned (built, not run) |
| S7 | Group analyses | structured analyses, a grouping strategy | groups per strategy; the default strategy's groups are the contrast types | `atlas_vocab.py apply` (exact match on the whole analysis today); to become a query per atom under a named strategy | verified structure per task (D11); groups reviewed for each strategy used in a release | pilot |
| S8a | Constructs per analysis: tiers 1–2 | structured analyses, the paper | `own` and `mirrored` links: construct, polarity, quote, evidence kind | `own_constructs.py`: candidate sentences by code (label words, the paper's abbreviations, claim verbs, abstract and discussion openings); Qwen names constructs with the side that has more of each, or "none"; `links` mode mirrors; `judge_quotes.py` with the frame | agreement with hand reading (pilot v3: 7/7 hand cases, 28/31 random); quote support rate | pilot |
| S8b | Constructs per group: tiers 3–5 | S8a links, grouping strategies, task claims, S9 links | `same_contrast` links per analysis and group aggregates (papers per construct and polarity); `task_for_baseline` links from claims about the task, for task-vs-baseline analyses; `related` links | aggregate by code per strategy; task claims from S8a's reading of each paper's aims plus `pool_agent.py constructs`; candidates from B3, B4, B8, B9 | G5 link support rate per tier; inverse pairs opposite polarity | pilot (type-level run: 175 links, 66% quote-supported) |
| S9 | Cross-task links | types of all tasks | same / analogous / baseline-only links with direct quotes or evidence against | `dossier.py connect` / `recheck` (Qwen) | direct quotes hold on hand check (about 9/11) | pilot |
| S10 | Cognitive Atlas mapping | constructs | CogAt ids or new concepts | B7 kept (Claude judge + hand overrides) | 170 hand-judged nodes | run |
| S11 | Filter for maps | analyses | atlas map inputs | within-subject (S4), whole-brain (D6), task and type assigned (S7) | G5 scope rate | run (scope from wording: planned) |
| S12 | Audit the release | sample of atlas entries | error rates per stage | `atlas_audit.py` (Qwen), hand check | rates published with the release | pilot (running) |
| S13 | Publish | everything above | Neurostore studyset + annotation, maps, vocabularies, evidence, error rates | atlas `scripts/rebuild_atlas.sh`, Compose pages | — | run (vocabularies and evidence not yet published) |

How the stages connect: S2–S3 make each analysis trustworthy as a comparison of conditions; S4 and S11 decide
which analyses the atlas may pool; S5–S7 give each task one vocabulary and each analysis one type with its
facets; S8a links each analysis to constructs from its own paper, S8b aggregates them onto types, S9–S10 relate
types across tasks and to the Cognitive Atlas; S12 measures the whole and S13 publishes it.
A stage's output is used downstream only when its gate passes on the gold sets; until then it is a proposal file.

### Combined per-paper pass: sides in atoms and own-paper constructs (planned)

S3's label resolution (D12) and S8a's construct links (D8 tiers 1–2) read the same paper for the same analyses,
so they run as one Qwen call per paper, 10 analyses per call. Code: `resolve_labels.py` and `own_constructs.py`
merged into one pass.

- **Input per paper:**
  - its atlas analyses: record cells (paper labels with direction), name, definition;
  - the record's conditions with their current atoms;
  - the factor vocabulary: every factor name, definitions for the factors the record already uses, and `factor_lookup` for the rest;
  - code-found candidate sentences per label (the label as a token, `(LABEL)`, `LABEL =`, the paper's abbreviation expansions) and per analysis (label words, claim verbs);
  - the opening sentences of the abstract and the discussion.
  Tools: `grep_paper`, `read_paper`, `factor_lookup`, `construct_lookup`.
- **Output per paper:**
  - `labels`: for each paper label, its atoms (`factor:level`, or `new:factor:level` with a definition), the sentence ids defining it, the record condition it is, or `unresolved` with the reason;
  - `analyses`: for each analysis, up to 3 constructs, each with the side that has more of it, the evidence sentence ids (one or several read together) and evidence kind, or `none_reason`.
  - `facets`: for each task instance, read from the methods, with the sentence ids that state each one:
    - stimulus modality;
    - stimulus type;
    - response type (button press, speech, saccade, none);
    - effector (right index finger, both hands, foot);
    - response laterality;
    - stimulus laterality, where the design uses it;
    - instruction (BrainMap's list).
    Each value is a facet atom from the factor vocabulary, with its BrainMap/CogPO and HED terms. A facet the paper does not state is `not_reported`; a task with no response is `response_type:none`. Both are explicit, never left blank.
    Where conditions differ on a facet (left-hand vs right-hand blocks, auditory vs visual runs), the label's atoms carry the condition's own value.
  Code builds each analysis's sides as condition lists (D11): each cell's label is one condition carrying that label's atoms; cells of one direction form the side's pooled conditions; held cells add their atoms to every condition. Every condition also gets its task instance's facets, unless its label's atoms set that facet, so each analysis carries stimulus, response, effector and laterality on both sides with the sentence behind each value (James, 2026-12-07: wanted for each contrast). Coverage today, for comparison: stimulus modality 91% of analyses, stimulus type 77%, effector 8%, side 4%; the record's response field is coarse (`button_press`, `none` for 29% of tasks) and names no hand or finger.
- **Mechanical checks** (failures go back to Qwen, up to 3 rounds):
  - one entry per label and per analysis;
  - a cited sentence contains the label;
  - every atom's factor is defined or `new:`, and the factor `level` is never used;
  - every task instance has a value for each facet, `not_reported` included, and each stated value cites a sentence;
  - no condition carries two levels of one factor unless they belong to two events, and then each atom names its event (`emotion[target]:fear`), or a specific factor is used (stimulus vs response side);
  - construct ids are `ca:`, `c:` or `new:`;
  - sentence ids exist.
- **After the pass, by code and short Qwen calls:**
  - tier-2 mirroring;
  - the quote judge on every own link: majority of 3 runs, told the frame, sentences read together;
  - a definition judge on every label: the paper's defining sentence against the atom's factor and level definitions, majority of 3; a disagreement makes a new level, never a forced match;
  - tiers 3–5 in S8b per grouping strategy.
- **Prerequisites:**
  - S5b finished: top 400 factors defined, merge pairs checked, the tail mapped or kept independent;
  - the factor vocabulary frozen as a version for the run, with every resolution recording that version.
- **Gates before scale:**
  - the 26 sampled code labels: at least 22 right (resolve_labels alone: 22, with definitions DPM fixed);
  - S8a pilots 1 and 2: 7/7 hand cases and at least 28/31;
  - G1 (30 Stroop analyses): sides agree with the hand reading;
  - judge agreement with hand grades, measured per tier.
- **Scale:** 15,216 papers and 15,789 calls, each larger than an S8a call. Estimate 6 to 12 days on beast at 4 workers; throughput at 8 workers to be measured first. The judges add about 3 short calls per link and per label. The run is resumable by analysis id.
- **Outputs:**
  - the atom resolution table (paper label → atoms → defining sentence → judge verdict), which supplies every factor's verbatim quotes;
  - structured analyses v1 (D11): sides as condition lists of flat atoms;
  - own and mirrored construct links with quotes and verdicts.

## 5. What is kept, changed, swapped, dropped

| Component | Verdict | Reason |
|---|---|---|
| A0–A2 repair, medical/modality linking | keep | measured, deterministic or high precision |
| A3 `task-design-v4` | keep as first pass; add S2b | cheap and cached, but task 71% and axes 33.6% |
| A4 atom aliases | keep; aliases grow from S5 | one source of atom names |
| A5 structure (kind, baseline, sides) | keep; group design from cells | direction 99.3%; group handling wrong for ~30% (H24) |
| A6 canonical text | change: display only | 50% exact; fragments labels (D3) |
| Key v2 / v3 | keep kind, measure, baseline, direction; drop as pooling key | the atlas already ignores it for pooling |
| B1 atom identity | keep as the one identity | 0.85 merge accuracy; matches records' structure (D3) |
| B1 frame override, #279 retyping | drop as separate kind deciders | kind decided three times today |
| B2 coarsen by frequency | swap for S5 vocabularies (aliases, roles) | frequency cannot tell implementation from comparison (e.g. `language_process:naming` held in 110 Stroop analyses) |
| B3 carry-over, B4 claims, B8 pools, B9 reader | keep as construct candidates; S8 judges them | best source scores 0.65; reader 73% at high confidence; none checks quotes or polarity |
| B7 Cognitive Atlas mapping | keep | hand-checked |
| `relink.py` matching | keep as candidates for S3 only | about 4 in 14 wrong in the safest tier |
| Separate judges (adjudicator, re-link, verifier, group) | fold into S3 | one pass per paper; same evidence |
| v1 fit-assign, taskcat lexicon, regex atoms, contrast sets | already dropped (#258) | 1,227 backfill records remain to migrate (#280) |
| Inventory copies in the atlas | drop; read ns-pond's inventory | three copies today |

## 6. Open decisions (James)

1. Merge or keep the inventory's Stroop Color-Word and Emotional Stroop ids now that the task follows from what
   analyses compare (D2).
2. Where S2b–S9 run in production: ns-pond's normalize stage, the atlas build, or contrast_hub.
3. Scale and GPU time: S2b over all atlas papers; S3 over all atlas papers (cost per paper to be measured);
   S5 over all 237 tasks; judging all 20,143 re-link candidates (~112 GPU-hours); S8a over all 52,719 atlas
   analyses (one pass per paper over its 15,216 papers; cost per paper to be measured, likely days of beast).
4. ~~Facets: HED tags or ns-pond's own open vocabulary.~~ Decided 2026-12-07: all three (D13).
5. Whether ROI and small-volume analyses are dropped from the release or kept as non-map evidence (D6 assumes the
   latter).

## 7. Next measurements (Qwen queue)

- S12: atlas audit of 130 analyses (running), hand check of a sample of its verdicts.
- S5: vocabularies for 13 tasks (the 8 pilot tasks and the conflict family), hand review; then S6 split proposals
  and S7 assignment.
- S3 with sides written in condition atoms, scored exactly on G1.
- S8 rerun under polarity and evidence-from-any-paper, then the quote judge.
- S2b re-measured on G3 with the paradigm rule.
