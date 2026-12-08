"""Would a closed facet layer above the axes help? Scores the normalize-v2 gate's condition pairs at the facet level.

    python -I facet_test.py OUT.json

A condition pair agrees (round 4's scorer) when both labels give it the same set of differing axes. Here each axis is
replaced by its facet first: a pair that disagrees on axes but agrees on facets is a rename within a facet, which a
facet-aware merge step could reconcile. Axes with no facet below count as their own facet ("strict"); "heuristic"
also assigns them by name. Also reports how often the required slots (stimulus modality, response modality, phase)
are filled in the gold labels and in v4's.
"""
import collections, glob, itertools, json, re, sys

sys.path.insert(0, "/data2/james/sensory-renorm-20261119/out/round4")
import labels_lib as L  # noqa: E402

FACETS = {
    "stimulus": "animacy arousal concreteness content distance direction emotion familiarity gaze grammaticality "
                "intelligibility language magnitude membership_stim morph motion orientation race similarity size "
                "stimulus training truth valence word_class word_frequency "
                "deviant_feature motion_coherence humor odor scrambling belief discontinuity gesture information "
                "lexical_ambiguity numerical_format phonological_similarity prosody violation allergy_outcome coherence "
                "color face_age face_gender facial_expression figurativeness item_count motion_type "
                "orthographic_similarity platform platform_visibility pupil_change ratio sentence_constraint solvability "
                "spatial_frequency speech_register study_format surround_phase taste_quality transformation voicing word_order",
    "presentation": "awareness body_site frequency intensity modality rate side speed stimulation synchrony timing "
                    "visual_field eye_state perturbation visibility analgesic_treatment bladder_filling bladder_state "
                    "ear_presentation gravity irrelevant_speech masked_stream",
    "demand": "attention engagement fluency_type judgment language_process load mentalizing memory_instruction "
              "motor_mode operation regulation saccade veracity difficulty "
              "effort game hierarchical_level set_size articulatory_suppression block_type imagery_type pm_intention "
              "stress binding focus intentionality memory_feature memory_storage reasoning_type relation retrieval_mode "
              "rule search_type source task_mixing task_order updating",
    "trial_role": "congruency cs cue_validity distractor expectancy match novelty priming probability repetition "
                  "response_demand sequence serial_position switch target trial_type "
                  "cue_type distractor_relation blocking_role compatibility_type feature_overlap target_location blocking "
                  "contingency emotional_cue_information extinction item_type position previous_congruency previous_trial "
                  "prime_relation revaluation sentence_role sequence_structure transition transition_uncertainty warning_cue",
    "phase": "delay period phase stage sleep_stage game_event decision_stage sleep_state",
    "response": "approach articulation effector pacing breathing eye_movement turn_direction vocalization",
    "behaviour_sort": "accuracy agreement choice confidence cooperation decision memory_outcome memory_response "
                      "stop_outcome insight conformity exploration solution_type spatial_accuracy",
    "outcome": "fairness feedback incentive outcome risk threat uncertainty social_comparison reinforcement",
    "agent_social": "agent membership perspective referent social ball_receipt interaction partner_behavior "
                    "partner_cooperation peer_influence",
}
FACET_OF = {ax: f for f, axes in FACETS.items() for ax in axes.split()}
HEURISTIC = [  # name patterns for axes no table above assigns
    (r"switch|repeat|change|transition|cue|prime|congru|valid|target|trial|previous|novel|oddball|deviant|lure", "trial_role"),
    (r"reward|value|gain|loss|win|outcome|feedback|incentive|punish|money|price|cost", "outcome"),
    (r"phase|period|stage|epoch|time_point|onset|offset|block_half|run", "phase"),
    (r"remember|forgot|correct|error|hit|miss|respons|chose|choice|accept|reject|judg.*_outcome|perform", "behaviour_sort"),
    (r"effector|hand|finger|foot|movement|grip|press|speak|vocal", "response"),
    (r"self|other|partner|social|agent|person|peer|player|actor", "agent_social"),
    (r"modality|visual|auditory|tactile|sound|presentation|contrast_level|luminance|volume|noise|rate|duration", "presentation"),
    (r"task|instruction|attend|load|difficulty|rule|strategy|imagery|demand|operation|process|condition_type", "demand"),
    (r"stimul|face|word|picture|image|object|category|content|scene|emotion|food|clothing|type|class|size|shape|color", "stimulus"),
]


def facet(ax, heuristic):
    if ax in FACET_OF:
        return FACET_OF[ax]
    if heuristic:
        for rx, f in HEURISTIC:
            if re.search(rx, ax):
                return f
    return "axis:" + ax


def as_label(t):
    """A template-shape answer (levels as a list) in guide shape, as normalize-v2's axes_mismatch.py reads it."""
    return {"task": t.get("task"), "family": t.get("family"), "task_confidence": t.get("task_confidence"),
            "factors": [{"from_term": f.get("from_term"), "axis": f.get("axis") or "",
                         "levels": {str(x.get("level")): x.get("value") for x in f.get("levels") or [] if isinstance(x, dict)}}
                        for f in t.get("factors") or [] if isinstance(f, dict)],
            "context": [x for x in t.get("context") or [] if isinstance(x, dict) and x.get("axis")],
            "conditions": [{"id": c.get("id"), "kind": c.get("kind"),
                            "atoms": [a for a in c.get("atoms") or [] if isinstance(a, dict) and a.get("axis")],
                            "expansion": c.get("expansion"), "gloss": c.get("gloss")}
                           for c in t.get("conditions") or [] if isinstance(c, dict)]}


def pair_rows(gold, pred):
    """(gold differing axes, pred differing axes) per condition pair, as round 4's compare() selects pairs."""
    ca, cb = {c["id"]: c for c in gold["conditions"]}, {c["id"]: c for c in pred["conditions"]}
    ids = sorted(set(ca) & set(cb))
    for i, j in itertools.combinations(ids, 2):
        if ca[i]["kind"] == cb[i]["kind"] == "task_state" or ca[j]["kind"] == cb[j]["kind"] == "task_state":
            yield L.differing_axes(ca[i], ca[j]), L.differing_axes(cb[i], cb[j])


def slots(label):
    axes = {a["axis"] for c in label["conditions"] for a in c["atoms"]} | {a["axis"] for a in label["context"]}
    return {"stimulus modality": "modality" in axes, "response modality": bool(axes & {"effector", "articulation"}),
            "phase": bool(axes & {"phase", "period", "stage"})}


def main():
    G = "/data2/james/normalize-v2-20261126/gate/score"
    gold = {json.loads(l)["id"]: L.normalize(as_label(json.loads(json.loads(l)["target_json"]))) for l in open(f"{G}/rows_ft.jsonl")}
    pred = {}
    for l in open(f"{G}/pred.jsonl"):
        x = json.loads(l)
        try:
            pred[x["id"]] = L.normalize(as_label(json.loads(x["pred"])))
        except Exception:  # noqa: BLE001 - an unreadable answer has no pairs
            pass
    t = collections.Counter()
    unassigned = collections.Counter()
    examples, seen = [], set()
    per_task = collections.defaultdict(collections.Counter)
    for rid, g in gold.items():
        p = pred.get(rid)
        if p is None:
            continue
        for ga, pa in pair_rows(g, p):
            t["pairs"] += 1
            same_axes = ga == pa
            t["axes agree"] += same_axes
            per_task[rid]["pairs"] += 1
            per_task[rid]["axes"] += same_axes
            for name, h in (("strict", False), ("heuristic", True)):
                # multiset: one facet per axis, so a dropped or merged axis still disagrees
                gf = sorted(facet(a, h) for a in ga)
                pf = sorted(facet(a, h) for a in pa)
                t[f"facets agree ({name})"] += gf == pf
                per_task[rid][name] += gf == pf
                if not same_axes and gf == pf:
                    t[f"renames within a facet ({name})"] += 1
                    key = (rid, tuple(sorted(ga)), tuple(sorted(pa)))
                    if h and key not in seen and len(examples) < 20:
                        seen.add(key)
                        examples.append((rid, sorted(ga), sorted(pa)))
            if not same_axes and pa < ga:
                t["v4 names fewer axes (subset)"] += 1
            for a in ga | pa:
                if a not in FACET_OF:
                    unassigned[a] += 1
    cov = {"gold": collections.Counter(), "v4": collections.Counter()}
    for rid, g in gold.items():
        for who, lab in (("gold", g), ("v4", pred.get(rid))):
            if lab:
                cov[who]["tasks"] += 1
                cov[who].update(k for k, v in slots(lab).items() if v)
    vocab_axes = set(json.load(open("/data2/james/sensory-renorm-20261119/out/round4/condition_vocabulary_v3.json"))["axes"])
    tasks = [c for c in per_task.values() if c["pairs"]]
    mean = lambda k: f"{100 * sum(c[k] / c['pairs'] for c in tasks) / len(tasks):.1f}%"
    out = {
        "tasks with pairs": len(tasks),
        "per-task mean agreement": {"axes": mean("axes"), "facets (strict)": mean("strict"),
                                     "facets (heuristic)": mean("heuristic")},
        "condition pairs": {k: (f"{v}/{t['pairs']} ({100 * v / t['pairs']:.1f}%)" if k != "pairs" else v) for k, v in t.items()},
        "required slots filled (tasks)": {w: dict(c) for w, c in cov.items()},
        "vocabulary axes without a facet": sorted(vocab_axes - set(FACET_OF)),
        "axes in disagreeing pairs with no facet table entry (top 25)": unassigned.most_common(25),
        "renames within a facet (heuristic), examples": examples,
    }
    json.dump(out, open(sys.argv[1], "w"), indent=1)
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
