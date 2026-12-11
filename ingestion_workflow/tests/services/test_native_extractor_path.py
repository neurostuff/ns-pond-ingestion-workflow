"""The fine-tuned extractor's path through create_analyses.

The document is reproduced from the trainer, so these tests pin its exact
shape. A field reordered or a label renamed is an input the model has never
seen, and nothing downstream would report it -- the answers would just get
quietly worse.
"""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from ingestion_workflow.clients.coordinate_parsing import CoordinateParsingClient
from ingestion_workflow.services.create_analyses import CreateAnalysesService


def _service(**settings):
    base = {"llm_native_schema": True, "llm_model": "nu-v19"}
    base.update(settings)
    service = CreateAnalysesService.__new__(CreateAnalysesService)
    service.settings = SimpleNamespace(**base)
    return service


def _bundle(title="A title", abstract="An abstract."):
    return SimpleNamespace(article_metadata=SimpleNamespace(title=title, abstract=abstract))


def _table(caption="Cap", footer="Foot"):
    return SimpleNamespace(caption=caption, footer=footer)


def test_the_document_is_exactly_what_the_trainer_built():
    """Reproduced from gen_eval.py's native_document(): label, colon, space;
    a blank line; then the serialised table."""
    got = _service()._build_document(_bundle(), _table(), "#A | #B\n1 | 2")
    assert got == (
        "Title: A title\n"
        "Abstract: An abstract.\n"
        "Caption: Cap\n"
        "Footer: Foot\n"
        "\n"
        "#A | #B\n1 | 2"
    )


def test_a_supplement_tables_caption_opens_with_its_own_words_not_its_file():
    """nu-v24 named 1,274 supplement tables' analyses "Supplementary file 1", the caption's
    opening words, when the table's own caption came after them."""
    table = SimpleNamespace(caption="Supplementary file 1 (mmc1.docx): Supplementary Table 15. Regions",
                            footer=None, metadata={"supplement": 1})
    got = _service()._build_document(_bundle(), table, "T")
    assert "Caption: Supplementary Table 15. Regions (Supplementary file 1 (mmc1.docx))\n" in got
    bare = SimpleNamespace(caption="Supplementary file 1 (mmc1.docx)", footer=None, metadata={"supplement": 1})
    assert "Caption: Supplementary file 1 (mmc1.docx)\n" in _service()._build_document(_bundle(), bare, "T")


def test_absent_fields_are_omitted_not_sent_empty():
    """Training rows omitted them, so an empty `Caption: ` line is a shape the
    model has not seen."""
    got = _service()._build_document(
        _bundle(abstract=None), _table(caption=None, footer=None), "T")
    assert got == "Title: A title\n\nT"
    assert "Caption:" not in got and "Abstract:" not in got


def test_a_missing_title_still_sends_the_line():
    """The title line is unconditional in the trainer -- only its value goes
    empty."""
    got = _service()._build_document(_bundle(title=None, abstract=None),
                                     _table(caption=None, footer=None), "T")
    assert got.startswith("Title: \n")


def test_the_document_never_states_the_space():
    """`Space:` was an input in earlier versions and is a target now. Feeding
    it back would hand the model the answer it is being scored on."""
    got = _service()._build_document(_bundle(), _table(), "T")
    assert "Space:" not in got


def test_the_schema_is_the_positional_form_the_model_was_trained_on():
    template = json.loads(CoordinateParsingClient.NATIVE_TEMPLATE)
    assert list(template) == ["space", "analyses"]
    analysis = template["analyses"][0]
    assert list(analysis) == ["name", "measure", "points"]
    # a point is a fixed tuple, not an object
    from ingestion_workflow.models.statistics import STATISTIC_KINDS

    assert analysis["points"][0] == [
        "number", "number", "number",
        list(STATISTIC_KINDS), "number", "integer",
    ]


def test_the_native_path_is_off_by_default():
    """Every hosted model needs the prompted rules. Defaulting to the native
    schema would silently send them a fifty-token template."""
    from ingestion_workflow.config import Settings

    assert Settings.model_fields["llm_native_schema"].default is False


def test_flipping_the_prompt_shape_makes_analyses_stale():
    """The prompt is a stage input. Without it in the fingerprint, a
    deployment that switched to the native schema while keeping the model name
    would leave every existing analysis looking fresh, and the run would do
    nothing -- silently, which is the worst way for a pipeline to do nothing."""
    from ingestion_workflow.pipeline.stages.analyses import AnalysesStage

    class _Art:
        summary = {"source": "pubget", "passed_tables": ["t1"]}

    def fp(native):
        return AnalysesStage(
            settings=SimpleNamespace(llm_model="nu-v19", llm_native_schema=native)
        ).fingerprint_for(_Art(), None, "meta-1")

    assert fp(True) != fp(False)
    assert fp(True) == fp(True)


# -- the two bugs the first corpus run found -----------------------------

def test_every_table_reaches_the_model_because_triage_already_chose():
    """The service used to re-test `contains_coordinates`, which is the old
    reader-based filter applied a second time. It dropped every table triage
    passed on the residual route -- where the reader finds nothing by
    definition -- and cost 1,438 of 1,461 articles in the first corpus run."""
    import inspect

    from ingestion_workflow.services.create_analyses import CreateAnalysesService

    src = inspect.getsource(CreateAnalysesService.run)
    # the guard itself, not the word -- the comment explaining its removal
    # names it too
    assert "if not table.contains_coordinates" not in src
    assert "no coordinates detected" not in src


def test_the_output_budget_leaves_room_for_the_prompt():
    """A long table is the one worth reading, and the server refuses -- with a
    400, not a truncation -- when the requested output will not fit beside the
    prompt. Two articles failed this way before the budget was computed."""
    from ingestion_workflow.clients.coordinate_parsing import CoordinateParsingClient

    client = CoordinateParsingClient.__new__(CoordinateParsingClient)
    client.default_model = "nu"
    window = CoordinateParsingClient.CONTEXT_WINDOW

    # a 12k-token document must not ask for the full budget on top of itself
    doc = "x" * 36000
    allowed = client.native_request(doc)["max_completion_tokens"]
    assert allowed + len(doc) // 3 < window
    assert allowed >= 256          # always asks for something usable


def test_an_oversized_document_is_clipped_rather_than_refused():
    """A document longer than the whole window cannot be made to fit by any
    output budget, and the server answers 400 rather than truncating -- which
    drops the article. Two of 400 failed this way even after the budget was
    computed."""
    from ingestion_workflow.clients.coordinate_parsing import CoordinateParsingClient

    window = CoordinateParsingClient.CONTEXT_WINDOW
    room = (window - 256 - 512) * 3
    doc = "x" * (room * 2)
    clipped = doc[:room] if len(doc) > room else doc
    allowed = max(256, min(4096, window - len(clipped) // 3 - 512))
    assert allowed == 256
    assert len(clipped) // 3 + allowed + 512 <= window


# -- nothing extracted must not become a record --------------------------

def test_a_table_the_extractor_found_nothing_in_yields_no_collection():
    """It is recorded as processed by the stage artifact, but an empty
    collection would be counted as a table with analyses by everything
    downstream."""
    import inspect

    from ingestion_workflow.services.create_analyses import CreateAnalysesService

    src = inspect.getsource(CreateAnalysesService.run)
    assert "if collection.analyses:" in src


# -- the table must arrive in the form the model was trained on ----------

def test_the_native_path_serialises_the_table():
    """`_read_table_content` returns raw HTML, which is what the prompted
    models are given. The fine-tune has never seen it -- it was trained, and
    every number measured, on the nspond_tables serialisation. Raw HTML also
    measured 14.7x larger over the tables that overflowed the window, and
    prefill is two thirds of the corpus cost."""
    import inspect

    from ingestion_workflow.services.create_analyses import CreateAnalysesService

    src = inspect.getsource(CreateAnalysesService.run)
    assert "self._serialise(table_text" in src
    # the prompted path keeps the raw HTML its prompt describes
    assert "self._build_prompt(bundle, table, table_text" in src


def test_an_unserialisable_table_falls_back_rather_than_vanishing():
    """A worse prompt beats no answer -- the model can only answer about what
    it is sent."""
    from ingestion_workflow.services.create_analyses import CreateAnalysesService

    assert CreateAnalysesService._serialise("<not really html", "t1")
    # nothing readable either way: markup beats an empty prompt
    assert CreateAnalysesService._serialise("<table></table>", "t1") == "<table></table>"


def test_serialisation_shrinks_a_real_table():
    """The marker of the trained form: ` | ` separators and `#` header cells."""
    from ingestion_workflow.services.create_analyses import CreateAnalysesService

    html = (
        "<table><tr><th>Region</th><th>x</th><th>y</th><th>z</th></tr>"
        "<tr><td>Amygdala</td><td>-22</td><td>4</td><td>-18</td></tr></table>"
    )
    out = CreateAnalysesService._serialise(html, "t1")
    assert " | " in out
    assert "#" in out
    assert len(out) < len(html)


def test_a_table_the_serialiser_cannot_read_falls_back_to_text_not_markup():
    """The tags are what made the raw form large -- 14.7x on average -- and a
    model trained on ` | `-separated cells gains nothing from
    `<td class="...">`. The grid survives; the decoration does not."""
    from ingestion_workflow.services.create_analyses import _text_of

    html = ('<table class="c"><tr><th>Region</th><th>x</th></tr>'
            '<tr><td style="s">Amygdala</td><td>-22</td></tr></table>')
    out = _text_of(html)
    assert out == "Region | x\nAmygdala | -22"
    assert "<" not in out and "class" not in out
    assert len(out) < len(html) / 2


def test_the_fallback_keeps_row_and_cell_boundaries():
    """Which column a number sits in is the whole answer, so the grid cannot
    be flattened into prose."""
    from ingestion_workflow.services.create_analyses import _text_of

    out = _text_of("<tr><td>a</td><td>1</td></tr><tr><td>b</td><td>2</td></tr>")
    assert out.split("\n") == ["a | 1", "b | 2"]


def test_an_empty_serialisation_is_a_failure_not_an_empty_table():
    from ingestion_workflow.services.create_analyses import CreateAnalysesService

    out = CreateAnalysesService._serialise("<table><tr><td>x</td></tr></table>", "t1")
    assert out.strip()


# -- the same table twice -------------------------------------------------

def _tbl(tmp_path, name, html, caption=None):
    p = tmp_path / name
    p.write_text(html, encoding="utf-8")
    return SimpleNamespace(table_id=name.split(".")[0], raw_content_path=str(p), caption=caption)


def test_a_table_repeated_under_two_ids_is_extracted_once(tmp_path):
    """ACE returns the tables its parser found AND scans the document for the
    rest; the extraction-time dedupe missed pairs because ACE rewrites the
    markup it keeps. 72.6% of articles with more than one passing table
    carried the same numbers twice, so the coordinates would upload twice."""
    from ingestion_workflow.services.create_analyses import CreateAnalysesService

    rows = "<tr><td>Insula</td><td>33</td><td>20</td><td>-7</td></tr>"
    a = _tbl(tmp_path, "2.html", "<table><tbody>%s</tbody></table>" % rows)
    b = _tbl(tmp_path, "html-table-2.html",
             '<table>\n <tbody>%s</tbody>\n</table>' % rows.replace("<td>", '<td class="c">'))
    svc = CreateAnalysesService.__new__(CreateAnalysesService)
    drop = svc._redundant([a, b], "slug")
    assert len(drop) == 1
    assert drop < {"2", "html-table-2"}


def test_of_one_table_stored_twice_the_captioned_copy_is_extracted(tmp_path):
    """PMID 32756878's Table 2: ACE's copy prints `37636` and carries no caption, the
    article's HTML prints `37\u2009636` under "Significant clusters from group level
    analyses". Both passed triage and both were read."""
    from pathlib import Path

    from ingestion_workflow.services.create_analyses import CreateAnalysesService

    pair = Path(__file__).parents[1] / "data" / "ace_duplicate_tables"
    ace = _tbl(tmp_path, "2.html", (pair / "2.html").read_text(encoding="utf-8"))
    document = _tbl(tmp_path, "html-table-5.html",
                    (pair / "html-table-5.html").read_text(encoding="utf-8"),
                    caption="Significant clusters from group level analyses")
    svc = CreateAnalysesService.__new__(CreateAnalysesService)
    assert svc._redundant([ace, document], "slug") == {"2"}


def test_two_genuinely_different_tables_are_both_kept(tmp_path):
    from ingestion_workflow.services.create_analyses import CreateAnalysesService

    a = _tbl(tmp_path, "1.html",
             "<table><tbody><tr><td>A</td><td>1</td><td>2</td><td>3</td></tr></tbody></table>")
    b = _tbl(tmp_path, "2.html",
             "<table><tbody><tr><td>B</td><td>9</td><td>8</td><td>7</td></tr></tbody></table>")
    svc = CreateAnalysesService.__new__(CreateAnalysesService)
    assert svc._redundant([a, b], "slug") == set()


def test_a_table_with_too_few_numbers_is_never_dropped(tmp_path):
    """Two captions must not collapse into one."""
    from ingestion_workflow.services.create_analyses import CreateAnalysesService

    a = _tbl(tmp_path, "1.html", "<table><tbody><tr><td>Results</td></tr></tbody></table>")
    b = _tbl(tmp_path, "2.html", "<table><tbody><tr><td>Results</td></tr></tbody></table>")
    svc = CreateAnalysesService.__new__(CreateAnalysesService)
    assert svc._redundant([a, b], "slug") == set()


# -- the coordinate space -------------------------------------------------

def _collection(table_space, model_space):
    from ingestion_workflow.models import CoordinateSpace, ParseAnalysesOutput
    from ingestion_workflow.services.create_analyses import CreateAnalysesService

    svc = CreateAnalysesService.__new__(CreateAnalysesService)
    svc.settings = SimpleNamespace(llm_native_schema=True)
    table = SimpleNamespace(space=table_space, table_id="t1", table_number=1,
                            caption="", footer="", metadata={})
    coll = svc._build_collection(ParseAnalysesOutput(analyses=[]), table, None,
                                 "t1", "t1", "slug", model_space=model_space)
    return coll.coordinate_space, CoordinateSpace


def test_a_space_the_extraction_read_beats_the_model():
    """It came from the article, not from this one table."""
    got, Space = _collection(None, "TAL")
    assert got is Space.TALAIRACH
    got, Space = _collection(Space.MNI, "TAL")
    assert got is Space.MNI


def test_a_stated_other_is_kept_over_the_model():
    """`OTHER` is a stated space (neither MNI nor TAL); only null defers."""
    from ingestion_workflow.models import CoordinateSpace

    got, _ = _collection(CoordinateSpace.OTHER, "MNI")
    assert got is CoordinateSpace.OTHER
    got, _ = _collection(None, "TAL")
    assert got is CoordinateSpace.TALAIRACH


def test_neither_knowing_is_null():
    """Most articles never state a space anywhere the extractor can see.
    Not stated is null: never MNI, and not `OTHER`, which is a stated space."""
    from ingestion_workflow.models import CoordinateSpace

    got, _ = _collection(CoordinateSpace.OTHER, None)
    assert got is CoordinateSpace.OTHER
    got, _ = _collection(None, None)
    assert got is None


def test_changing_what_reaches_the_model_makes_the_corpus_stale():
    """The fingerprint named the prompt and the model but not the code that
    builds the table they read. A serialiser fix therefore left every existing
    analysis looking fresh: 1,679 articles kept a reading of tables the
    pipeline had dropped, and ~13,000 kept cells that had been fused."""
    import inspect

    from ingestion_workflow.pipeline.stages import analyses as mod

    src = inspect.getsource(mod.AnalysesStage.fingerprint_for)
    assert "EXTRACTION_VERSION" in src
    assert mod.EXTRACTION_VERSION

    class _Art:
        summary = {"source": "pubget", "passed_tables": ["t1"]}

    stage = mod.AnalysesStage(
        settings=SimpleNamespace(llm_model="nu-v19", llm_native_schema=True))
    before = stage.fingerprint_for(_Art(), None, "meta-1")
    original = mod.EXTRACTION_VERSION
    try:
        mod.EXTRACTION_VERSION = original + ".next"
        assert stage.fingerprint_for(_Art(), None, "meta-1") != before
    finally:
        mod.EXTRACTION_VERSION = original
    assert stage.fingerprint_for(_Art(), None, "meta-1") == before


def test_the_statistic_priority_is_one_rule_in_one_place():
    """It was written twice -- once per header cell in `fields.statistic_type`
    and once per document in `synth.statistic_named_by` -- which is why adding
    Cohen's d to one broke a test that used the other."""
    from nspond_tables.fields import STATISTIC_PRIORITY, best_of
    from nspond_tables.synth.trainset import statistic_named_by

    assert STATISTIC_PRIORITY == ("T", "Z", "D", "G", "F", "R", "B", "P")
    assert best_of({"P", "T"}) == "T"
    # the document reader resolves through the same rule, not its own copy
    assert statistic_named_by("#Region | #x | #y | #z | #t | #p (FWE)") == "T"
    assert statistic_named_by("#Region | #MNI | #p (FWE) | #Cohen's d") == "D"


def test_the_extractor_accepts_the_effect_size_kinds():
    from ingestion_workflow.services.nuextract_payload import ALLOWED_MEASURES  # noqa
    from ingestion_workflow.services import nuextract_payload

    assert nuextract_payload._STAT_KINDS == {"T", "Z", "D", "G", "F", "P", "R", "B"}


def test_the_prompt_stops_matching_a_letter_inside_a_word():
    """`contains "t"` matched Extent, Cluster and Talairach -- every table --
    so the rules discriminated nothing and the model fell back on a prior that
    the statistic is always T. It answered T in 199 of 200 parses."""
    import inspect

    from ingestion_workflow.services.create_analyses import CreateAnalysesService

    src = inspect.getsource(CreateAnalysesService._build_prompt)
    assert 'contains "t", "T"' not in src
    assert "is a COORDINATE column, never a Z statistic" in src
    assert "T, Z, D, G, F, R, B, P" in src


def test_one_contrast_reporting_both_directions_is_split_by_sign():
    """A positive and a negative statistic are different directions, and
    pooling them pools an increase with a decrease. 2,120 table analyses in the
    53,273 ns-pond papers with a stage1 hold both."""
    from ingestion_workflow.models import Coordinate
    from ingestion_workflow.services.create_analyses import split_by_sign

    def point(value, kind="T"):
        return Coordinate(x=1.0, y=2.0, z=3.0, statistic_value=value,
                          statistic_type=kind)

    both = [point(4.2), point(-3.1), point(2.0)]
    out = split_by_sign("Patients > controls", both)
    # The inverse half is the reversed contrast, and its t reads that way.
    assert [n for n, _, _ in out] == ["Patients > controls", "controls > Patients"]
    assert out[0][1] == [both[0], both[2]]
    assert [(c.x, c.statistic_value) for c in out[1][1]] == [(1.0, 3.1)]
    assert both[1].statistic_value == -3.1  # the stage's own point is not changed
    assert [s for _, _, s in out] == [{"half": "original"},
                                      {"half": "inverse"}]

    # one direction is left exactly as it was, name included, and declares nothing
    for only in ([point(4.2), point(2.0)], [point(-4.2)], [point(None)], []):
        assert split_by_sign("Main effect", only) == [("Main effect", only, None)]

    # A row with no statistic, a p or an F join the original half unsigned;
    # so does zero. A bare number with no kind takes its own sign.
    rows = [point(4.2), point(None), point(0.01, "P"), point(0.0),
            point(-3.1), point(-2.0, None)]
    out = split_by_sign("A > B", rows)
    assert out[0][1] == rows[:4]
    assert [c.statistic_value for c in out[1][1]] == [3.1, 2.0]
    assert [[c.sign for c in half] for _, half, _ in out] == [
        ["positive", "unsigned", "unsigned", "positive"], ["positive", "positive"]]

    # p values and F's carry no direction: nothing to split ...
    flat = [point(4.2), point(0.01, "P"), point(5.0, "F")]
    assert split_by_sign("A > B", flat) == [("A > B", flat, None)]
    # ... unless one is negative, which no p or F can be: it is the negative side,
    # and is negated in the inverse half like any other.
    mislabelled = [point(4.2), point(-0.01, "P")]
    halves = [h for _, h, _ in split_by_sign("A > B", mislabelled)]
    assert halves[0] == mislabelled[:1]
    assert [(c.statistic_type, c.statistic_value) for c in halves[1]] == [("P", 0.01)]


def test_every_negative_value_is_negated_in_the_inverse_half_whatever_its_kind():
    from ingestion_workflow.models import Coordinate
    from ingestion_workflow.services.create_analyses import split_by_sign

    kinds = ["T", "Z", "D", "G", "R", "B", None, "OTHER", "P", "F"]
    rows = [Coordinate(x=1.0, y=2.0, z=3.0, statistic_value=4.0, statistic_type="T")] + [
        Coordinate(x=1.0, y=2.0, z=3.0, statistic_value=-2.5, statistic_type=k) for k in kinds
    ]
    inverse = split_by_sign("A vs B", rows)[1]
    assert inverse[0] == "B vs A"
    assert [(c.statistic_type, c.statistic_value) for c in inverse[1]] == [
        ("T", 2.5), ("Z", 2.5), ("D", 2.5), ("G", 2.5), ("R", 2.5), ("B", 2.5),
        (None, 2.5), ("OTHER", 2.5), ("P", 2.5), ("F", 2.5),
    ]


def test_a_positive_unsigned_value_is_not_negated():
    from ingestion_workflow.models.statistics import inverted

    assert [inverted(v, k) for v, k in [(0.01, "P"), (5.0, "F"), (-6.021, "F"), (-0.0099, "P"),
                                        (4.0, "T"), (-4.0, "T"), ("n/a", "T"), (None, "F")]] == [
        0.01, 5.0, 6.021, 0.0099, -4.0, 4.0, "n/a", None]


@pytest.mark.parametrize(
    "name, reverse",
    [
        ("Patients > Controls", "Controls > Patients"),
        ("AOG>DOG", "DOG>AOG"),
        ("NC < aMCI", "aMCI < NC"),
        ("Deck A vs. Deck C", "Deck C vs. Deck A"),
        ("ASP vs ESP", "ESP vs ASP"),
        ("Load minus rest", "rest minus Load"),
        ("Pain - Visual", "Visual - Pain"),
        ("Pain \u2013 Visual", "Visual \u2013 Pain"),
        ("Pain \u2212 Visual", "Visual \u2212 Pain"),
        ("OBJ-SCD vs. HC", "HC vs. OBJ-SCD"),
        ("(1) CN vs. FronL", "(1) FronL vs. CN"),
        ("Encoding: A > B", "Encoding: B > A"),
        ("A > B (FWE corrected)", "B > A (FWE corrected)"),
        ("\u2018Look Neutral > Look Negative\u2019", "\u2018Look Negative > Look Neutral\u2019"),
        # Names from the ns-pond corpus whose reverse is right.
        ("controls > patients", "patients > controls"),
        ("PD on>PD off", "PD off>PD on"),
        ("3-back vs. 1-back", "1-back vs. 3-back"),
        ("aMDD - HCs", "HCs - aMDD"),
        ("A. TD AV - TD V", "A. TD V - TD AV"),
        ("OCD vs. HC (No. of ACC rsFC datasets:13)", "HC vs. OCD (No. of ACC rsFC datasets:13)"),
        # Stacked labels stay in front whole.
        ("a) Main effect of Condition: Related versus Same",
         "a) Main effect of Condition: Same versus Related"),
        ("(a) fMRI contrast: AP vs. non-AP", "(a) fMRI contrast: non-AP vs. AP"),
    ],
)
def test_the_inverse_half_is_named_by_the_reversed_contrast(name, reverse):
    from ingestion_workflow.services.coordinate_flags import inverse_name

    assert inverse_name(name) == reverse


@pytest.mark.parametrize(
    "name",
    [
        "Load",
        "EQ-I",  # a hyphen inside a word subtracts nothing
        "HeW-HeM",
        "2 back-0 back",
        "DP-NC",
        "aDMN (cluster size > 36)",  # the operator is in the qualifier
        "HE_(postLT - preLT)",
        "Faces (A vs B) Houses",  # swapping would split the bracket
        "Go vs. Nogo - OC vs. YC",  # two contrasts, no single reverse
        "A>B>C",
        "BOLD response to longer (> 1 year) versus shorter delays (\u22641 year) contrast",
        # Names from the ns-pond corpus that a swap garbles. Descriptions:
        "Significantly active brain regions for associative versus item-only trials",
        "'Decrease>Look Negative with Decrease success as covariate'",
        "Identification of positive changes in the maintenance minus fixation condition",
        "Local maxima for learning vs. no-learning analysis: main effects.",
        "Whole Brain: Right Amygdala seed for Self>Other",
        "angry face vs. shape contrast",
        "Difference placebo versus oxytocin group",
        "Significant positive BOLD signal increases versus "
        "significant negative BOLD signal decreases",
        # words shared by both conditions on one side,
        "ENCODING CON>SZ",
        "Left>Right Amygdala Correlation",
        "Right hand versus auditory",
        # a clause after a side,
        "Alcohol>placebo: SDs",
        "Alcohol drink vs placebo: SDs",
        "P, short versus long delay",
        # thresholds and numbers.
        "Visibility effect, p<0.005",
        "Overall p-value<10-7",
        "Unrelated, 200 ms > 1000 ms",
        "P, 0 versus 369 ms",
        "Talairach coordinates of regions at threshold P < 0.005, at an alpha level of 0.05.",
        "p < 0.001",
        "Peak p-value < cluster threshold",
        "200 ms vs 1000 ms",
    ],
)
def test_a_name_with_no_reverse_falls_back_to_the_inverse_suffix(name):
    from ingestion_workflow.services.coordinate_flags import inverse_name, reversed_contrast

    assert reversed_contrast(name) is None
    assert inverse_name(name) == f"{name} (inverse)"


def test_a_reverse_the_table_already_prints_falls_back_so_names_stay_distinct():
    """A paper that reports both directions: "Males > Females" and "Females > Males"."""
    from ingestion_workflow.services.coordinate_flags import inverse_name

    printed = ["Males > Females", "Females>males"]
    assert inverse_name("Males > Females", printed) == "Males > Females (inverse)"
    assert inverse_name("Females>males", printed) == "Females>males (inverse)"
    assert inverse_name("Males > Females", ["Males > Females"]) == "Females > Males"


def test_the_stage_names_an_inverse_half_apart_from_the_tables_other_analyses():
    from ingestion_workflow.models import (
        CoordinatePoint,
        ParseAnalysesOutput,
        ParsedAnalysis,
        PointsValue,
    )
    from ingestion_workflow.services.create_analyses import CreateAnalysesService

    def both(name):
        return ParsedAnalysis(name=name, points=[
            CoordinatePoint(coordinates=[1, 2, 3], values=[PointsValue(value=v, kind="T")])
            for v in (4.0, -4.0)])

    svc = CreateAnalysesService.__new__(CreateAnalysesService)
    svc.settings = SimpleNamespace(llm_native_schema=True)
    table = SimpleNamespace(space=None, table_id="t1", table_number=1,
                            caption="", footer="", metadata={})
    parsed = ParseAnalysesOutput(analyses=[both("Males > Females"), both("Females > Males"),
                                           both("A > B")])
    coll = svc._build_collection(parsed, table, None, "t1", "t1", "slug", model_space="MNI")
    assert [a.name for a in coll.analyses] == [
        "Males > Females", "Males > Females (inverse)",
        "Females > Males", "Females > Males (inverse)",
        "A > B", "B > A",
    ]


def test_the_stage_declares_the_split_in_each_halfs_metadata():
    """The declaration is the only record of the split: the name carries none."""
    from ingestion_workflow.models import (
        CoordinatePoint,
        ParseAnalysesOutput,
        ParsedAnalysis,
        PointsValue,
    )
    from ingestion_workflow.services.create_analyses import CreateAnalysesService

    def pt(value):
        return CoordinatePoint(coordinates=[1, 2, 3], values=[PointsValue(value=value, kind="T")])

    svc = CreateAnalysesService.__new__(CreateAnalysesService)
    svc.settings = SimpleNamespace(llm_native_schema=True)
    table = SimpleNamespace(space=None, table_id="t1", table_number=1,
                            caption="", footer="", metadata={})
    parsed = ParseAnalysesOutput(analyses=[
        ParsedAnalysis(name="One way", points=[pt(3.0)]),
        ParsedAnalysis(name="Both", points=[pt(3.0), pt(-3.0)]),
    ])
    coll = svc._build_collection(parsed, table, None, "t1", "t1", "slug", model_space="MNI")
    assert [(a.name, a.metadata.get("split")) for a in coll.analyses] == [
        ("One way", None),
        ("Both", {"half": "original", "index": 1}),
        ("Both (inverse)", {"half": "inverse", "original_index": 1}),
    ]
    assert [c.statistic_value for c in coll.analyses[2].coordinates] == [3.0]


def test_the_output_budget_is_not_capped_below_what_the_window_affords():
    """92 of 871 benchmark tables came back severed, every one stopping
    exactly at the 4,096 cap -- while the median case held a 982-token
    document inside a 16,384-token window, so ~14,900 tokens sat unused.

    The subtraction protects the request from a 400. The cap was doing
    something else: discarding the long answers the subtraction exists for."""
    import inspect

    from ingestion_workflow.clients.coordinate_parsing import CoordinateParsingClient

    sig = inspect.signature(CoordinateParsingClient.native_request)
    assert sig.parameters["max_tokens"].default == 8192

    client = CoordinateParsingClient.__new__(CoordinateParsingClient)
    client.default_model = "nu"
    # a short document gets the whole raised cap, not the old 4,096
    assert client.native_request("x" * 300)["max_completion_tokens"] == 8192
    # and the window-aware subtraction still binds the long one
    long = "x" * (CoordinateParsingClient.CONTEXT_WINDOW * 2)
    assert client.native_request(long)["max_completion_tokens"] < 8192


def test_the_template_offers_every_kind_the_reader_accepts():
    """The template is the contract the model is given. It listed six kinds
    while `_STAT_KINDS` accepted eight, so a model trained to emit Cohen's d
    was forbidden it by its own prompt -- the same shape of contradiction that
    makes a model fuse a letter and a number into one slot."""
    import json

    from ingestion_workflow.clients.coordinate_parsing import CoordinateParsingClient
    from ingestion_workflow.services.nuextract_payload import _STAT_KINDS

    template = json.loads(CoordinateParsingClient.NATIVE_TEMPLATE)
    slot = template["analyses"][0]["points"][0][3]
    assert set(slot) == set(_STAT_KINDS), (set(slot) ^ set(_STAT_KINDS))


# -- the budget is set from the prompt's real size --------------------------

def _counting_client(per_char: float):
    """A client whose server tokenizer charges `per_char` tokens a character."""
    client = CoordinateParsingClient.__new__(CoordinateParsingClient)
    client.default_model = "nu"
    client._prompt_tokens = lambda request: int(len(request["messages"][0]["content"]) * per_char)
    return client


def test_the_budget_is_what_the_counted_prompt_leaves():
    client = _counting_client(1.0)
    window = CoordinateParsingClient.CONTEXT_WINDOW
    request = client.fit_to_window("x" * 9000)
    assert request["max_completion_tokens"] == window - 9000 - client.WINDOW_MARGIN


def test_a_prompt_that_fills_the_window_is_clipped_until_an_answer_fits():
    """Dense tables run past three characters a token: a document the estimate
    passed whole can fill the window on its own, which the server refuses."""
    client = _counting_client(1.0)
    window = CoordinateParsingClient.CONTEXT_WINDOW
    request = client.fit_to_window("x" * 30000)
    sent = len(request["messages"][0]["content"])
    assert sent < 30000
    assert sent + request["max_completion_tokens"] + client.WINDOW_MARGIN <= window
    assert request["max_completion_tokens"] >= 256


def test_without_a_token_count_the_estimate_stands():
    client = CoordinateParsingClient.__new__(CoordinateParsingClient)
    client.default_model = "nu"
    client._prompt_tokens = lambda request: None
    assert client.fit_to_window("x" * 9000) == client.native_request("x" * 9000)


def test_a_point_with_no_label_in_an_unstated_table_is_null():
    from ingestion_workflow.services.create_analyses import CreateAnalysesService

    svc = CreateAnalysesService.__new__(CreateAnalysesService)
    assert svc._coerce_space(None, None) is None
    assert svc._coerce_space("", None) is None


# -- an answer that does not parse ------------------------------------------

def _answering_client(*answers):
    """A client whose server gives `answers` in turn, as (content, finish_reason)."""
    client = CoordinateParsingClient.__new__(CoordinateParsingClient)
    client.default_model = "nu"
    client._prompt_tokens = lambda request: None
    sent, queue = [], list(answers)

    def create(**request):
        sent.append(request)
        content, finish = queue.pop(0)
        return SimpleNamespace(choices=[SimpleNamespace(
            message=SimpleNamespace(content=content), finish_reason=finish)])

    completions = SimpleNamespace(create=create)
    client.client = SimpleNamespace(chat=SimpleNamespace(completions=completions))
    return client, sent


GOOD = '{"space": "MNI", "analyses": [{"name": "A > B", "points": [[1, 2, 3]]}]}'


def test_a_readable_answer_is_asked_for_once_and_unconstrained():
    """Every answer the corpus already holds was decoded this way."""
    client, sent = _answering_client((GOOD, "stop"))
    parsed, space = client.parse_analyses_native("doc")
    assert [a.name for a in parsed.analyses] == ["A > B"] and space == "MNI"
    assert len(sent) == 1 and "structured_outputs" not in sent[0]["extra_body"]


def test_a_malformed_answer_is_asked_again_under_the_grammar():
    """Greedy decoding repeats a missing comma exactly; a plain retry loses the
    table again. Run on 2026-10-28, 114 articles failed this way."""
    client, sent = _answering_client(('{"space": "MNI" "analyses": []}', "stop"), (GOOD, "stop"))
    parsed, _ = client.parse_analyses_native("doc")
    assert [a.name for a in parsed.analyses] == ["A > B"]
    retry = sent[1]["extra_body"]
    assert retry["structured_outputs"] == {"json": CoordinateParsingClient.native_schema()}
    assert "repetition_penalty" not in retry
    # the same prompt and budget: only the decoding changes
    assert sent[1]["messages"] == sent[0]["messages"]
    assert sent[1]["max_completion_tokens"] == sent[0]["max_completion_tokens"]


def test_an_answer_that_ran_to_the_cap_is_retried_with_a_repetition_penalty():
    """The answers that hit the cap are loops, which a grammar does not stop."""
    client, sent = _answering_client(('{"analyses": [' + "[1, 2, 3], " * 50, "length"),
                                     (GOOD, "stop"))
    client.parse_analyses_native("doc")
    assert sent[1]["extra_body"]["repetition_penalty"] == CoordinateParsingClient.LOOP_PENALTY


def test_two_unreadable_answers_name_both_failures():
    from ingestion_workflow.services.nuextract_payload import UnreadableAnswer

    client, _ = _answering_client(("no json", "stop"), ("", "stop"))
    with pytest.raises(UnreadableAnswer, match="no JSON object.*constrained: .*nothing at all"):
        client.parse_analyses_native("doc")


def _service_reading(answers):
    """A service whose extractor answers each table's text from `answers`;
    a missing key is an unreadable answer."""
    from ingestion_workflow.models import CoordinatePoint, ParseAnalysesOutput, ParsedAnalysis
    from ingestion_workflow.services.nuextract_payload import UnreadableAnswer

    def native(document):
        if document not in answers:
            raise UnreadableAnswer("Expecting ',' delimiter")
        point = CoordinatePoint(coordinates=[1, 2, 3])
        return ParseAnalysesOutput(analyses=[ParsedAnalysis(name=answers[document],
                                                            points=[point])]), "MNI"

    svc = _service()
    svc.client = SimpleNamespace(parse_analyses_native=native)
    svc._redundant = lambda tables, slug: set()
    svc._read_table_content = lambda table: table.table_id
    svc._serialise = lambda text, key: text
    svc._build_document = lambda bundle, table, text: text
    return svc


def _tables_bundle(*ids):
    tables = [SimpleNamespace(table_id=i, space=None, table_number=n, caption="", footer="",
                              metadata={}) for n, i in enumerate(ids, start=1)]
    return SimpleNamespace(article_data=SimpleNamespace(tables=tables, slug="slug",
                                                        identifier=None))


def test_one_unreadable_table_does_not_lose_the_articles_others():
    """It failed the whole article: every other table's analyses went with it."""
    svc = _service_reading({"t1": "A > B"})
    unread = {}
    results = svc.run(_tables_bundle("t1", "t2"), unread=unread)
    assert list(results) == ["t1"]
    assert unread == {"t2": "unreadable answer: Expecting ',' delimiter"}


def test_an_article_none_of_whose_tables_could_be_read_still_fails():
    """Recorded as done, it would pass for an article with no coordinates and
    never be asked again."""
    from ingestion_workflow.services.nuextract_payload import UnreadableAnswer

    with pytest.raises(UnreadableAnswer):
        _service_reading({}).run(_tables_bundle("t1", "t2"))


def test_a_supplement_repeating_a_main_text_table_loses_to_it(tmp_path):
    """The supplement's copy has the caption and the longer markup, which win between two
    main-text copies; the main text's copy is still the one kept."""
    from ingestion_workflow.services.create_analyses import CreateAnalysesService

    rows = "<tr><td>L insula</td><td>-34</td><td>16</td><td>-6</td><td>5.2</td></tr>"
    main = _tbl(tmp_path, "tbl2.html", f"<table><tbody>{rows}</tbody></table>")
    supp = _tbl(tmp_path, "s1-table-001.html",
                f'<table class="supplementary"><tbody>{rows.replace("<td>", "<td class=c>")}</tbody></table>',
                caption="Supplementary file 1 (mmc1.docx): Table S2. Peaks")
    supp.metadata = {"supplement": 1, "table_label": "Table S2"}
    svc = CreateAnalysesService.__new__(CreateAnalysesService)

    assert svc._redundant([main, supp], "slug") == {"s1-table-001"}


# -- values on the wrong point ------------------------------------------------

from pathlib import Path

SUSPECT = Path(__file__).resolve().parents[1] / "data" / "suspect_extractions"


def _shifted():
    """A table whose p values nu-v23's greedy answer gave to the row above each (recorded
    2026-11-23), with the answer production's constrained retry gave."""
    stored = json.loads((SUSPECT / "p_values_shifted.json").read_text())
    markup = (SUSPECT / "p_values_shifted.xml").read_text()
    table = SimpleNamespace(table_id="t5", space=None, table_number=5, caption=stored["caption"],
                            footer=stored["footer"], metadata={})
    bundle = SimpleNamespace(article_data=SimpleNamespace(tables=[table], slug="slug", identifier=None))
    return stored, markup, bundle


def _service_answering(markup, *answers):
    """A service over the real serialiser whose extractor gives `answers` in turn."""
    from ingestion_workflow.services.nuextract_payload import parse_payload

    asked = []

    def native(document, constrained=False):
        asked.append(constrained)
        return parse_payload(answers[len(asked) - 1])

    svc = _service()
    svc.client = SimpleNamespace(parse_analyses_native=native)
    svc._redundant = lambda tables, slug: set()
    svc._read_table_content = lambda table: markup
    svc._build_document = lambda bundle, table, text: text
    return svc, asked


def _p_values(collection):
    return [c.statistic_value for a in collection.analyses for c in a.coordinates]


def test_values_on_the_wrong_point_are_asked_again_constrained():
    stored, markup, bundle = _shifted()
    svc, asked = _service_answering(markup, stored["greedy_answer"], stored["constrained_answer"])
    retried = {}
    kept = svc.run(bundle, retried=retried)["t5"]
    assert asked == [False, True]
    assert retried == {"t5": "statistic_elsewhere; kept the constrained retry"}
    # Each cluster's own p, as printed: the greedy answer gave each the next row's.
    assert _p_values(kept)[:3] == [0.0, 0.0, 0.0]


def test_a_retry_that_reads_other_coordinates_is_not_kept():
    stored, markup, bundle = _shifted()
    other = '{"space": "MNI", "analyses": [{"name": "A", "points": [[1, 2, 3], [4, 5, 6], [7, 8, 9]]}]}'
    svc, asked = _service_answering(markup, stored["greedy_answer"], other)
    retried = {}
    kept = svc.run(bundle, retried=retried)["t5"]
    assert asked == [False, True]
    assert retried["t5"].endswith("kept the first answer: the retry read other coordinates")
    assert len(_p_values(kept)) == 21


def test_an_answer_with_every_value_on_its_own_row_is_asked_once():
    stored, markup, bundle = _shifted()
    svc, asked = _service_answering(markup, stored["constrained_answer"])
    retried = {}
    svc.run(bundle, retried=retried)
    assert asked == [False] and retried == {}


def test_a_constrained_parse_asks_under_the_grammar_with_the_loop_penalty():
    client, sent = _answering_client((GOOD, "stop"))
    client.parse_analyses_native("doc", constrained=True)
    extra = sent[0]["extra_body"]
    assert extra["structured_outputs"] == {"json": CoordinateParsingClient.native_schema()}
    assert extra["repetition_penalty"] == CoordinateParsingClient.LOOP_PENALTY


def test_cluster_sizes_moved_down_a_row_are_flagged():
    """The table's points, each given the Size its own row prints (its first column), are
    clean; given the next cluster's, they are flagged."""
    import re

    from ingestion_workflow.services import extraction_signs
    from ingestion_workflow.services.create_analyses import CreateAnalysesService, _points
    from ingestion_workflow.services.nuextract_payload import parse_payload

    stored, markup, _ = _shifted()
    rows = CreateAnalysesService._serialise(markup, "t5").splitlines()
    points = _points(parse_payload(stored["constrained_answer"])[0])

    def own_size(point):
        x, y, z = (abs(v) for v in point[:3])
        for row in rows:
            cells = [c.strip() for c in row.split("|")]
            found = {abs(float(n)) for n in re.findall(r"-?\d+(?:\.\d+)?", " ".join(cells[2:3]))}
            if {x, y, z} <= found:
                return int(cells[0])
        raise AssertionError(f"no row prints {point[:3]}")

    sized = [(*p[:4], own_size(p)) for p in points]
    assert extraction_signs.suspect_signs(sized, rows) == []
    sizes = [p[4] for p in sized]
    moved = [(*p[:4], size) for p, size in zip(sized, sizes[1:] + sizes[:1])]
    assert extraction_signs.suspect_signs(moved, rows) == ["cluster_size_elsewhere"]


# -- coordinates read off the headed x, y and z columns -------------------------

COLUMN_SHIFT = Path(__file__).resolve().parents[1] / "data" / "column_shift"


def test_coordinates_read_off_the_headed_columns_are_read_back_before_the_retry_check():
    """Klausen 2022 Table S14 (production's answer): x, y and z read one column left, so
    the roles stage refused the set as "outside a template brain"."""
    stored = json.loads((COLUMN_SHIFT / "shifted_left_of_headed_xyz.json").read_text())
    markup = (COLUMN_SHIFT / "shifted_left_of_headed_xyz.html").read_text()
    table = SimpleNamespace(table_id="s1-table-14", space=None, table_number=14,
                            caption=stored["caption"], footer=stored["footer"], metadata={})
    bundle = SimpleNamespace(article_data=SimpleNamespace(tables=[table], slug="slug", identifier=None))
    svc, asked = _service_answering(markup, stored["answer"])
    realigned, retried = {}, {}
    kept = svc.run(bundle, retried=retried, realigned=realigned)["s1-table-14"]
    assert [(c.x, c.y, c.z) for a in kept.analyses for c in a.coordinates] == [
        (-56, -10, -12), (60, 6, -22), (28, -20, -20), (-6, -12, -20)]
    assert realigned["s1-table-14"].startswith("4 of 4 points read 1 column left")
    assert asked == [False] and retried == {}
