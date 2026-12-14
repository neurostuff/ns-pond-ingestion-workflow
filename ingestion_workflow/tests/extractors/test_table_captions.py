"""Captions read from the markup or text around a table, on excerpts of real pages and supplements.

Each `data/table_captions/ace/<name>.html` is 2,500 characters of a stored ACE page before one table, the
table cut to three rows, and 1,500 after; the json beside it names the article. Every one of these
tables reached nu-v23 with an empty caption."""

from pathlib import Path
from types import SimpleNamespace

import pytest
from ingestion_workflow.extractors.ace_extractor import (
    _HTML_TABLE,
    _caption_and_footer,
    _fill_from_markup,
)
from ingestion_workflow.extractors.table_captions import (
    CAPTION_START,
    LABEL,
    LABEL_LINE,
    LABEL_ONLY,
    PrintedText,
    caption_before,
    captions_from_text,
    label_parts,
    recovered,
    title_row,
)

DATA = Path(__file__).parents[1] / "data" / "table_captions"


def _page(name):
    page = (DATA / "ace" / f"{name}.html").read_text(encoding="utf-8")
    (table,) = _HTML_TABLE.finditer(page)
    return page, table


@pytest.mark.parametrize("name, caption", [
    # PMC appendix sub-tables: a <div class="caption"> under an "APPENDIX B." heading (PMC1679797).
    ("pmc_appendix_b", "(b) Generate Irregular-Read Irregular Present"),
    # Springer nests the label and the title in one caption block.
    ("springer_caption_number", "Table 2 Regions showing significant between-group fALFF differences"),
    # Wiley's caption is a <header>.
    ("wiley_header_caption",
     "Table 2. Results obtained during rested wakefulness (RW) (all trials included)"),
    # PNAS: the label in its own header, the title in a class-less <figcaption>.
    ("pnas_label_then_figcaption", "Table 1. Regional network seeds"),
    # PLOS: a label heading, the title in the paragraph after it.
    ("plos_label_then_paragraph", "Table 2 Node positions based on AAL atlas used in this study"),
    # Taylor & Francis: "<figcaption><span>Table 1</span>. title".
    ("tandf_figcaption_heading", "Table 1. Regional cerebral blood flow increases"),
])
def test_the_caption_is_read_whole_from_the_markup_before_the_table(name, caption):
    page, table = _page(name)
    found, _ = _caption_and_footer(page, table.start(), table.end(), table.group(0))
    assert found == caption


def test_a_figure_legend_before_a_table_is_not_its_caption():
    page, table = _page("figure_legend_before")
    found, _ = _caption_and_footer(page, table.start(), table.end(), table.group(0))
    assert not found.lower().startswith("fig")


def test_a_footnote_is_read_whole():
    """Springer's footnote is two paragraphs; stopping at the first closing tag kept the threshold
    and dropped the abbreviations."""
    page, table = _page("springer_caption_number")
    _, footer = _caption_and_footer(page, table.start(), table.end(), table.group(0))
    assert footer.startswith("T value corresponds to the maximum peak level difference")
    assert footer.endswith("Sup Superior, Temp Temporal")


def test_ace_tables_without_a_caption_take_the_one_their_markup_holds(tmp_path):
    """ACE returned PMC1679797's seven appendix tables with no caption and no footnote: nu-v23 then
    named an analysis after each row's region."""
    page, table = _page("pmc_appendix_a")
    raw = tmp_path / "1.html"
    raw.write_text(table.group(0), encoding="utf-8")
    kept = tmp_path / "2.html"
    kept.write_text("<table><tr><td>1</td><td>2</td><td>3</td></tr></table>", encoding="utf-8")
    tables = [SimpleNamespace(raw_content_path=raw, caption="", footer=""),
              SimpleNamespace(raw_content_path=kept, caption="ACE's own", footer="")]
    _fill_from_markup(page, tables)
    assert tables[0].caption.endswith("(a) Generate Regular-Read Regular Present")
    assert tables[0].footer.startswith("SFG = superior frontal gyrus")
    assert tables[1].caption == "ACE's own"


def _rows(*rows):
    return "<table>" + "".join(
        "<tr>" + "".join(f"<td>{c}</td>" for c in row) + "</tr>" for row in rows) + "</table>"


def test_a_caption_paragraph_before_a_tables_rows_is_its_caption():
    # MinerU's text of a supplementary PDF (hoidbabgvac6, 42003_2022_3147_MOESM2_ESM.pdf).
    text = ("Lingual Gyrus | R | 24 | -46 | -8 | 386 | 6.46 | <0.001\n\n"
            "Supplementary Table 8: Perspective effect in LEFT retrosplenial cortex connectivity\n\n"
            "Brain region | Side | MNI-coordinates (mm) | #voxels | T | Peak levelp_{FWE}\n"
            "X | Y | Z\n"
            "Allocentric > egocentric\n"
            "Precuneus | R | 3 | -61 | 28 | 306 | 6.09 | <0.001\n")
    html = _rows(["Brain region", "Side", "MNI-coordinates (mm)", "#voxels", "T", "Peak levelp_{FWE}"],
                 ["X", "Y", "Z"], ["Allocentric > egocentric"],
                 ["Precuneus", "R", "3", "-61", "28", "306", "6.09", "<0.001"])
    found, line = caption_before(text, html)
    assert found == "Supplementary Table 8: Perspective effect in LEFT retrosplenial cortex connectivity"
    assert line == 7  # its first data row


def test_a_caption_cut_by_margin_line_numbers_is_read_whole():
    """MinerU's text of a line-numbered supplement (k5votyjtrwmq, 1-s2.0-S1053811919304975-mmc1.pdf):
    each caption line is its own paragraph, opened by its margin number. nu-v24 named the
    122-point table "Supplementary file 1"."""
    text = ("58 Supplementary Tables\n\n"
            "59 Supplementary Table 1. Regions identified in the group whole-brain Presentation 1 >\n\n"
            "60 Presentation 3 contrast.\n\n"
            "Region label | x | y | z | z-stat\n"
            "R Middle Frontal Gyrus | 31 | 47 | 23 | -2.14\n"
            "R Lateral Orbitofrontal Cortex | 42 | 35 | -11 | -2.03\n")
    html = _rows(["Region label", "x", "y", "z", "z-stat"], ["R Middle Frontal Gyrus", "31", "47", "23", "-2.14"],
                 ["R Lateral Orbitofrontal Cortex", "42", "35", "-11", "-2.03"])
    found, line = caption_before(text, html)
    assert found == ("Supplementary Table 1. Regions identified in the group whole-brain "
                     "Presentation 1 > Presentation 3 contrast.")
    assert line == 7


@pytest.mark.parametrize("above", [
    # Numbered prose between the caption and the table: the caption is not the table's.
    "12 Supplementary Table 1. Demographics.\n\n13 We then entered each region into the model.\n\n",
    # Unnumbered paragraphs are never joined: only margin numbers mark a cut caption.
    "Supplementary Table 1. Regions identified in the contrast\n\nof novel and familiar items.\n\n",
    # Numbers that do not run on are not margin numbers.
    "12 Supplementary Table 1. Regions identified\n\n40 in the contrast.\n\n",
])
def test_paragraphs_before_a_caption_are_joined_only_as_one_numbered_run(above):
    text = above + "Region | x | y | z\nPrecuneus | 3 | -61 | 28\n"
    html = _rows(["Region", "x", "y", "z"], ["Precuneus", "3", "-61", "28"])
    assert caption_before(text, html)[0] == ""


def test_a_table_cut_at_a_page_break_continues_the_caption_above_the_rows_before_it():
    """The text before its rows is the previous piece's last row, as wide as its own."""
    text = ("Supplementary Table 7: Perspective effect in RIGHT caudate connectivity\n\n"
            "Postcentral Gyrus | L | -48 | -19 | 34 | 276 | 5.22 | 0.008\n\n"
            "Anterior Cingulate Gyrus | R | 6 | 44 | 16 | 2000 | 6.94 | <0.001\n")
    html = _rows(["Anterior Cingulate Gyrus", "R", "6", "44", "16", "2000", "6.94", "&lt;0.001"])
    assert caption_before(text, html) == (
        "Supplementary Table 7: Perspective effect in RIGHT caudate connectivity (continued)", 4)


def test_a_table_under_rows_of_another_width_is_a_table_of_its_own():
    text = ("Supplementary Table 7: Perspective effect in RIGHT caudate connectivity\n\n"
            "Postcentral Gyrus | L | -48 | -19 | 34 | 276 | 5.22 | 0.008\n\n"
            "Group | n\nHC | 31\n")
    assert caption_before(text, _rows(["Group", "n"], ["HC", "31"])) == ("", 5)


def test_a_table_in_a_run_takes_the_label_above_the_run_and_its_own_heading():
    # Docling's text of a Word supplement: one caption over a table per group.
    text = ("Table S2. Whole brain analyses for the reward outcome condition.\n\n"
            "Control Group:\n\n"
            "| Region | x | y | z |\n|---|---|---|---|\n| Insula | 30 | 20 | 4 |\n\n"
            "Patient Group:\n\n"
            "| Region | x | y | z |\n|---|---|---|---|\n| Caudate | 12 | 8 | 6 |\n")
    html = _rows(["Region", "x", "y", "z"], ["Caudate", "12", "8", "6"])
    assert caption_before(text, html)[0] == (
        "Table S2. Whole brain analyses for the reward outcome condition.: Patient Group:")


def test_rows_of_another_width_anywhere_in_the_run_stop_it():
    """Same-width rows just above, then a narrower table: the label above that is not this one's."""
    text = ("Table S1. Demographics\n\n"
            "Group | n\nHC | 31\n\n"
            "Insula | 30 | 20 | 4\n\n"
            "Caudate | 12 | 8 | 6\n")
    assert caption_before(text, _rows(["Caudate", "12", "8", "6"]))[0] == ""


@pytest.mark.parametrize("note", [
    "Note: values are peak t", "* p < 0.05 FWE", "a Corrected for age",
    # Notes printed between the pieces of a table in the reprocess catalog (fpc4i6gtzfyb, wgsm3cf4vu3s,
    # yuh3njiwpdjr, lndh2mop7cpy, traeikh5buwj):
    "MNI (Montreal Neurological Institute), SDM-z (Signed Differential Mapping z-score)",
    "p<.05 FWE-corrected at the cluster level", "p<.05 FWE-corrected at the cluster-level",
    "#single streamlines only, care is taken in interpretation",
    "TR, repetition time; TE, echo time; TI, inversion time; FOV, field of view", "Y=Yes; N=No; U=Unclear"])
def test_a_note_above_a_table_stops_the_run(note):
    text = ("Table S2. Whole brain analyses\n\n"
            "| Region | x | y | z |\n|---|---|---|---|\n| Insula | 30 | 20 | 4 |\n\n"
            f"{note}\n\n"
            "| Region | x | y | z |\n|---|---|---|---|\n| Caudate | 12 | 8 | 6 |\n")
    assert caption_before(text, _rows(["Region", "x", "y", "z"], ["Caudate", "12", "8", "6"]))[0] == ""


@pytest.mark.parametrize("heading", [
    "Y = Default Mode Network Within-Network RSFC", "CI, confidence interval",
    # fgfarpwd5kem: a title listing measures.
    "Categories, Sensitivity, Specificity, Accuracy, PPV, NPV of the Four PET images"])
def test_one_abbreviation_is_a_heading_not_a_note(heading):
    # jwox6amdaeh3: each piece of a regression table headed by its outcome.
    text = ("Table S7. Regression models\n\n"
            "| Predictor | B | p |\n|---|---|---|\n| Age | 0.1 | 0.2 |\n\n"
            f"{heading}\n\n"
            "| Predictor | B | p |\n|---|---|---|\n| Group | 0.3 | 0.04 |\n")
    assert caption_before(text, _rows(["Predictor", "B", "p"], ["Group", "0.3", "0.04"]))[0] == (
        f"Table S7. Regression models: {heading}")


@pytest.mark.parametrize("furniture", [
    "Continued on next page", "(continued on next page)", "(Continued)", "001", "557\n\n559\n\n561"])
def test_page_furniture_between_pieces_of_a_table_is_passed_over(furniture):
    # aag47yq7w35y's "001", z2xg27gcskpw's "(continued on next page)" and others in the reprocess catalog.
    text = ("Supplementary Table 2. Electrode localization\n\n"
            "| Electrode | x | y | z |\n|---|---|---|---|\n| LA1 | -30 | 20 | 4 |\n\n"
            f"{furniture}\n\n"
            "| Electrode | x | y | z |\n|---|---|---|---|\n| LA2 | -32 | 18 | 6 |\n")
    assert caption_before(text, _rows(["Electrode", "x", "y", "z"], ["LA2", "-32", "18", "6"]))[0] == (
        "Supplementary Table 2. Electrode localization (continued)")


@pytest.mark.parametrize("heading", [
    "Means, standard deviations, and correlations with confidence intervals", "# of Years in Practice"])
def test_a_heading_with_a_comma_or_hash_is_not_a_note(heading):
    # Titles printed under a bare label in the reprocess catalog.
    text = f"Table 3\n\n{heading}\n\n| Measure | M | SD |\n|---|---|---|\n| Age | 41 | 9 |\n"
    assert caption_before(text, _rows(["Measure", "M", "SD"], ["Age", "41", "9"]))[0] == f"Table 3: {heading}"


def test_a_tables_heading_under_the_note_of_the_table_above_keeps_the_run_label():
    # fpc4i6gtzfyb (MinerU): each table's heading is printed under the footnote of the table above.
    text = ("Supplementary Table 4: Omnibus results for text coordinates and maps combined- main peaks\n\n"
            "- a) Anticipation win-vs-neutral maps/text activation main peaks\n\n"
            "| Peak MNI coordinate | SDM-z | P |\n|---|---|---|\n| 10,8,-6 | 5.1 | 0.001 |\n\n"
            "MNI (Montreal Neurological Institute), SDM-z (Signed Differential Mapping z-score)\n\n"
            "- b) Anticipation win-vs-neutral maps/text deactivation main peaks\n\n"
            "| Peak MNI coordinate | SDM-z | P |\n|---|---|---|\n| -4,50,2 | -3.2 | 0.002 |\n")
    html = _rows(["Peak MNI coordinate", "SDM-z", "P"], ["-4,50,2", "-3.2", "0.002"])
    assert caption_before(text, html)[0] == (
        "Supplementary Table 4: Omnibus results for text coordinates and maps combined- main peaks: "
        "- b) Anticipation win-vs-neutral maps/text deactivation main peaks")


def test_a_piece_after_a_continued_marker_continues_the_caption_above_its_repeated_header():
    # 3lsldk5kjite (MinerU): the second piece repeats the header, so its rows count as its own.
    text = ("SUPPLEMENTAL TABLE 1 - Brain regions activated during VOL, CONV and WPHF protocols\n\n"
            "Protocols | Regions | Side | x | y | z\nVOL>REST | Posterior cerebellum | R | 38 | -68 | -32\n\n"
            "(continued on next page)\n\n"
            "Protocols | Regions | Side | x | y | z\nCONV>REST | Precentral gyrus | L | -36 | -22 | 60\n")
    html = _rows(["Protocols", "Regions", "Side", "x", "y", "z"],
                 ["CONV>REST", "Precentral gyrus", "L", "-36", "-22", "60"])
    assert caption_before(text, html)[0] == (
        "SUPPLEMENTAL TABLE 1 - Brain regions activated during VOL, CONV and WPHF protocols (continued)")


def test_a_tables_own_note_under_its_label_is_passed_over():
    # ry3viz7bh337 (MinerU): the label, its abbreviation note, then the table.
    text = ("Table S1. Anatomical locations and MNI coordinates of the peak activations\n\n"
            "Hem = Hemisphere (L = left, R = right); BA = Brodmann area\n\n"
            "| Region | Hem | BA | x | y | z |\n|---|---|---|---|---|---|\n| Insula | L | 13 | -30 | 20 | 4 |\n")
    html = _rows(["Region", "Hem", "BA", "x", "y", "z"], ["Insula", "L", "13", "-30", "20", "4"])
    assert caption_before(text, html)[0] == (
        "Table S1. Anatomical locations and MNI coordinates of the peak activations")


def test_a_heading_naming_an_abbreviation_is_not_a_note():
    # omompxzkywhh: "Regions and MNI (Montreal Neurological Institute) coordinates of ROIs" over its table.
    text = ("Table S2. Seeds\n\n| Region | x | y | z |\n|---|---|---|---|\n| Insula | 30 | 20 | 4 |\n\n"
            "Regions and MNI (Montreal Neurological Institute) coordinates of ROIs\n\n"
            "| Region | x | y | z |\n|---|---|---|---|\n| Caudate | 12 | 8 | 6 |\n")
    assert caption_before(text, _rows(["Region", "x", "y", "z"], ["Caudate", "12", "8", "6"]))[0] == (
        "Table S2. Seeds: Regions and MNI (Montreal Neurological Institute) coordinates of ROIs")


def test_a_label_above_the_tables_own_header_rows_printed_apart_is_its_caption():
    # MinerU's text of srep33171-s1.pdf: header rows a paragraph apart from the body.
    text = ("Supplementary Table S2.\n\n"
            "Brain Region | Coordinates (mm) | t | Cluster (voxels)\nx | y | z\n\n"
            "L SMA | -6 | 6 | 62 | 6.00 | 2016\n")
    html = _rows(["Brain Region", "Coordinates (mm)", "t", "Cluster (voxels)"], ["x", "y", "z"],
                 ["L SMA", "-6", "6", "62", "6.00", "2016"])
    assert caption_before(text, html)[0] == "Supplementary Table S2."


@pytest.mark.parametrize("paragraph, caption", [
    ("Supplementary Table 8 | Cortical clusters in the association analysis",
     "Supplementary Table 8 | Cortical clusters in the association analysis"),
    ("Table S7. Brain correlates of negative stimuli Size (mm3) | MNI coordinates | ALE value",
     "Table S7. Brain correlates of negative stimuli Size (mm3)"),
    ("Supplement Table 2. Significant Whole Brain Activations",
     "Supplement Table 2. Significant Whole Brain Activations"),
    ("SI-Table 1. The activation clusters", "SI-Table 1. The activation clusters"),
    ("| Supplementary Table 8. Misclassification rates", "Supplementary Table 8. Misclassification rates"),
    ("Table 2.1. Transition matrix for two categorical variables ............26", ""),
])
def test_label_forms_a_caption_opens_with(paragraph, caption):
    text = paragraph + "\n\n| Region | x | y | z |\n|---|---|---|---|\n| Insula | 30 | 20 | 4 |\n"
    assert caption_before(text, _rows(["Region", "x", "y", "z"], ["Insula", "30", "20", "4"]))[0] == caption


def test_a_caption_printed_as_the_tables_first_row_is_taken():
    html = _rows(["Supplementary Table 3. Regions associated with APOA1"],
                 ["Region", "x", "y", "z"], ["Insula", "30", "20", "4"])
    assert captions_from_text("", [("", lambda: html)]) == ["Supplementary Table 3. Regions associated with APOA1"]
    assert title_row(_rows(["Region"], ["Insula", "30"])) == ""


def test_prose_before_a_table_is_not_a_caption():
    text = "We found the expected atrophy patterns.\n\n| a | b |\n|---|---|\n| 1 | 2 |\n"
    assert caption_before(text, _rows(["a", "b"], ["1", "2"])) == ("", 4)


def test_a_word_caption_cut_to_its_label_takes_the_paragraph_that_holds_it_whole():
    # Docling's text of a Word supplement (41398_2022_2187_MOESM1_ESM.docx), Markdown rows.
    text = ("Supplementary Table 4.Social anxiety symptom severity as a function of serotonin (SERT) "
            "and dopamine transporter (DAT) binding potential\n\n"
            "|  Region  |   x |   y |   z |\n|----------|-----|-----|-----|\n|  NAcc  |  12 |  8 | -6 |\n")
    found, _ = caption_before(text, _rows(["Region", "x", "y", "z"], ["NAcc", "12", "8", "-6"]))
    assert recovered("Supplementary Table 4.", found).startswith("Supplementary Table 4.Social anxiety")
    assert recovered("Table S4.", found) == "Table S4."  # another label: not this table's caption
    assert recovered("", found) == found
    assert recovered("", found, others=[found]) == ""  # an earlier table already took it
    assert recovered("A real caption", found) == "A real caption"


def test_a_caption_labelled_st_is_taken_from_the_text():
    # Docling's text of dtmaqepuixep's Word supplement (1-s2.0-S0304394023000113-mmc1.docx), read before
    # its Word captions knew "Table ST4".
    text = ("| Superior temporal R | HSTA      | MSTA      | 0.002 | 0.953     | -0.087  | 0.092   |\n\n"
            "Table ST4 Significant difference of gray matter volume between three groups\n\n"
            "| Brain region (AAL)  | Peak MNI Coordinates   | Peak MNI Coordinates   | Peak t value   |\n"
            "|---------------------|------------------------|------------------------|----------------|\n"
            "| Cerebelum_Crus1 R   | 54                     | -66                    | 73.3           |\n")
    html = _rows(["Brain region (AAL)", "Peak MNI Coordinates", "Peak MNI Coordinates", "Peak t value"],
                 ["Cerebelum_Crus1 R", "54", "-66", "73.3"])
    found, _ = caption_before(text, html)
    assert found == "Table ST4 Significant difference of gray matter volume between three groups"
    assert recovered("", found) == found
    assert caption_before("Table states the peaks.\n\n" + text.split("\n\n", 2)[2], html)[0] == ""



@pytest.mark.parametrize("text, prefix, number, suffix", [
    ("Table 3. Peaks of the group difference", None, "3", ""),
    ("Table S3. Peaks", "S", "3", ""),
    ("table s2: Correlations", "s", "2", ""),
    ("Table ST4 Significant difference of gray matter volume", "ST", "4", ""),
    ("Table SM1. Demographics", "SM", "1", ""),
    ("Table SI 2. Passwords of the keypad modules", "SI", "2", ""),
    ("Supplementary Table 1. MNI coordinates", None, "1", ""),
    ("Supplemental Table S9A: Regions", "S", "9", "A"),
    ("Suppl. Table 4 Results", None, "4", ""),
    ("Additional Table S1", "S", "1", ""),
    ("Online Table 2: Clusters", None, "2", ""),
    ("eTable 4c. Patterns of right amygdala connectivity", None, "4", "c"),
    ("Table IV: Regions", None, "IV", ""),
    ("TABLE SIII. Peaks", "S", "III", ""),
    ("Table 2b Meta regression", None, "2", "b"),
    ("Supplementary Table ii: Optimal cut-off value", None, "ii", ""),
    ("Table S.3: Approximate memory usage", "S.", "3", ""),
    ("Supporting Table S1. Characteristics", "S", "1", ""),
    ("SI Table 5: Age-adjusted associations", None, "5", ""),
    # Hyphenated forms printed in supplements: zx3CGvuAe7De, etFxTrjhQeP7, 3GYcFUkRa88D, 6WGk3wgpezrE.
    ("E-Table 2.Results from whole brain parametric analyses", None, "2", ""),
    ("e-Table 1: Clusters within the Left Fronto-Parietal Network", None, "1", ""),
    ("S-Table 1. Mean ratings from the pilot rating studies", None, "1", ""),
    ("Sup-Table 2.: Brain regions with significant classification accuracy", None, "2", ""),
])
def test_every_label_form_is_one_label(text, prefix, number, suffix):
    match = LABEL_LINE.match(text)
    assert match and (match["prefix"], match["number"], match["suffix"]) == (prefix, number, suffix)
    assert CAPTION_START.match(text)


@pytest.mark.parametrize("text, parts", [
    ("S1 Table. Mean Neuropsychological Test Scores", ("Table", "S", "1")),
    ("S1 Table 3：Quality assessment of randomized controlled trials", ("Table", "S", "1")),
])
def test_plos_labels_put_the_number_first(text, parts):
    match = LABEL_LINE.match(text)
    assert match and label_parts(match) == parts
    assert CAPTION_START.match(text)


@pytest.mark.parametrize("text", [
    "Table states the peaks of each cluster.",
    "TABLE STATES 2",
    "Table Stimuli 2",
    "Table civil",
    "Datatable 3 lists the runs",
])
def test_a_word_after_table_is_no_label(text):
    assert not LABEL.search(text)


@pytest.mark.parametrize("text, word, lead", [
    ("E-Table 2.Results", "E-Table", None),
    ("S-Table 1. Mean ratings", "Table", "S"),
    ("Sup-Table 2.: Brain regions", "Table", "Sup"),
    ("SI-Table 1. The activation clusters", "Table", "SI"),
])
def test_a_hyphenated_label_is_a_supplements(text, word, lead):
    match = LABEL_LINE.match(text)
    assert (match["word"], match["lead"]) == (word, lead)


@pytest.mark.parametrize("text", ["MS-Table 2 lists the runs", "Online-Table 2"])
def test_a_hyphen_after_another_word_opens_no_caption(text):
    assert not CAPTION_START.match(text)


@pytest.mark.parametrize("text", [
    "Table S1 for more information.",
    "Table 2) found in the PLV comparison",
    "Table S3 shows the peaks",
])
def test_a_label_that_cites_a_table_does_not_open_a_caption(text):
    assert LABEL_LINE.match(text) and not CAPTION_START.match(text)


@pytest.mark.parametrize("text, alone", [
    ("Table S6", True), ("Supplementary Table 2.", True), ("TABLE ST1:", True), ("eTable 1", True),
    ("Table S6 Conjunction analysis", False), ("Table states", False),
])
def test_a_label_alone(text, alone):
    assert bool(LABEL_ONLY.fullmatch(text)) is alone


def test_a_later_piece_under_a_captioned_table_continues_its_caption():
    # ucbrbahzkdiq (MinerU): the first piece keeps its caption, the next repeats the header under a page number.
    from ingestion_workflow.extractors.table_captions import captions_from_text

    text = ("Table 3: The information of verbs used in zero pronoun MVPA analysis.\n\n"
            "Verb CN | Verb EN | Subject | Frequency\n想 | think | wo | 4305.12\n\n"
            "553\n\n"
            "Verb CN | Verb EN | Subject | Frequency\n开 | open | hua | 3310.35\n")
    first = _rows(["Verb CN", "Verb EN", "Subject", "Frequency"], ["想", "think", "wo", "4305.12"])
    second = _rows(["Verb CN", "Verb EN", "Subject", "Frequency"], ["开", "open", "hua", "3310.35"])
    caption = "Table 3: The information of verbs used in zero pronoun MVPA analysis."
    assert captions_from_text(text, [(caption, lambda: first), ("", lambda: second)]) == [
        caption, f"{caption} (continued)"]


def test_a_table_under_a_captioned_table_of_another_width_is_not_its_piece():
    # vdb2k3zcnqgk (MinerU): Table 2 under Table 1, its own label in its first row.
    from ingestion_workflow.extractors.table_captions import captions_from_text

    text = ("Table 1. MDE x,y,z for Elbow, Hand, Shoulder, and Wrist\n\n"
            "Joint | x | y | z\nElbow | 1.2 | 0.4 | 0.9\n\n"
            "Joint | Side | x | y | z\nNeck | L | 0.3 | 0.2 | 0.8\n")
    first = _rows(["Joint", "x", "y", "z"], ["Elbow", "1.2", "0.4", "0.9"])
    second = _rows(["Joint", "Side", "x", "y", "z"], ["Neck", "L", "0.3", "0.2", "0.8"])
    caption = "Table 1. MDE x,y,z for Elbow, Hand, Shoulder, and Wrist"
    assert captions_from_text(text, [(caption, lambda: first), ("", lambda: second)]) == [caption, ""]


def test_a_note_under_a_table_stops_the_next_tables_run():
    # ejsgcrg7q2qp (MinerU): Table 4's abbreviations, then Table 5 printing its caption as its first row.
    from ingestion_workflow.extractors.table_captions import captions_from_text

    caption = "Table 4. Results of Four Random Effects Meta-analyses"
    text = (f"{caption}\n\n| Study | SMD | CI |\n|---|---|---|\n| A | 0.1 | 0.2 |\n\n"
            "Abbreviations: CI=confidence interval, SMD=standardized mean difference\n\n"
            "| Table 5. Power Analysis for Single Studies |\n| Study | SMD | CI |\n| B | 0.3 | 0.4 |\n")
    first = _rows(["Study", "SMD", "CI"], ["A", "0.1", "0.2"])
    second = _rows(["Table 5. Power Analysis for Single Studies"], ["Study", "SMD", "CI"], ["B", "0.3", "0.4"])
    assert captions_from_text(text, [(caption, lambda: first), ("", lambda: second)]) == [
        caption, "Table 5. Power Analysis for Single Studies"]


# MinerU's text of uldbofhvkrkv's supplement (1-s2.0-S2451902226003101-mmc1.pdf): its coordinate tables
# are printed under a section heading and a title, with no "Table" label.
_ULDB_TITLED = ("^{1} ARI - Affective Reactivity Index, parent report; ^{2} L - left hemisphere\n\n"
                "Supplementary Section 10\n\n"
                "Summary of clusters showing a significant RPE modulated average BOLD activation across all "
                "participants and across pre- and post-frustration trials. ^{1}\n\n"
                "ROI overlap and location | Cluster size k | Coordinates (center of mass) | Peak x\n"
                "CM RL | CM AP | CM IS | Peak y | Peak z\n"
                "R occipital cortex, calcarine sulcus (area hOc1, 28.7%; hOo2, 26.8%); | 974 | -22.8 | 92.9 | 0.1\n")
_ULDB_TITLED_ROWS = (["ROI overlap and location", "Cluster size k", "Coordinates (center of mass)", "Peak x"],
                     ["CM RL", "CM AP", "CM IS", "Peak y", "Peak z"],
                     ["R occipital cortex, calcarine sulcus (area hOc1, 28.7%; hOo2, 26.8%);", "974", "-22.8",
                      "92.9", "0.1"])
_ULDB_PROSE = ("Supplementary Section 13\n\n"
               "Paired t-test of RPE-modulated activation differences between pre- and post-frustration trials\n\n"
               "The three clusters in which significant RPE-modulated activation differences emerged between pre- and "
               "post-frustration trials are shown in Supplementary Figure 5. The results indicate that, across all three "
               "clusters, the magnitude of the modulated BOLD signal was significantly smaller during post-frustration "
               "trials compared to pre-frustration trials.\n\n"
               "Cluster # | ROI Overlap and Location | Cluster size, k | CM RL\n"
               "1 | L inferior parietal lobule, 78.5%; L postcentral sulcus, 21.5% | 18 | 57.2\n")
_ULDB_PROSE_ROWS = (["Cluster #", "ROI Overlap and Location", "Cluster size, k", "CM RL"],
                    ["1", "L inferior parietal lobule, 78.5%; L postcentral sulcus, 21.5%", "18", "57.2"])


def test_a_flagged_table_takes_the_unlabelled_title_printed_over_it():
    html = _rows(*_ULDB_TITLED_ROWS)
    title = ("Summary of clusters showing a significant RPE modulated average BOLD activation across all "
             "participants and across pre- and post-frustration trials. ^{1}")
    assert captions_from_text(_ULDB_TITLED, [("", lambda: html)], bare_titles=[True]) == [title]
    assert captions_from_text(_ULDB_TITLED, [("", lambda: html)]) == [""]  # unflagged: no label, no caption


def test_prose_over_a_flagged_table_is_not_its_title():
    html = _rows(*_ULDB_PROSE_ROWS)
    assert captions_from_text(_ULDB_PROSE, [("", lambda: html)], bare_titles=[True]) == [""]


@pytest.mark.parametrize("above", [
    # Paragraphs printed over supplements' coordinate tables that a measured sample showed are not titles.
    "We found the expected atrophy patterns in both groups.",
    "Clusters are whole-brain FWE corrected at p < 0.05. Number of participants is 24 per group.",
    "FWE corrected, P<0.05",
    "PCC: posterior cingulate, RAI: right anterior insula, RAmy: right amygdala",
    "PPA = Primary Progressive Aphasia; PPA-G = Agrammatic Variant of PPA",
    "SI-Figure 1: Line-plots showing each participants DTI measures during wake and sleep",
    "Keywords: melancholic depression, resting-state, magnetic resonance imaging",
    "^{a} Regions reported at p < 0.05, using small-volume FWE voxel-level correction",
    "Supplementary Materials",
    "1 Supplementary 1 (S1)",
    "frequency. Video onset, average, and offset regressors parametrically modulated",
    "Side x y z R 33.71 2.23 0.91 L -31.48 -3.81 7.41",
])
def test_what_is_no_title_is_not_taken(above):
    text = f"{above}\n\n| Region | x | y | z |\n| Insula | 30 | 20 | 4 |\n"
    html = _rows(["Region", "x", "y", "z"], ["Insula", "30", "20", "4"])
    assert caption_before(text, html) == ("", 3)
    assert PrintedText(text).caption_before(html, bare_title=True) == ("", 3)
