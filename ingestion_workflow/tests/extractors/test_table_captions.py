"""Captions read from the markup or text around a table, on excerpts of real pages and supplements.

Each `data/table_captions/ace/<name>.html` is 2,500 characters of a stored ACE page before one table, the
table cut to three rows, and 1,500 after; the json beside it names the article. Every one of these
tables reached nu-v23 with an empty caption."""

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from ingestion_workflow.extractors.ace_extractor import (
    _HTML_TABLE,
    _caption_and_footer,
    _fill_from_markup,
)
from ingestion_workflow.extractors.table_captions import caption_before, recovered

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


def test_the_rows_of_another_table_are_not_a_caption():
    """A table cut at a page break: the text before its rows is the previous table's last row."""
    text = ("Supplementary Table 7: Perspective effect in RIGHT caudate connectivity\n\n"
            "Postcentral Gyrus | L | -48 | -19 | 34 | 276 | 5.22 | 0.008\n\n"
            "Anterior Cingulate Gyrus | R | 6 | 44 | 16 | 2000 | 6.94 | <0.001\n")
    html = _rows(["Anterior Cingulate Gyrus", "R", "6", "44", "16", "2000", "6.94", "&lt;0.001"])
    assert caption_before(text, html) == ("", 4)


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
