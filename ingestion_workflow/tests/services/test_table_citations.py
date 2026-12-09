"""The sentences that cite each table, read from real articles.

- `data/table_citations/jats_PMC10955471/article.xml`: pubget's JATS of Comparison of local
  activation, functional connectivity, and structural connectivity in the N-back task,
  Frontiers in Neuroscience 2024, 10.3389/fnins.2024.1337976 (CC BY 4.0); neurostore base study
  epSfHUoi3aac, whose Right/Left/Bilateral banners the table extractor read as analyses. Its
  Tables 3-7 are one citation, "Tables 3 – 7", whose xrefs link only 3 and 7.
- `data/table_citations/elsevier_bt5bdd2cuex7/content.xml`: Elsevier's full-text XML of The role
  of the ventral intraparietal area (VIP/pVIP) in the perception of object-motion and
  self-motion, NeuroImage 2020, 10.1016/j.neuroimage.2020.116679 (CC BY 4.0, its
  `openaccessUserLicense`). Its text prints Table 1 inside the sentence that cites it.
- `data/test_html/The Journal of neuroscience/28073935.html`: the J Neurosci page ACE reads,
  whose ten links to its tables are `<a class="xref-table" href="#T2">Table 2</a>`.
- `data/links/pdf_PMC12862833/text.txt`: the PDF extractor's text (docling) of Ashby et al. 2025,
  Frontiers in Neuroscience 10.3389/fnins.2025.1661523 (CC BY 4.0): no markup, labels only.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from ingestion_workflow.extractors.elsevier_extractor import article_text_and_captions
from ingestion_workflow.extractors.pubget_extractor import article_text
from ingestion_workflow.models import DownloadedFile, DownloadResult, DownloadSource, FileType
from ingestion_workflow.models.ids import Identifier
from ingestion_workflow.services import table_citations as TC
from lxml import etree

DATA = Path(__file__).parents[1] / "data"
JATS = DATA / "table_citations" / "jats_PMC10955471" / "article.xml"
ELSEVIER = DATA / "table_citations" / "elsevier_bt5bdd2cuex7" / "content.xml"
ACE_PAGE = DATA / "test_html" / "The Journal of neuroscience" / "28073935.html"
PDF_TEXT = DATA / "links" / "pdf_PMC12862833" / "text.txt"


def _download(path: Path, source: str) -> DownloadResult:
    kind = FileType.HTML if source == "ace" else FileType.XML
    return DownloadResult(identifier=Identifier(pmid="1"), source=DownloadSource(source), success=True,
                          files=[DownloadedFile(file_path=path, file_type=kind, content_type="text/xml",
                                                source=DownloadSource(source))])


def _tables(ids, labelled=True):
    """Tables as pubget's and Elsevier's extractors keep them: the id, the label the markup
    prints (`table_label`) and the number read from it; ACE's (`labelled=False`) keep a number."""
    return [{"table_id": table_id, "caption": "", "table_number": n,
             "metadata": {"table_label": f"Table {n}"} if labelled else {}}
            for n, table_id in enumerate(ids, start=1)]


def _found_by(citation) -> set:
    return {x for m in citation["markers"] for x in m["found_by"]}


def _offsets_hold(text: str, found: dict) -> None:
    for table in found.values():
        for c in table["citations"]:
            assert text[c["start_char"]:c["end_char"]] == c["text"]
            for m in c["markers"]:
                assert c["start_char"] <= m["start_char"] <= m["end_char"] <= c["end_char"]


# -- JATS ------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def jats():
    text = article_text(etree.parse(str(JATS)), JATS.parent)
    tables = _tables([f"tab{n}" for n in range(1, 10)])
    found, notes = TC.find("pubget", _download(JATS, "pubget"), text, tables)
    return text, tables, found, notes


def test_jats_xrefs_place_each_citation_in_its_sentence(jats):
    text, _, found, notes = jats
    _offsets_hold(text, found)
    [c] = found["tab8"]["citations"]
    assert c["text"] == ("The areas of BOLD signal increase and decrease were the largest for the "
                         "3-back task ( Table 8 ).")
    assert _found_by(c) == {"xref", "label"}
    assert "links_not_in_text" not in notes


def test_a_range_s_xrefs_link_its_ends_and_its_label_names_every_table(jats):
    """"Tables 3 – 7" links tab3 and tab7; the label stands for 4, 5 and 6 as well."""
    text, _, found, _ = jats
    sentence = ("BOLD responses were observed in the bilateral MFG and bilateral SFG in all n-back "
                "tasks ( Figure 4  and  Tables 3 – 7 ).")
    for n in range(3, 8):
        [c] = found[f"tab{n}"]["citations"]
        assert c["text"] == sentence
        assert ("xref" in _found_by(c)) is (n in (3, 7))


def test_a_table_s_caption_footer_and_label_line_do_not_cite_it(jats):
    """The text prints each table as its caption, its footer and then "Table 3" alone on a line
    above its tab-separated rows: none of them is a citation."""
    _, _, found, _ = jats
    texts = [c["text"] for t in found.values() for c in t["citations"]]
    assert not any(t.startswith(("Table ", "K indicates", "The significant BOLD")) for t in texts)
    assert len(found["tab1"]["citations"]) == 2


def test_an_xref_finds_a_table_no_label_names(jats):
    """A table whose extractor read no number and no caption label is found by its id alone."""
    text, tables, _, _ = jats
    bare = [{**t, "table_number": None, "metadata": {}} if t["table_id"] == "tab9" else t
            for t in tables]
    found, _ = TC.find("pubget", _download(JATS, "pubget"), text, bare)
    assert found["tab9"]["label"] is None
    [c] = found["tab9"]["citations"]
    assert _found_by(c) == {"xref"} and "( Table 9 )" in c["text"]
    unlinked, _ = TC.find("pdf", None, text, bare)
    assert unlinked["tab9"]["citations"] == []


# -- Elsevier --------------------------------------------------------------------------


@pytest.fixture(scope="module")
def elsevier():
    text = article_text_and_captions(ELSEVIER.read_bytes())[0]
    found, notes = TC.find("elsevier", _download(ELSEVIER, "elsevier"), text,
                           _tables([f"tbl{n}" for n in range(1, 5)]))
    return text, found, notes


def test_elsevier_cross_refs_cite_every_table(elsevier):
    text, found, _ = elsevier
    _offsets_hold(text, found)
    assert {k: len(v["citations"]) for k, v in found.items()} == {"tbl1": 2, "tbl2": 4, "tbl3": 2,
                                                                 "tbl4": 1}
    assert all("xref" in _found_by(c) for t in found.values() for c in t["citations"])
    assert "The sizes of ROI from individual participants are given in Table 3." in [
        c["text"] for c in found["tbl3"]["citations"]]


def test_a_sentence_a_table_is_printed_inside_goes_on_after_it(elsevier):
    """"... Bremmer et al. (2001) . Table 1" ends a line, Table 1 is printed, and the sentence
    goes on after it: "provides a comparison of pVIP peak coordinates ..."."""
    text, found, _ = elsevier
    cut = next(c for c in found["tbl1"]["citations"] if c["text"] == "Table 1")
    assert cut["continued"]["text"].startswith("provides a comparison of pVIP peak coordinates")
    assert text[cut["continued"]["start_char"]:cut["continued"]["end_char"]] == cut["continued"]["text"]


# -- publisher HTML (ACE) --------------------------------------------------------------


@pytest.fixture(scope="module")
def ace_text(tmp_path_factory):
    from ingestion_workflow.extractors import ace_extractor as ace

    return ace.article_text_and_captions(ACE_PAGE.read_text(encoding="utf-8"), "28073935",
                                         tmp_path_factory.mktemp("ace")).text


def test_page_links_land_where_the_label_does(ace_text):
    """Each of the page's ten links to its tables (`href="#T2"`) is placed by its context on
    the "Table N" its sentence prints: the same marker the label finds."""
    tables = _tables([str(n) for n in range(1, 5)], labelled=False)
    found, notes = TC.find("ace", _download(ACE_PAGE, "ace"), ace_text, tables)
    _offsets_hold(ace_text, found)
    markers = [m for t in found.values() for c in t["citations"] for m in c["markers"]]
    assert len(markers) == 10 and all(m["found_by"] == ["label", "link"] for m in markers)
    assert {k: len(v["citations"]) for k, v in found.items()} == {"1": 2, "2": 4, "3": 1, "4": 2}
    assert "Conversely, our participants were young to middle-aged (range 24-54; Table 1)." in [
        c["text"] for c in found["1"]["citations"]]
    assert not notes


# -- PDF -------------------------------------------------------------------------------


def test_a_pdf_s_tables_are_found_by_their_labels():
    text = PDF_TEXT.read_text(encoding="utf-8")
    tables = [{"table_id": f"table-{n}", "caption": f"Table {n}. Results", "table_number": n,
               "metadata": {}} for n in (1, 2, 3)]
    found, _ = TC.find("pdf", None, text, tables)
    _offsets_hold(text, found)
    assert all(_found_by(c) == {"label"} for t in found.values() for c in t["citations"])
    assert any("(see Table 3)" in c["text"] for c in found["table-3"]["citations"])
    assert any("misinformation (Table 2)" in c["text"] for c in found["table-2"]["citations"])
    assert found["table-1"]["citations"]


# -- labels ----------------------------------------------------------------------------


@pytest.mark.parametrize("text, keys", [
    ("as shown in Table 2.", [(False, "2")]),
    ("Tables 1–3 list", [(False, "1"), (False, "2"), (False, "3")]),
    ("Tables 1, 2 and 4", [(False, "1"), (False, "2"), (False, "4")]),
    ("Table 2a and Figure 3", [(False, "2")]),
    ("Table IV", [(False, "4")]),
    ("Tab. 3", [(False, "3")]),
    ("Supplementary Table 3", [(True, "3")]),
    ("(Fig. 1A. and Supp. Table 1)", [(True, "1")]),
    ("Table S2-S4", [(True, "2"), (True, "3"), (True, "4")]),
    ("Tables S1–3", [(True, "1"), (True, "2"), (True, "3")]),
    ("Supplementary Tables I–III", [(True, "1"), (True, "2"), (True, "3")]),
    ("(Supporting Information, Table II)", [(True, "2")]),
    ("eTable 1", [(True, "1")]),
    ("S1 Table", [(True, "1")]),
    ("Table states", None),
    ("Tables IIa and IIb", [(False, "2")]),
    # a list goes on only in its own numerals, and a spaced hyphen after "Table" is no range
    ("in Table 3, i.e., the regions", [(False, "3")]),
    ("See Table 2 and I think", [(False, "2")]),
    ("Table 1, l. 4", [(False, "1")]),
    ("Table 2; 3 subjects were excluded", [(False, "2")]),
    ("Table 2 - 5 participants", [(False, "2")]),
    ("Tables 2 - 4", [(False, "2"), (False, "3"), (False, "4")]),
])
def test_mentions_name_their_tables(text, keys):
    found = TC.mentions(text)
    assert (found[0].keys if found else None) == keys


@pytest.mark.parametrize("table, key", [
    ({"caption": "TABLE III. Difference of functional connections"}, (False, "3")),
    ({"caption": "Regions", "metadata": {"label": "Table 3"}}, (False, "3")),
    ({"caption": "Regions", "table_number": 2}, (False, "2")),
    # the label pubget and Elsevier keep, which their number was read from
    ({"caption": "Regions", "table_number": 1, "metadata": {"table_label": "Table S1"}}, (True, "1")),
    ({"caption": "Regions", "table_number": None, "metadata": {"table_label": "Table II"}}, (False, "2")),
    ({"caption": "Regions", "table_number": 1, "metadata": {"table_label": "Table A1"}}, None),
    ({"caption": "Summary", "table_number": 5, "metadata": {"label": "Summary of ROI effects"}},
     (False, "5")),
    ({"caption": "Supplementary file 1 (a.docx): Table S4. Brain regions",
      "metadata": {"supplement": 1, "table_label": "Table S4"}}, (True, "4")),
    # the label supplements.table_label gave up on, read from the caption after its file
    ({"caption": "Supplementary file 1 (a.pdf): Supplementary table 2. Voxel clusters",
      "metadata": {"supplement": 1, "table_label": "Supplementary file 1, table #2"}}, (True, "2")),
    ({"caption": "Supplementary file 1 (Data (1).pdf): Supplementary table 2. Voxel clusters",
      "metadata": {"supplement": 1, "table_label": "Supplementary file 1, table #2"}}, (True, "2")),
    ({"caption": "Supplementary file 1 (a.pdf): Tables S8-S36: Average effects",
      "metadata": {"supplement": 1, "table_label": "Supplementary file 1, table #9"}}, None),
])
def test_how_the_paper_labels_a_table(table, key):
    assert TC.table_key({"table_id": "t", **table}) == key


def test_a_supplement_table_is_cited_from_the_main_text_only():
    """The supplement's own text, appended after the main text, prints its table; only the main
    text's citation counts."""
    main = "Seed regions came from earlier work (Supplementary Table 2).\n\n"
    text = main + "## Supplementary material\n\nTable S2. Seeds\n| a | b |\nSee Table S2 for seeds.\n"
    tables = [{"table_id": "s1-table-2", "caption": "Supplementary file 1 (x.pdf): Table S2. Seeds",
               "metadata": {"supplement": 1, "table_label": "Table S2"}},
              {"table_id": "t2", "caption": "Table 2. Regions", "table_number": 2, "metadata": {}}]
    found, _ = TC.find("pdf", None, text, tables, [{"span": [len(main), len(text)]}])
    [c] = found["s1-table-2"]["citations"]
    assert c["text"] == "Seed regions came from earlier work (Supplementary Table 2)."
    assert found["t2"]["citations"] == []


def test_a_caption_does_not_cite_its_table_and_a_sentence_that_opens_with_it_does():
    text = ("Table 2. Regions activated by the task\n| Region | x |\n\n"
            "Table 2 lists the regions whose connectivity with the amygdala seed differed.\n")
    found, _ = TC.find("pdf", None, text, _tables(["t1", "t2"]))
    assert [c["text"] for c in found["t2"]["citations"]] == [
        "Table 2 lists the regions whose connectivity with the amygdala seed differed."]


@pytest.mark.parametrize("row", ["| Amygdala (seed, Table 1) | 12 |", "Amygdala\tseed of Table 1\t12"])
def test_a_printed_table_row_does_not_cite(row):
    text = f"The seeds are listed in Table 1.\n\nTable 2. Regions\n{row}\n"
    found, _ = TC.find("pdf", None, text, _tables(["t1", "t2"]))
    assert [c["text"] for c in found["t1"]["citations"]] == ["The seeds are listed in Table 1."]


def test_a_label_alone_on_its_line_keeps_the_sentence_it_ends():
    """Elsevier's text can break the line before a cited table: "... are shown in\\nTable 1"."""
    text = ("The coordinates of voxels that differ between the groups are shown in\nTable 1\n"
            "The MNI coordinates of voxels\nRegion\tx\ty\tz\n\nThe rest follows.\n")
    found, _ = TC.find("pdf", None, text, _tables(["t1"]))
    # a label alone on its line is the table's own: only a link (below) says it is cited
    assert found["t1"]["citations"] == []
    found = TC.Found()
    start = text.index("Table 1")
    found.add(["t1"], start, start + 7, "xref")
    [c] = TC._payload(text, _tables(["t1"]), found)["t1"]["citations"]
    assert c["text"] == "Table 1"
    assert c["begun"]["text"] == "The coordinates of voxels that differ between the groups are shown in"


def test_a_page_s_furniture_linking_to_a_table_is_no_citation(tmp_path):
    page = tmp_path / "page.html"
    page.write_text('<html><body><p>Peaks are listed in <a href="#tbl2">Table 2</a>.</p>'
                    '<div id="tbl2"><a href="#tbl2">Open in viewer</a><table><tr><td>x</td></tr></table>'
                    '</div></body></html>', encoding="utf-8")
    text = "Peaks are listed in Table 2.\n\nOpen in viewer\n"
    found, _ = TC.find("ace", _download(page, "ace"), text, _tables(["1", "2"]))
    assert [c["text"] for c in found["2"]["citations"]] == ["Peaks are listed in Table 2."]
    assert [m["found_by"] for c in found["2"]["citations"] for m in c["markers"]] == [["label", "link"]]


def test_a_pdf_table_s_position_is_not_its_label():
    """The pdf extractor numbers its tables by position: a table whose caption has no label is
    none of the paper's numbered tables."""
    tables = [{"table_id": "table-1", "caption": "Demographics", "table_number": 1, "metadata": {}}]
    found, _ = TC.find("pdf", None, "Demographics are in Table 1.\n", tables)
    assert found["table-1"] == {"label": None, "citations": []}


def test_a_caption_with_a_lower_case_title_or_a_bar_does_not_cite_its_table():
    text = ("Table 1 fMRI results for the contrast.\n| a | b |\n\nTABLE 2 | Regions\n| a | b |\n\n"
            "The contrast is in Table 1 and the regions in Table 2.\n")
    tables = [{"table_id": f"t{n}", "caption": title, "table_number": n,
               "metadata": {"table_label": f"Table {n}"}}
              for n, title in ((1, "fMRI results for the contrast"), (2, "Regions"))]
    found, _ = TC.find("pubget", None, text, tables)
    for table in ("t1", "t2"):
        assert [c["text"] for c in found[table]["citations"]] == [
            "The contrast is in Table 1 and the regions in Table 2."]


def test_a_sentence_cut_by_a_table_does_not_go_on_into_its_rows():
    text = ("The regions are summarised in Table 2\nTable 2\nRegions.\n\nleft IFG\t-40\t20\t10\n"
            "right IFG\t40\t20\t10\n")
    found = TC.Found()
    start = text.index("Table 2")
    found.add(["t2"], start, start + 7, "xref")
    [c] = TC._payload(text, _tables(["t1", "t2"]), found)["t2"]["citations"]
    assert "continued" not in c


def test_a_page_link_names_only_the_tables_its_own_words_do(tmp_path):
    """"Tables <a>1</a> and <a>2</a>": each link marks its own table; "Supplementary Table
    <a>2</a>" is S2, not the main Table 2."""
    page = tmp_path / "page.html"
    page.write_text('<html><body><p>Peaks are in Tables <a href="#T1">1</a> and <a href="#T2">2</a>.</p>'
                    '<p>Seeds are in Supplementary Table <a href="#sup-tbl2">2</a>.</p>'
                    '</body></html>', encoding="utf-8")
    text = "Peaks are in Tables 1 and 2.\n\nSeeds are in Supplementary Table 2.\n"
    found, _ = TC.find("ace", _download(page, "ace"), text, _tables(["1", "2"], labelled=False))
    links = {k: [(text[m["start_char"]:m["end_char"]], c["text"]) for c in v["citations"]
                 for m in c["markers"] if "link" in m["found_by"]] for k, v in found.items()}
    assert links == {"1": [("1", "Peaks are in Tables 1 and 2.")],
                     "2": [("2", "Peaks are in Tables 1 and 2.")]}
