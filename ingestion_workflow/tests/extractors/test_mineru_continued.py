"""Supplement tables MinerU split at a page break, from the supplements production run (2026-11-16).

Each pair in `data/mineru_continued` is a table and the captionless piece that followed its rows in the
supplement, cut to a few rows. Before `continued` read repeated headers, sections and header-like data
rows, 3,759 of 6,333 such pieces stayed tables of their own (wiki PR-287-Table-Captions).
"""

from __future__ import annotations

from pathlib import Path

import pytest
from ingestion_workflow.extractors.mineru_convert import MineruTable, continued, table_text

DATA = Path(__file__).parents[1] / "data" / "mineru_continued"


def _pair(head: str, piece: str, caption: str = "") -> tuple[MineruTable, str]:
    return (MineruTable(caption=caption, footer="", html=(DATA / f"{head}.html").read_text(encoding="utf-8")),
            (DATA / f"{piece}.html").read_text(encoding="utf-8"))


def _lines(html: str) -> list[str]:
    return table_text(html).split("\n")


def test_a_header_printed_again_is_dropped():
    head, piece = _pair("3gei3324ey26-s2-table-010", "3gei3324ey26-s2-table-012")

    lines = _lines(continued(head, piece))
    assert lines.count("Region | X | Y | Z | Peak statistic | Cluster size") == 1
    assert "Lingual L | -29 | -52 | -5 | 7.019 | 111399" in lines


def test_a_header_printed_again_with_other_spacing_is_dropped():
    head, piece = _pair("33vum7mewlhv-s2-table-011", "33vum7mewlhv-s2-table-012")

    lines = _lines(continued(head, piece))
    assert lines[0] == "Region name | mcc (mm) | region size (mm3) | index | color index"
    assert not any(line.startswith("Region name") for line in lines[1:])
    assert lines[-1] == "S_Cingulate-2-R | 8, 14, 46 | 2736 | 230 | green"


def test_a_header_naming_another_section_is_kept_as_a_row():
    """The piece opens "Choice Period" where the table opened "Price Period X Condition": a section of the
    same table, its columns named the same."""
    head, piece = _pair("xlu4zbay76rb-s1-table-006", "xlu4zbay76rb-s1-table-007")

    lines = _lines(continued(head, piece))
    section = lines.index("Choice Period | Peak Z | R | A | S")
    assert lines[section - 1] == "L Posterior Cingulate | -5.12 | -8 | -53 | 16"
    assert lines[section + 1] == "R Superior Frontal Gyrus | 4.89 | 30 | 60 | -3"


def test_rows_with_no_bare_number_that_hold_the_columns_values_are_data():
    """No cell of the piece's rows is a bare number, so they read as a header; their coordinates sit in the
    table's coordinate column."""
    head, piece = _pair("6evb236a6emu-s1-table-005", "6evb236a6emu-s1-table-006")

    lines = _lines(continued(head, piece))
    assert lines[0] == "Channel | AAL | MNI coordinates (x, y, z) | Cluster"
    assert any(line.startswith("CCP4h-CCP6h | SPG (R) (39%)SMG (R) (28%) | 53, -36, 51") for line in lines)


def test_a_captioned_table_without_a_header_gives_the_piece_its_caption():
    head, piece = _pair("fabcwuvd6wpx-s1-table-023", "fabcwuvd6wpx-s1-table-024", caption="Negative contrast")

    lines = _lines(continued(head, piece))
    assert lines[-1] == "Olfactory cortex (R), Olfactory cortex (L) | 109 | 6 | 14 | -8"


def test_a_table_with_neither_header_nor_caption_gives_nothing():
    head, piece = _pair("fabcwuvd6wpx-s1-table-023", "fabcwuvd6wpx-s1-table-024")

    assert continued(head, piece) is None


@pytest.mark.parametrize("head, piece", [
    # the next block of a wide table: the same width and kinds, other column names
    ("xvbzpjkd7qjk-s1-table-002", "xvbzpjkd7qjk-s1-table-003"),
    # another table
    ("mxudbnwmfi4l-s1-table-2", "mxudbnwmfi4l-s1-table-003"),
    # MinerU dropped the piece's empty leading column: padding cannot tell where
    ("6pcqx7ldywgj-s1-table-005", "6pcqx7ldywgj-s1-table-006"),
])
def test_a_piece_with_its_own_header_or_another_width_is_left_alone(head, piece):
    assert continued(*_pair(head, piece, caption="Table S1.")) is None
