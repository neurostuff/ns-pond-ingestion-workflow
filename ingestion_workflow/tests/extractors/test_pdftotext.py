"""The pdftotext PDF engine: poppler's text layer, reflowed into one paragraph per line.

The reflow inputs are shaped like real pdftotext output from the construct atlas's sample
(2026-11-10): a two-column paper with words hyphenated across lines, a sentence cut by a page
break, and an accepted manuscript whose margin line numbers come out as their own lines
(pltjajlxytj2) or as line prefixes. A real PDF read end to end is in test_wiley_extractor.py.
"""

from __future__ import annotations

import shutil

import pytest
from ingestion_workflow.clients.model_server import ModelUnavailable
from ingestion_workflow.config import Settings
from ingestion_workflow.extractors import pdf_extractor
from ingestion_workflow.extractors.pdf_extractor import PdfExtractor, reflow_pdftotext
from ingestion_workflow.models import (
    DownloadedFile,
    DownloadResult,
    DownloadSource,
    FileType,
    Identifier,
)

needs_pdftotext = pytest.mark.skipif(
    shutil.which("pdftotext") is None, reason="pdftotext (poppler-utils) is not installed")


def test_lines_of_a_paragraph_join_and_hyphenated_words_rejoin():
    raw = "Response inhib-\nition was meas-\nured with the stop\nsignal task.\n\n2. Methods\n"
    assert reflow_pdftotext(raw) == (
        "Response inhibition was measured with the stop signal task.\n2. Methods\n")


def test_a_sentence_cut_by_a_page_break_continues():
    raw = "A baseline signal was acquired during the rest\n\x0cinterval between tasks.\n"
    assert reflow_pdftotext(raw) == (
        "A baseline signal was acquired during the rest interval between tasks.\n")


def test_a_finished_sentence_is_not_joined_to_the_next_paragraph():
    raw = "Each task lasted 30 s.\n\nparticipants then rested.\n"
    assert reflow_pdftotext(raw) == "Each task lasted 30 s.\nparticipants then rested.\n"


def test_margin_line_numbers_on_their_own_lines_are_dropped():
    raw = ("18\nNevertheless, the prevalence and factors influencing HT in acute\n19\n"
           "non-cardioembolic stroke remained less studied.\n20\n"
           "Additionally, previous studies were CT-based.\n")
    assert reflow_pdftotext(raw) == (
        "Nevertheless, the prevalence and factors influencing HT in acute non-cardioembolic "
        "stroke remained less studied. Additionally, previous studies were CT-based.\n")


def test_margin_line_numbers_leading_the_lines_are_dropped():
    raw = "241 that cerebral amyloid\n242 angiopathy can predispose\n243 to HT.\n"
    assert reflow_pdftotext(raw) == "that cerebral amyloid angiopathy can predispose to HT.\n"


def test_a_line_that_starts_with_a_number_is_kept_in_an_ordinary_paper():
    raw = "2 groups were scanned.\nTable 1 shows ages.\nWe tested 30 people.\n"
    assert reflow_pdftotext(raw) == (
        "2 groups were scanned. Table 1 shows ages. We tested 30 people.\n")


def _pdf_download(path) -> DownloadResult:
    return DownloadResult(
        identifier=Identifier(doi="10.1234/x"), source=DownloadSource.PDF, success=True,
        files=[DownloadedFile(file_path=path, file_type=FileType.PDF,
                              content_type="application/pdf", source=DownloadSource.PDF)])


def _extractor(tmp_path) -> PdfExtractor:
    return PdfExtractor(settings=Settings(
        cache_root=tmp_path / "cache", data_root=tmp_path / "data",
        pdf_cache_root=tmp_path / "pdfs", pdf_engines=["pdftotext"], pdf_extract_workers=1))


def test_the_stage_stops_when_pdftotext_is_not_installed(tmp_path, monkeypatch):
    """As for MinerU without a GPU: the PDFs stay pending rather than each failing."""
    monkeypatch.setattr(pdf_extractor.shutil, "which", lambda name: None)
    with pytest.raises(ModelUnavailable, match="pdftotext is not installed"):
        _extractor(tmp_path).extract([_pdf_download(tmp_path / "a.pdf")])


@needs_pdftotext
def test_a_pdf_pdftotext_cannot_read_is_handed_on_with_why(tmp_path):
    pdf = tmp_path / "a.pdf"
    pdf.write_bytes(b"%PDF-1.4\n%%EOF\n")

    (content,) = _extractor(tmp_path).extract([_pdf_download(pdf)])

    assert content.full_text_path is None
    assert content.error_message.startswith("pdftotext: pdftotext failed:")
