"""The sections an article's headings mark."""

from nspond_corpus.text.sections import sectionize


def test_markdown_headings_are_sections():
    text = "Title\n\n## Introduction\nx\n\n## Methods\n### Participants\ny\n\n## Results\nz\n"
    assert [label for _, _, label in sectionize(text)] == ["front", "intro", "methods", "results"]


def test_a_journal_with_no_methods_heading_still_has_methods():
    """Some journals open straight onto `## Participants`."""
    text = "## Introduction\nx\n## Participants\ny\n## Results\nz\n"
    assert [label for _, _, label in sectionize(text)] == ["intro", "methods", "results"]


def test_a_methods_like_subsection_inside_results_stays_results():
    text = "## Results\n### Task performance\nz\n## Discussion\nd\n"
    assert [label for _, _, label in sectionize(text)] == ["results", "discussion"]


def test_bare_line_headings_are_sections_when_there_is_no_markdown():
    """ACE and PDF text: a heading is a line of its own."""
    text = ("INTRODUCTION\nx\nMATERIALS AND METHODS\nParticipants\ny\n"
            "2. Results\nz\nREFERENCES\nr\n")
    assert [label for _, _, label in sectionize(text)] == [
        "intro", "methods", "results", "back"]


def test_text_with_no_headings_is_one_unknown_span():
    assert sectionize("just prose") == [(0, 10, "unknown")]
