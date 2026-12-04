"""Figure captions written after the text under "Figure legends", each with its span."""

from nspond_corpus.text.captions import append_legends, dedupe


def test_append_legends_leaves_the_text_before_them_unchanged():
    text, spans = append_legends("## Results\nBody.", [(["F1"], "Figure 1. A."), ([], "Figure 2. B.")])
    assert text.startswith("## Results\nBody.\n\n## Figure legends\n\n")
    assert [text[slice(*c["span"])] for c in spans] == ["Figure 1. A.", "Figure 2. B."]
    assert append_legends("Bare text.", [([], "Figure 1. A.")])[0] == "Bare text.\n\nFigure legends\n\nFigure 1. A."
    assert append_legends("Body.", []) == ("Body.", [])


def test_dedupe_keeps_one_entry_per_caption_with_every_figure_id():
    got = dedupe([("F1", "Same  caption."), ("F2", "Same caption."), ("F3", ""), (None, "Other.")])
    assert got == [(["F1", "F2"], "Same caption."), ([], "Other.")]
