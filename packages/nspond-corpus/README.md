# nspond-corpus

The corpus layer of ns-pond: what it takes to build a literature corpus, apart from the
neuroimaging extraction that `ingestion_workflow` runs on it. The boundaries and the order the
rest moves in are in `docs/component-boundaries.md` at the repository root.

So far it holds an article's text structure:

- `nspond_corpus.text.sections`: `sectionize(text)` gives `(start, end, label)` spans from the
  text's headings; `sections(text, supplements)` gives them as study_schema `Section`s, and
  `section_at(spans, start_char)` the one holding a character.
- `nspond_corpus.text.offsets`: offset maps, so spans stored against a text move with its edits.
- `nspond_corpus.text.captions`: figure captions written after the text under "Figure legends",
  with each caption's span, and the digest the extract stage records.

Install it with the application from the repository root:
`pip install -e packages/nspond-corpus -e '.[test]'`.
