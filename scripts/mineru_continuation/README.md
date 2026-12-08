# MinerU page-split supplement tables

Replays `mineru_convert.continued` over the MinerU supplement tables the 2026-11-16 production run stored, to
measure which page-split pieces join. Run on beast under `ns-pond-ro`, with the checkout under test on
`PYTHONPATH` (`/data2/james/mineru-continuation-20261204/src/py.sh`, `IW=<checkout>`). The pieces are PR #287's:
captionless tables whose text follows another table's rows (`supp_context.jsonl`, `captionless.jsonl`).

| script | does |
|---|---|
| `replay.py` | joins each MinerU supplement's tables in order and says, per piece, joined or the first refusing condition |
| `show.py` | prints a sample of one refusal group: the head's header, the rows before the break, the piece |
| `show_join.py` | prints pieces one replay joins and another did not, as joined |
| `coord_pieces.py` | counts pieces per group that hold a coordinate-like triple |
| `parity.py` | hashes each joined table; run under main and the branch and diff |
| `refresh_list.py` | the PDFs to read again, with page counts, and their articles for `--refresh` |
| `check_reread.py` | after the re-read: per PDF, tables before (backup catalog) and after, against the replay's joins |
