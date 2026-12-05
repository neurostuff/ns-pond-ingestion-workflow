# Record regrouping of table coordinate sets

Scripts behind the 2026-12-04 investigation into how the 27B record model regroups the coordinate sets
nu-v23 extracts from tables, and whether those regroupings can be training data for the table model.
The findings are in `REPORT.md` in the beast work dir `/data2/james/record-regrouping-20261204/`.
Every script reads the production catalog `mode=ro`, and the beast runs went through `ns-pond-ro`.

| script | what |
|---|---|
| `census.py` | per paper: each parse coordinate set, the record analyses that own it, and the coordinates each record analysis's evidence quotes |
| `classify.py` | sorts regroupings into undersplit (one set, several record analyses) and oversplit (one record analysis, several sets) shapes |
| `packets.py` | judging packets for a stratified sample of cases |
| `check_judgements.py` | checks the judges' quotes against the packets and tallies the verdicts |
| `build_candidates.py` | rebuilds the table model's input and answer for each table and applies the record's fixes: one candidate row per table, in the nu-tables training format |
| `select_trusted.py` | keeps the rows whose every fix passes the trust rules |
| `valpackets.py` | blind A/B packets for validating the trusted rows |
| `score_validation.py` | unblinds and tallies the validation verdicts |
| `finalize.py` | the candidate set: trusted rows that are not v23 training rows or benchmark papers |
| `vs_train.py` | pair F1 of nu-v23 and of the correction against v23's own curated labels, for candidates that are v23 training rows (run in the work dir) |
| `vs_v24.py` | overlap and grouping agreement with the v24 build's rows and its to-fix list (run in the work dir; `dump` writes the conflicts) |
| `one_peak_tables.py` | tables read as one analysis per row (every set one point), their captions, and whether the record merged them |
| `caption_packets.py`, `score_captions.py` | judged sample of PR #287's recovered captions, and its tally |
| `caption_vs_jats.py`, `fetch_pmc_tables.py` | the attempted outside answer key for recovered ACE captions (pubget copy, PMC efetch); too few papers covered |
| `add_ntokens.py` | `n_tokens` as v23 counts it (document + target + measured template offset) |

On beast, `build_candidates.py` needs ns-pond and its dependencies on the path. It ran with the weekly
production checkout (`/data2/james/ns-pond-weekly/iw`, eb690735) through the work dir's `src/py.sh`.
