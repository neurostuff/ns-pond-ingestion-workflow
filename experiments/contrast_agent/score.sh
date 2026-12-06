#!/bin/bash
# score.sh PRED.jsonl OUT.json: score agent predictions on the normalize-v2 gate with round 4's scorer.
G=/data2/james/normalize-v2-20261126/gate/score; R=/data2/james/sensory-renorm-20261119/out/round4
cd $R && python3 -I score_design.py $G/rows_ft.jsonl "$(realpath $1)" "$(realpath -m $2)" $G/split.jsonl
