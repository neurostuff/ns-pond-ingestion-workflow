#!/bin/bash
# score.sh PRED.jsonl OUT.json: score agent predictions on the normalize-v2 gate with round 4's scorer.
# Paths are resolved before the cd; the scorer imports labels_lib from its own directory, so no -I.
G=/data2/james/normalize-v2-20261126/gate/score; R=/data2/james/sensory-renorm-20261119/out/round4
P=$(realpath "$1"); O=$(realpath -m "$2")
cd "$R" && PYTHONPATH="$R" python3 score_design.py "$G/rows_ft.jsonl" "$P" "$O" "$G/split.jsonl"
