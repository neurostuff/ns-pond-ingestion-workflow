#!/bin/bash
# run_dossier.sh: after run_pool.sh has finished and freed the GPUs, Qwen3.8 reads the primary literature on the 8
# pilot tasks' contrasts and writes it down (notes, vocabulary, dossier), then checks links between tasks.
# James asked for this in the contrast-agent session, 2026-12-06.
set -u
W=/data2/james/contrast-agent-20261205; cd "$W"; unset VIRTUAL_ENV
exec 8>run_pool.lock; flock 8; exec 8>&-         # wait for run_pool.sh to finish
tail -1 logs/run_pool.log | grep -q "POOL DONE" || echo "run_pool did not finish cleanly; going on"
O=runs/dossier-pilot
T="hedtsk_stroop_color_word hedtsk_monetary_incentive_delay hedtsk_n_back hedtsk_go_no_go hedtsk_emotion_regulation hedtsk_old_new_recognition_memory tct_theory_of_mind hedtsk_stop_signal"
./serve.sh || exit 1
trap ./stop.sh EXIT
D="python3 -I src/dossier.py"
timeout 150m $D read $O $T
timeout 30m $D synthesize $O $T
timeout 60m $D connect $O
$D render $O
echo "DOSSIER DONE $(date +%T)"
