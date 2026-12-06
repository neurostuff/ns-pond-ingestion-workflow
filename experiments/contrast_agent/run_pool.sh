#!/bin/bash
# run_pool.sh: serve Qwen3.8, build a standard contrast vocabulary for 8 pilot tasks, find construct claims per
# pooled contrast type, check inverse pairs that share a construct, then stop the server. James asked for this
# pilot in the contrast-agent session, 2026-12-05.
set -u
W=/data2/james/contrast-agent-20261205; cd "$W"; unset VIRTUAL_ENV
O=runs/pool-pilot
T="hedtsk_stroop_color_word hedtsk_monetary_incentive_delay hedtsk_n_back hedtsk_go_no_go hedtsk_emotion_regulation hedtsk_old_new_recognition_memory tct_theory_of_mind hedtsk_stop_signal"
./serve.sh || exit 1
trap ./stop.sh EXIT
P="python3 -I src/pool_agent.py"
timeout 40m $P vocab $O $T
$P apply $O $T
timeout 100m $P constructs $O $T
timeout 20m $P inverse $O $T
echo "POOL DONE $(date +%T)"
