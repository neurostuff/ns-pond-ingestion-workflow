#!/bin/bash
# run_gate.sh: wait for the auditor bake-off queue to end (V2 QUEUE DONE, next-v2.sh gone, no GPU process), then
# serve Qwen3.8 (serve.sh), run the gate with tools and without, score both, and stop the server.
# James approved this auto-start in the contrast-agent session, 2026-12-05.
set -u
W=/data2/james/contrast-agent-20261205; cd "$W"; unset VIRTUAL_ENV
Q=/data2/james/auditor-bakeoff-20261205/logs/bakeoff-v2.log
ready() { tail -1 "$Q" | grep -q 'V2 QUEUE DONE' && ! pgrep -f '[n]ext-v2.sh' >/dev/null \
          && ! nvidia-smi --query-compute-apps=pid --format=csv,noheader | grep -q .; }
echo "waiting for the bake-off queue $(date +%T)"
until ready; do sleep 60; done
echo "queue done $(date +%T)"
./serve.sh || exit 1
trap ./stop.sh EXIT
A="python3 -I src/agent.py runs/gate_packets.jsonl"
M="--model qwen38-27b-agent --url http://localhost:8460/v1"
timeout 30m $A runs/smoke-tools.jsonl $M --limit 3 --workers 3
grep -c '"finish": "submit' runs/smoke-tools.jsonl || { echo 'smoke test: no item submitted; stopping'; exit 1; }
timeout 150m $A runs/gate-tools.jsonl $M
./score.sh runs/gate-tools.jsonl runs/gate-tools.score.json
timeout 40m $A runs/gate-plain.jsonl $M --no-tools
./score.sh runs/gate-plain.jsonl runs/gate-plain.score.json
echo "GATE DONE $(date +%T)"
