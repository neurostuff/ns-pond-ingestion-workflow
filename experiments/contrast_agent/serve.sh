#!/bin/bash
# serve.sh: Qwen3.8-27B INT4 for the contrast agent on GPUs 0-3 (TP 4), port 8460, 40k context, tool calls parsed.
# Logs to logs/serve.log; GPU use goes in ~/GPU_NOTES.md. Stop with stop.sh.
set -u
W=/data2/james/contrast-agent-20261205
cd "$W"
Q=/data2/james/auditor-bakeoff-20261205/logs/bakeoff-v2.log
tail -1 "$Q" | grep -q "V2 QUEUE DONE" || { echo "bake-off queue not done (no V2 QUEUE DONE in $Q)"; exit 1; }
pgrep -f "[n]ext-v2.sh" >/dev/null && { echo "next-v2.sh still running"; exit 1; }
if nvidia-smi --query-compute-apps=pid --format=csv,noheader | grep -q .; then
  echo "GPUs in use; not starting"; nvidia-smi --query-compute-apps=pid,used_memory --format=csv; exit 1
fi
echo "$(date '+%F %T') contrast agent ($W): serving qwen38-27b-agent (RedHatAI/Qwen3.8-27B-INT4) on port 8460, GPU 0 1 2 3" >> ~/GPU_NOTES.md
unset VIRTUAL_ENV
export PATH="$HOME/venvs/vllm/bin:$PATH"
CUDA_VISIBLE_DEVICES=0,1,2,3 setsid "$HOME/venvs/vllm/bin/vllm" serve RedHatAI/Qwen3.8-27B-INT4 \
  --served-model-name qwen38-27b-agent --port 8460 --tensor-parallel-size 4 --gpu-memory-utilization 0.90 \
  --max-num-seqs 4 --max-model-len 40960 --enable-prefix-caching --language-model-only \
  --reasoning-parser qwen3 --enable-auto-tool-choice --tool-call-parser qwen3_coder \
  > logs/serve.log 2>&1 < /dev/null &
echo $! > logs/serve.pid
for i in $(seq 1 120); do
  curl -sf http://localhost:8460/v1/models >/dev/null && { echo "ready $(date +%T)"; exit 0; }
  kill -0 "$(cat logs/serve.pid)" 2>/dev/null || { echo "server died"; tail -30 logs/serve.log; ./stop.sh; exit 1; }
  sleep 10
done
echo "not ready after 20 min"; ./stop.sh; exit 1
