#!/bin/bash
# stop.sh: stop the contrast agent's vLLM server (by its saved PID's process group) and log the GPUs free.
W=/data2/james/contrast-agent-20261205
P=$(cat "$W/logs/serve.pid" 2>/dev/null) || { echo "no pid file"; exit 0; }
kill -TERM -- -"$P" 2>/dev/null; sleep 20; kill -KILL -- -"$P" 2>/dev/null
echo "$(date '+%F %T') contrast agent ($W): stopped qwen38-27b-agent, GPU 0 1 2 3 free" >> ~/GPU_NOTES.md
rm -f "$W/logs/serve.pid"
