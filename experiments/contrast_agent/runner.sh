#!/bin/bash
# runner.sh: run queued Qwen3.8 jobs one at a time on one vLLM server, then free the GPUs.
# Jobs are lines of queue/pending.txt: "<timeout minutes> <name> <command...>", run from the work dir; append at any
# time. Waits for run_pool.sh and run_dossier.sh to finish first. Yields at once if YIELD-GPUS exists (another session
# needs the GPUs): the running job is stopped, put back at the head of the queue, and the server stopped.
set -u
W=/data2/james/contrast-agent-20261205; cd "$W"; unset VIRTUAL_ENV
exec 9>runner.lock; flock -n 9 || { echo "runner already running"; exit 0; }
for l in run_pool.lock run_dossier.lock; do exec 8>"$l"; flock 8; exec 8>&-; done
serving=0
stop() { [ "$serving" = 1 ] && ./stop.sh; serving=0; }
trap stop EXIT
while true; do
  [ -e YIELD-GPUS ] && { echo "$(date +%T) YIELD-GPUS present: stopping"; exit 0; }
  job=$(python3 -I -c '
import sys, pathlib
p = pathlib.Path("queue/pending.txt"); lines = [l for l in p.read_text().splitlines() if l.strip()] if p.exists() else []
if lines: p.write_text("\n".join(lines[1:]) + ("\n" if lines[1:] else "")); print(lines[0])')
  [ -z "$job" ] && { echo "$(date +%T) queue empty"; exit 0; }
  read -r mins name cmd <<< "$job"
  if [ "$serving" = 0 ]; then ./serve.sh || { echo "$job" | cat - queue/pending.txt > queue/.p && mv queue/.p queue/pending.txt; exit 1; }; serving=1; fi
  echo "$(date +%T) start $name"
  setsid bash -c "timeout ${mins}m $cmd" > "logs/jobs/$name.log" 2>&1 &
  pid=$!
  while kill -0 $pid 2>/dev/null; do
    if [ -e YIELD-GPUS ]; then
      kill -TERM -- -$pid 2>/dev/null; sleep 5; kill -KILL -- -$pid 2>/dev/null
      { echo "$job"; cat queue/pending.txt 2>/dev/null; } > queue/.p && mv queue/.p queue/pending.txt
      echo "$(date +%T) yielded during $name (put back)"; exit 0
    fi
    sleep 30
  done
  wait $pid; rc=$?
  echo "$(date '+%F %T') rc=$rc $job" >> queue/done.txt
  echo "$(date +%T) done $name rc=$rc"
done
