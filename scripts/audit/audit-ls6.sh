#!/bin/bash
# Run ns-pond's audit stage on beast against Qwen4 served on LS6 (ls6-serve-qwen4.sbatch), as the 2026-12-08 nu-v24
# run's analyses-ls6.sh runs analyses: wait for a serving job's serving-<job>.txt, tunnel localhost:8460-8462 to its
# node's engines through beast's ls6 ssh master, and run the stage in-process. When the job ends the stage stops with
# ModelUnavailable and leaves the rest pending; this tunnels to the next serving job and runs again. Ends when a run
# finishes without stopping, then scancels the serving jobs.
#
# usage: audit-ls6.sh JOBS_FILE LS6_AUDIT_DIR LOG_PREFIX COMMAND...
#   JOBS_FILE      beast file listing the LS6 serving job ids (space separated)
#   LS6_AUDIT_DIR  the AUDIT_DIR the jobs were submitted with
#   LOG_PREFIX     COMMAND's output goes to LOG_PREFIX-<n>.log
#   COMMAND        the stage run, e.g. `ingest run -s audit --config config.yaml` under the run's environment; its
#                  config has audit_api_base: http://localhost:8460/v1,http://localhost:8461/v1,http://localhost:8462/v1
# LOCK=<path> takes that flock first (the production chain lock for a production run).
set -u
JOBS=$1 D=$2 LOG=$3; shift 3
say() { echo "$(date -Is) $*"; }
if [ -n "${LOCK:-}" ]; then exec 9>"$LOCK"; flock -w 43200 9 || { say "$LOCK busy"; exit 75; }; fi
n=0
while :; do
  J=$(cat "$JOBS"); srv=""
  until [ -n "$srv" ]; do
    srv=$(ssh -o BatchMode=yes ls6 "for j in $J; do squeue -h -j \$j -t R | grep -q . && [ -s $D/serving-\$j.txt ] && { echo \$j \$(cat $D/serving-\$j.txt); break; }; done" < /dev/null)
    if [ -z "$srv" ]; then
      ssh -o BatchMode=yes ls6 "squeue -h -j $(echo $J | tr ' ' ,)" < /dev/null | grep -q . || { say "no serving job left in queue"; exit 1; }
      sleep 120
    fi
  done
  set -- $srv "$@"; job=$1 node=$2; ports="$3 $4 $5"; shift 5
  fw=""; for p in $ports; do fw="$fw -L 127.0.0.1:$p:$node:$p"; done
  ssh -N -o BatchMode=yes -o ExitOnForwardFailure=yes $fw ls6 < /dev/null & T=$!
  up=0
  for i in $(seq 1 30); do
    up=0; for p in $ports; do curl -s -m 5 localhost:$p/v1/models | grep -q qwen4-audit && up=$((up+1)); done
    [ $up = 3 ] && break; sleep 5
  done
  if [ $up != 3 ]; then say "tunnel to $node (job $job) answers on $up of 3 ports"; kill $T; sleep 60; continue; fi
  n=$((n+1)); say "run $n against job $job on $node (tunnel pid $T)"
  "$@" > "$LOG-$n.log" 2>&1
  rc=$?; kill $T 2>/dev/null; wait $T 2>/dev/null
  if grep -aq "audit stopped" "$LOG-$n.log"; then
    say "run $n stopped (rc $rc): $(grep -a "audit stopped" "$LOG-$n.log" | tail -1 | cut -c1-200)"; sleep 60; continue
  fi
  say "run $n finished rc $rc"; break
done
ssh -o BatchMode=yes ls6 "scancel $J" < /dev/null; say "scancelled $J"; echo "AUDIT DONE"
