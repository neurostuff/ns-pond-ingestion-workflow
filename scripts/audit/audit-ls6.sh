#!/bin/bash
# Run ns-pond's audit stage on beast against Qwen4 served by several LS6 jobs at once (ls6-serve-qwen4.sbatch).
#
# Every minute it reads each job's state, time left and serving-<job>.txt ("node port port port") through beast's
# ls6 ssh master, and keeps one forward per engine on that master (`ssh -O forward` / `-O cancel`): job i of JOBS_FILE
# gets localhost ports PORT0+10i .. PORT0+10i+2. It writes SERVERS_FILE, one `<base url> <job end, unix seconds>` line
# per answering engine, leaving out a job with under MARGIN_MIN minutes left. The stage's config names that file
# (`audit_servers_file`), and the stage re-reads it, so a job that starts mid-run joins it and a job about to end
# gets no new request. The stage stops (ModelUnavailable, articles left pending) only when no engine is left; this
# then waits for the next job and runs again. Ends when a run finishes without stopping: forwards cancelled, jobs
# scancelled.
#
# usage: audit-ls6.sh JOBS_FILE LS6_AUDIT_DIR SERVERS_FILE LOG_PREFIX COMMAND...
#   JOBS_FILE      beast file listing the LS6 serving job ids (space or newline separated)
#   LS6_AUDIT_DIR  the AUDIT_DIR the jobs were submitted with
#   SERVERS_FILE   beast path the stage's config gives as audit_servers_file
#   LOG_PREFIX     COMMAND's output goes to LOG_PREFIX-<n>.log
#   COMMAND        the stage run, e.g. `ingest run -s audit --config config.yaml` under the run's environment
# LOCK=<path> takes that flock first (the production chain lock for a production run). PORT0 (28500) and MARGIN_MIN
# (15, as audit_stop_before_end_minutes) can be set.
# GUESTS=<file> adds engines another LS6 job serves with the same weights under another name (the contrast agent's
# qwen4-agent, 2026-12-09), one line each: `<job> <served name> <API key file on beast> <node file on LS6> <cap> <port>...`
# (cap: requests each stage process may have in flight there). They are forwarded from GUEST_PORT0 (28700),
# health-checked with their key and listed with their name, key file and cap;
# a guest job is never scancelled and does not keep the runner waiting.
set -u
JOBS=$1 D=$2 SERVERS=$3 LOG=$4; shift 4
PORT0=${PORT0:-28500} MARGIN=$(( ${MARGIN_MIN:-15} * 60 )) GUESTS=${GUESTS:-} GUEST_PORT0=${GUEST_PORT0:-28700}
say() { echo "$(date -Is) $*"; }
if [ -n "${LOCK:-}" ]; then exec 9>"$LOCK"; flock -w 43200 9 || { say "$LOCK busy"; exit 75; }; fi
ssh -O check ls6 2>/dev/null || { say "no ls6 ssh master on beast: log in to ls6 once first"; exit 1; }

declare -A FWD   # job -> the forward specs it holds on the master
LIVE=0 QUEUED=0

secs() {  # squeue %L ([D-]HH:MM:SS, MM:SS) -> seconds; anything else -> 0
  local t=$1 d=0 h=0 m=0 s=0
  [[ $t == *-* ]] && { d=${t%%-*}; t=${t#*-}; }
  IFS=: read -r a b c <<< "$t"
  if [ -n "${c:-}" ]; then h=$a m=$b s=$c; elif [ -n "${b:-}" ]; then m=$a s=$b; else return 1; fi
  echo $(( 10#$d * 86400 + 10#$h * 3600 + 10#$m * 60 + 10#$s ))
}

unforward() {
  local job=$1 spec
  for spec in ${FWD[$job]:-}; do ssh -O cancel -L "$spec" ls6 2>/dev/null; done
  unset "FWD[$job]"; say "forwards of job $job cancelled"
}

refresh() {  # sets LIVE (engines written) and QUEUED (jobs still in the queue); keeps the file on an ssh failure
  local J info i=0 job st left srv now lines="" node p k lp spec specs end
  J=$(tr -s ' \n' ' ' < "$JOBS")
  info=$(ssh -o BatchMode=yes ls6 "for j in $J; do echo \"\$j|\$(squeue -h -j \$j -o '%T %L' 2>/dev/null)|\$(cat $D/serving-\$j.txt 2>/dev/null)\"; done" < /dev/null) || return 1
  now=$(date +%s); LIVE=0; QUEUED=0
  while IFS='|' read -r job st srv; do
    [ -n "$job" ] || continue
    [ -n "$st" ] && QUEUED=$((QUEUED + 1))
    if [ "${st%% *}" != RUNNING ] || [ -z "$srv" ]; then
      [ -n "${FWD[$job]:-}" ] && unforward "$job"
      i=$((i + 1)); continue
    fi
    left=$(secs "${st#* }") || left=0
    set -- $srv; node=$1; shift
    if [ -z "${FWD[$job]:-}" ]; then
      k=0; specs=""
      for p in "$@"; do
        spec="127.0.0.1:$((PORT0 + 10 * i + k)):$node:$p"
        ssh -O forward -L "$spec" ls6 2>/dev/null && specs="$specs $spec" || say "job $job: forward $spec refused"
        k=$((k + 1))
      done
      FWD[$job]=$specs; say "job $job on $node: forwards$specs ($((left / 60)) min left)"
    fi
    end=$((now + left))
    if [ "$left" -gt "$MARGIN" ]; then
      for spec in ${FWD[$job]}; do
        lp=${spec#127.0.0.1:}; lp=${lp%%:*}
        if curl -s -m 5 "localhost:$lp/v1/models" | grep -q qwen4-audit; then
          lines="${lines}http://localhost:$lp/v1 $end"$'\n'; LIVE=$((LIVE + 1))
        fi
      done
    fi
    i=$((i + 1))
  done <<< "$info"
  [ -n "$GUESTS" ] && [ -s "$GUESTS" ] && guests || true
  printf %s "$lines" > "$SERVERS.tmp" && mv "$SERVERS.tmp" "$SERVERS"
}

guests() {  # adds the guest engines to `lines` and LIVE (called from refresh, sharing its locals)
  local g=0 gjob name key nodefile cap ports ginfo gst gleft gnode gp gk
  while read -r gjob name key nodefile cap ports; do
    [ -n "$gjob" ] && [ "${gjob:0:1}" != "#" ] || continue
    ginfo=$(ssh -o BatchMode=yes ls6 "echo \"\$(squeue -h -j $gjob -o '%T %L' 2>/dev/null)|\$(cat $nodefile 2>/dev/null)\"" < /dev/null) || { g=$((g + 1)); continue; }
    gst=${ginfo%%|*}; gnode=${ginfo#*|}
    if [ "${gst%% *}" != RUNNING ] || [ -z "$gnode" ]; then
      [ -n "${FWD[g$gjob]:-}" ] && unforward "g$gjob"
      g=$((g + 1)); continue
    fi
    gleft=$(secs "${gst#* }") || gleft=0
    if [ -z "${FWD[g$gjob]:-}" ]; then
      gk=0; specs=""
      for gp in $ports; do
        spec="127.0.0.1:$((GUEST_PORT0 + 10 * g + gk)):$gnode:$gp"
        ssh -O forward -L "$spec" ls6 2>/dev/null && specs="$specs $spec" || say "guest $gjob: forward $spec refused"
        gk=$((gk + 1))
      done
      FWD[g$gjob]=$specs; say "guest job $gjob ($name) on $gnode: forwards$specs ($((gleft / 60)) min left)"
    fi
    if [ "$gleft" -gt "$MARGIN" ]; then
      for spec in ${FWD[g$gjob]}; do
        lp=${spec#127.0.0.1:}; lp=${lp%%:*}
        if printf 'header = "Authorization: Bearer %s"\n' "$(cat "$key")" | curl -s -m 5 -K - "localhost:$lp/v1/models" | grep -q "$name"; then
          lines="${lines}http://localhost:$lp/v1 $((now + gleft)) $name $key $cap"$'\n'; LIVE=$((LIVE + 1))
        fi
      done
    fi
    g=$((g + 1))
  done < "$GUESTS"
}

finish() {
  local job
  for job in "${!FWD[@]}"; do unforward "$job"; done
  : > "$SERVERS"
}
trap 'finish; exit 130' INT TERM

n=0
while :; do
  until refresh && [ "$LIVE" -gt 0 ]; do
    if [ "$QUEUED" = 0 ] && ssh -o BatchMode=yes ls6 true < /dev/null; then
      say "no serving job left in the queue"; finish; exit 1
    fi
    sleep 60
  done
  n=$((n + 1)); say "run $n with $LIVE engines"
  "$@" > "$LOG-$n.log" 2>&1 & P=$!
  while kill -0 $P 2>/dev/null; do sleep 60; refresh || say "could not read the queue; servers file kept"; done
  wait $P; rc=$?
  # The stage logs "audit stopped: ..." and its report says "STOPPED: ...; N article(s) left
  # pending" (only the report reaches a run whose logging is not set up): either is a stop.
  if grep -aqE "audit stopped|STOPPED: .*left pending" "$LOG-$n.log"; then
    say "run $n stopped (rc $rc): $(grep -aE "audit stopped|STOPPED: " "$LOG-$n.log" | tail -1 | cut -c1-200)"
    continue
  fi
  if [ "$rc" -ne 0 ]; then
    # Not a stop and not done (a command that could not start, a crash): the jobs are kept,
    # for a person to look at the run's log and start this again.
    say "run $n failed (rc $rc): $(tail -1 "$LOG-$n.log" | cut -c1-200); jobs kept"; finish; exit "$rc"
  fi
  say "run $n finished rc $rc"; break
done
finish
J=$(tr -s ' \n' ' ' < "$JOBS"); ssh -o BatchMode=yes ls6 "scancel $J" < /dev/null; say "scancelled $J"; echo "AUDIT DONE"
