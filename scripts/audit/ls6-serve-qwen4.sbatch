#!/bin/bash
#SBATCH -J qwen4-audit
#SBATCH -p gpu-a100
#SBATCH -N 1
#SBATCH -n 1
#SBATCH -A IBN26027
# Serve the audit model for ns-pond's audit stage: Qwen4-35B-A3B W4A16 (Tech2wild/Qwen4-35B-A3B-W4A16-FP8PLE, snapshot
# ee8dacf4) from the pinned vllm/vllm-openai:qwen4 image under Apptainer, one engine per A100 on ports 8460-8462, served
# name `qwen4-audit`. Flags are the auditor pilot's (LS6 auditor-pilot/ls6-qwen4.sbatch, 2026-12-08) -- text only, the
# qwen4 reasoning parser, MTP speculative decoding -- with 32,768 context (room for the stage's retry of a reply cut
# off at 12k tokens) and 16 sequences per engine (the audit stage's audit_workers: 48 over three engines). Writes
# $AUDIT_DIR/serving-<job>.txt ("node port port port") once every engine answers, removes it on exit; beast's
# scripts/audit/audit-ls6.sh tunnels to it. Time and output are given at submit:
#   sbatch -t 04:00:00 -o $AUDIT_DIR/logs/serve-%j.out --export=ALL,AUDIT_DIR=$AUDIT_DIR ls6-serve-qwen4.sbatch
# The A100s' driver (570) is older than the image's CUDA 13.2: VLLM_ENABLE_CUDA_COMPATIBILITY=1 loads its forward-compat libs.
module load tacc-apptainer/1.4.1   # before set -u: the module's bash completion reads unset variables
set -u
command -v apptainer > /dev/null || { echo "no apptainer on $(hostname)"; exit 1; }
Q=/scratch/07723/jdk3232/qwen4; D=${AUDIT_DIR:?set AUDIT_DIR}; mkdir -p $D/logs
SIF=$Q/vllm-qwen4.sif
MODEL=$Q/hf/hub/models--Tech2wild--Qwen4-35B-A3B-W4A16-FP8PLE/snapshots/ee8dacf40c7a45f43a4ede1843499e99cbfb09b1
F=$D/serving-$SLURM_JOB_ID.txt
[ -d $MODEL ] || { echo "no weights at $MODEL"; exit 1; }
echo "node $(hostname) job $SLURM_JOB_ID $(date)"; nvidia-smi --query-gpu=index,name,driver_version --format=csv,noheader
DRV=$(nvidia-smi --query-gpu=driver_version --format=csv,noheader | head -1 | cut -d. -f1)
COMPAT=0; [ "$DRV" -lt 580 ] && COMPAT=1

serve() {  # $1 = GPU index
  APPTAINERENV_CUDA_VISIBLE_DEVICES=$1 APPTAINERENV_VLLM_ENABLE_CUDA_COMPATIBILITY=$COMPAT \
  APPTAINERENV_VLLM_USE_RUST_FRONTEND=1 APPTAINERENV_HF_HUB_OFFLINE=1 \
  setsid apptainer exec --nv --cleanenv -B $Q:$Q -B /tmp:/tmp $SIF \
    vllm serve $MODEL --served-model-name qwen4-audit --host 0.0.0.0 --port $((8460 + $1)) --trust-remote-code \
    --language-model-only --max-model-len 32768 --max-num-seqs 16 --gpu-memory-utilization 0.90 \
    --enable-prefix-caching --reasoning-parser qwen4 \
    --speculative-config '{"method":"mtp","num_speculative_tokens":1,"index_share_for_mtp_iteration":true}' \
    > $D/logs/engine-$SLURM_JOB_ID-$1.log 2>&1 < /dev/null &
  echo $!
}
ready() { for i in $(seq 1 90); do curl -sf -m 3 localhost:$1/v1/models > /dev/null && return 0; kill -0 $2 2>/dev/null || return 1; sleep 10; done; return 1; }

pids=()
trap 'rm -f $F; for p in ${pids[@]}; do kill -- -$p 2>/dev/null; done; sleep 20; for p in ${pids[@]}; do kill -9 -- -$p 2>/dev/null; done' EXIT
pids+=($(serve 0))   # engine 0 alone first: its n-gram table load is the slow step
ready 8460 ${pids[0]} || { echo "engine 0 not ready"; tail -40 $D/logs/engine-$SLURM_JOB_ID-0.log; exit 1; }
for g in 1 2; do pids+=($(serve $g)); done
for g in 1 2; do ready $((8460 + g)) ${pids[$g]} || { echo "engine $g not ready"; tail -40 $D/logs/engine-$SLURM_JOB_ID-$g.log; exit 1; }; done
echo "$(hostname) 8460 8461 8462" > $F; echo "SERVING $(cat $F) $(date)"
while kill -0 ${pids[0]} 2>/dev/null && kill -0 ${pids[1]} 2>/dev/null && kill -0 ${pids[2]} 2>/dev/null; do
  nvidia-smi --query-gpu=index,memory.used,utilization.gpu --format=csv,noheader | tr "\n" " "; echo " $(date +%T)"; sleep 600
done
echo "an engine exited $(date)"
