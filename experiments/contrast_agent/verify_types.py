"""Verify every typed atlas analysis of a task against its own type, one verifier pool per type.

    python -I verify_types.py TASK PARADIGM WORDS

PARADIGM uses underscores for spaces and WORDS is a comma-separated list (queue lines run through an unquoting shell).

For each type in runs/atlas-vocab/vocab-TASK.json with assigned analyses, builds packets with
`spotcheck_packets.py --atlas` and runs `verify_contrast.py` with the pool "PARADIGM, any implementation: LABEL".
Writes runs/verify-types/TASK/TYPE.jsonl; a type whose output already has one line per packet is skipped.
"""
import collections, json, subprocess, sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
task, paradigm, words = sys.argv[1], sys.argv[2].replace("_", " "), "|".join(sys.argv[3].split(","))
URL = sys.argv[4] if len(sys.argv) > 4 else "http://localhost:8460/v1"  # another server (LS6 through a tunnel)
vocab = json.load(open(f"runs/atlas-vocab/vocab-{task}.json"))["vocabulary"]
used = collections.Counter(x.get("type") for x in map(json.loads, open(f"runs/atlas-vocab/assigned-{task}.jsonl")))
out = Path("runs/verify-types") / task
out.mkdir(parents=True, exist_ok=True)
lines = lambda p: sum(1 for _ in open(p)) if p.exists() else 0
for t in sorted(vocab["types"], key=lambda t: -used[t["id"]]):
    if not used[t["id"]]:
        continue
    pk, res = out / f"{t['id']}.packets.jsonl", out / f"{t['id']}.jsonl"
    subprocess.run([sys.executable, "-I", str(HERE / "spotcheck_packets.py"), "--atlas", task, t["id"], "0", str(pk), words], check=True)
    if lines(pk) and lines(res) >= lines(pk):
        print(t["id"], "done already", flush=True)
        continue
    pool = f"{paradigm}, any implementation: {t['label']}"
    print(t["id"], lines(pk), "analyses; pool:", pool, flush=True)
    subprocess.run([sys.executable, "-I", str(HERE / "verify_contrast.py"), str(pk), str(res), pool, "--url", URL], check=True)
