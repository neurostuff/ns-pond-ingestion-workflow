# Contrast agent (2026-12-05)

Run from `/data2/james/contrast-agent-20261205` on beast, where `src` links to this directory and the indexes, logs and runs live. Design: `docs/design/contrast-normalization-agent.md`.

A tool-using Qwen3.8-27B (RedHatAI INT4, vLLM, TP 4) that normalizes a task's conditions by reading the paper,
rather than from the ~1.5k-character excerpt task-design-v4 sees. The first target is v4's weakest output:
manipulated axes agree with Claude's labels on 33.6% of condition pairs, and the task id on 71% (normalize-v2 gate,
100 tasks). Later targets: contrast identity and linkage (which contrasts pool), then contrast → construct.

## Layout

| Path | What |
|---|---|
| `src/build_index.py` | SQLite FTS5 sentence index over ns-pond full text (catalog read-only) |
| `index/records.sqlite` | the 74,447 record papers: `docs`, `sents(text; article_id, section, sid, start)` (27M sentences, 7.6 GB) |
| `index/all.sqlite` | the "900K": every ns-pond article whose extract has text (945,318) |
| `index/tasks.sqlite` | the "300K": construct-claims' task-targeted downloads (`construct-claims/catalog`, 292,185 with text) plus `article_tasks(article_id, task, source)` from `data/article_tasks.jsonl` (938k tags, 215 tasks) |
| `run_gate.sh` | waits for the bake-off's "V2 QUEUE DONE", then serve, smoke, gate with and without tools, score, stop (James approved the auto-start 2026-12-05) |
| `src/agent.py` | the agent: tools, submit validator, loop; `--no-tools` is the baseline |
| `src/test_loop.py` | the loop driven by a scripted model (no GPU) |
| `serve.sh` / `stop.sh` | vLLM on port 8460 as `qwen38-27b-agent`; refuses to start if any GPU process exists |
| `score.sh PRED OUT` | round-4 `score_design.py` on the gate |
| `runs/gate_packets.jsonl` | the 100 gate packets (`normalize-v2-20261126/gate/packets`) |

## Tools the model gets

`grep_paper` (regex over the paper's sentences), `read_paper` (sentences around an id), `paper_outline`,
`search_literature` (BM25 over the 900K: every term first, then ranked OR over the record papers; 20 s cap),
`search_task_papers` (BM25 within the 300K papers found for one inventory task), `task_details` (inventory_v2 definitions),
`axis_values` (vocabulary v3.1 and the local axes in use), `submit` (checked against the vocabulary, the inventory
and the input's condition ids; problems go back to the model, at most two fixes). The validator accepts all 100 of
Claude's gold labels.

## Gate run

```bash
./serve.sh
python3 -I src/agent.py runs/gate_packets.jsonl runs/gate-tools.jsonl --model qwen38-27b-agent --url http://localhost:8460/v1
python3 -I src/agent.py runs/gate_packets.jsonl runs/gate-plain.jsonl --model qwen38-27b-agent --url http://localhost:8460/v1 --no-tools
./score.sh runs/gate-tools.jsonl runs/gate-tools.score.json
./stop.sh
```

GPU etiquette: start only when `nvidia-smi` shows no processes and the tail of `~/GPU_NOTES.md` shows no run in
progress; the dashboard session coordinates the queue.
