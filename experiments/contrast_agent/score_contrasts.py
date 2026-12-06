"""Score designs at the level the pipeline uses them: each analysis's contrast identity on the gate's tasks.

    python score_contrasts.py OUT_DIR SOURCE=PRED.jsonl [SOURCE=PRED.jsonl ...]

For each gate task, the record (the catalog's normalize blob, read-only) is assembled into structures with each
source's condition kinds, and each analysis of the task gets an identity from identity.identities, exactly as
the normalize stage does (no statistics parse, so signs come from the cells only). Claude's gate labels are the
gold design. Per source: share of the task's analyses whose key v2, manipulated axes, and canonical text match the
gold's. Writes summary.json and rows.jsonl (one row per analysis, every source's canonical) to OUT_DIR.
Run with ns-pond on PYTHONPATH (the normalize venv).
"""
import collections, glob, gzip, json, sqlite3, sys
from pathlib import Path

from ingestion_workflow.normalization import design, identity, structure
from ingestion_workflow.normalization.api import body_of

GATE = Path('/data2/james/normalize-v2-20261126/gate')
CAT = '/data/alejandro/projects/ns-pond/catalog'


def template_json(label):
    """A guide-format label (levels as a dict) in the template's shape that design.read takes."""
    factors = []
    for f in label.get('factors') or []:
        lev = f.get('levels')
        if isinstance(lev, dict):
            lev = [{'level': k, 'value': v} for k, v in lev.items()]
        factors.append({**f, 'levels': lev})
    return json.dumps({**label, 'factors': factors})


def designs_from(path):
    """id (article:task) -> design, from a pred.jsonl ('pred' is a JSON string in either shape)."""
    out = {}
    for line in open(path):
        x = json.loads(line)
        try:
            out[x['id']] = design.read(template_json(json.loads(x['pred']))) if x.get('pred') else None
        except (ValueError, TypeError, AttributeError):
            out[x['id']] = None
    return out


def gold():
    items = {json.loads(l)['item']: json.loads(l) for l in open(GATE / 'items.jsonl')}
    out = {}
    for f in sorted(glob.glob(str(GATE / 'labels/*.jsonl'))):
        for l in open(f):
            lab = json.loads(l)
            it = items[lab['item']]
            out[f"{it['article']}:{it['task']}"] = design.read(template_json(lab))
    return out


def record_of(cat, article):
    h = cat.execute("select blob from artifacts where article_id=? and stage='normalize' and status='ok'", (article,)).fetchone()
    with gzip.open(f'{CAT}/blobs/{h[0][:2]}/{h[0]}.json.gz', 'rt') as f:
        return body_of(json.load(f))


def ids_for(record, task_local, d):
    kinds = {c['id']: c['kind'] for c in (d or {}).get('conditions') or [] if c.get('kind')}
    found = identity.identities(record, structure.assemble(record, None, kinds=kinds), {task_local: d} if d else {})
    cond = {c.get('local_id') for t in record.get('tasks') or [] if t.get('local_id') == task_local
            for c in t.get('conditions') or []}
    mine = {a.get('local_id') for a in record.get('analyses') or [] if task_local in (a.get('tasks') or [])}
    return {aid: x for aid, x in found.items() if aid in mine}


def main():
    out = Path(sys.argv[1]); out.mkdir(parents=True, exist_ok=True)
    sources = dict(a.split('=', 1) for a in sys.argv[2:])
    preds = {name: designs_from(p) for name, p in sources.items()}
    g = gold()
    cat = sqlite3.connect(f'file:{CAT}/catalog.sqlite?mode=ro', uri=True)
    tally = {name: collections.Counter() for name in preds}
    with open(out / 'rows.jsonl', 'w') as fr:
        for rid, gd in g.items():
            article, task_local = rid.split(':', 1)
            rec = record_of(cat, article)
            gid = ids_for(rec, task_local, gd)
            got = {name: ids_for(rec, task_local, p.get(rid)) for name, p in preds.items()}
            for aid, gi in gid.items():
                row = {'id': rid, 'analysis': aid, 'gold': gi['canonical'], 'gold_manipulated': sorted(gi['manipulated'] or [])}
                for name, ids in got.items():
                    x = ids.get(aid)
                    t = tally[name]
                    t['analyses'] += 1
                    if x is None:
                        t['missing'] += 1
                        continue
                    t['key'] += x['key'] == gi['key']
                    t['manipulated'] += sorted(x['manipulated'] or []) == sorted(gi['manipulated'] or [])
                    t['canonical'] += x['canonical'] == gi['canonical']
                    t['task'] += x['task'] == gi['task']
                    row[name] = x['canonical']
                    row[name + '_manipulated'] = sorted(x['manipulated'] or [])
                fr.write(json.dumps(row, ensure_ascii=False) + '\n')
    summary = {name: {k: (f"{t[k]}/{t['analyses']} ({100 * t[k] / max(t['analyses'], 1):.1f}%)" if k != 'analyses' else t[k])
                      for k in ('analyses', 'task', 'key', 'manipulated', 'canonical', 'missing')}
               for name, t in tally.items()}
    (out / 'summary.json').write_text(json.dumps(summary, indent=1))
    print(json.dumps(summary, indent=1))


if __name__ == '__main__':
    main()
