"""Every normalized analysis in the production catalog, for the agent's cross-paper lookup (read-only catalog).

    python -I build_contrasts.py OUT.sqlite

contrasts(article_id, analysis, name, definition, task_local, task, task_name, key, canonical, kind, baseline_type,
          manipulated, conditions)  +  FTS5 contrasts_fts(name, definition, canonical)
"""
import gzip, json, multiprocessing as mp, sqlite3, sys, time

CAT = '/data/alejandro/projects/ns-pond/catalog'


def norm(field, vocab):
    return [n for n in (field or {}).get('normalized') or [] if n.get('vocabulary') == vocab]


def work(row):
    aid, h = row
    try:
        with gzip.open(f'{CAT}/blobs/{h[:2]}/{h}.json.gz', 'rt') as f:
            r = json.load(f)
    except Exception:
        return []
    tasks = {}
    for t in r.get('tasks') or []:
        canon = norm(t.get('name'), 'astra canonical task')
        tasks[t.get('local_id')] = ((canon[0].get('value') if canon else None), (t.get('name') or {}).get('value'),
                                    [c.get('local_id') + '=' + str((c.get('name') or {}).get('value')) for c in t.get('conditions') or []])
    out = []
    for a in r.get('analyses') or []:
        nm = a.get('name') or {}
        key = norm(nm, 'ns-pond contrast key v2')
        tl = (a.get('tasks') or [None])[0]
        task, tname, conds = tasks.get(tl, (None, None, []))
        val = lambda v: (norm(nm, v)[0].get('value') if norm(nm, v) else None)
        out.append((aid, a.get('local_id'), nm.get('value'), (a.get('definition') or {}).get('value'), tl, task, tname,
                    key[0].get('value') if key else None, key[0].get('label') if key else None,
                    val('ns-pond contrast kind'), val('ns-pond contrast baseline type'),
                    '|'.join(n.get('value') for n in norm(nm, 'ns-pond contrast manipulated')), '; '.join(conds)))
    return out


def main():
    t0 = time.time()
    cat = sqlite3.connect(f'file:{CAT}/catalog.sqlite?mode=ro', uri=True)
    rows = cat.execute("select article_id, blob from artifacts where stage='normalize' and status='ok' and blob is not null").fetchall()
    db = sqlite3.connect(sys.argv[1])
    db.executescript('''pragma journal_mode=off; pragma synchronous=off; drop table if exists contrasts; drop table if exists contrasts_fts;
      create table contrasts(article_id, analysis, name, definition, task_local, task, task_name, key, canonical, kind,
                             baseline_type, manipulated, conditions);''')
    n = 0
    with mp.Pool(4) as pool:
        for res in pool.imap_unordered(work, rows, chunksize=64):
            db.executemany('insert into contrasts values (?,?,?,?,?,?,?,?,?,?,?,?,?)', res)
            n += len(res)
    db.executescript('''create index contrasts_task on contrasts(task); create index contrasts_key on contrasts(key);
      create index contrasts_article on contrasts(article_id);
      create virtual table contrasts_fts using fts5(name, definition, canonical, content=contrasts, tokenize='porter unicode61');
      insert into contrasts_fts(rowid, name, definition, canonical) select rowid, name, definition, canonical from contrasts;''')
    db.commit()
    print(f'{len(rows)} articles, {n} analyses, {time.time()-t0:.0f}s')


if __name__ == '__main__':
    main()
