"""Each article's rowid range in a sentence index, so a paper's sentences are read by range, not by a full scan
(`article_id` is an unindexed FTS5 column). Sentences of one article were inserted together, in sid order.

    python -I build_spans.py INDEX.sqlite SPANS.sqlite
"""
import sqlite3, sys, time
t0 = time.time()
src = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
out = sqlite3.connect(sys.argv[2] + ".tmp")
out.executescript("drop table if exists spans; create table spans(article_id text primary key, lo int, hi int, n int);")
out.executemany("insert into spans values (?,?,?,?)",
                src.execute("select article_id, min(rowid), max(rowid), count(*) from sents group by article_id"))
out.commit()
bad = out.execute("select count(*) from spans where hi - lo + 1 != n").fetchone()[0]
out.close()
import os; os.replace(sys.argv[2] + ".tmp", sys.argv[2])
print(f"{sys.argv[1]}: spans written in {time.time() - t0:.0f}s; {bad} articles not contiguous")
