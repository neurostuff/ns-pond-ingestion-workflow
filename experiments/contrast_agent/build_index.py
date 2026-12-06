"""Sentence index (SQLite FTS5) over the full text of ns-pond articles, for the contrast agent's search tools.

    python -I build_index.py OUT.sqlite [records|all] [LIMIT]

records: the articles with a record (the papers whose contrasts get normalized). all: every article whose
extract has text. Reads the production catalog read-only; writes only OUT.sqlite.

Tables:
  docs(article_id, path, text_sha256, title, year, n_sentences)
  sents  FTS5(text; article_id, section, sid, start UNINDEXED)   -- porter-stemmed, BM25
"""
import gzip
import json
import multiprocessing as mp
import re
import sqlite3
import sys
import time

import os

# Another ns-pond catalog (construct-claims' task-targeted downloads) via NS_CATALOG=<catalog dir>.
ROOT = os.environ.get("NS_CATALOG", "/data/alejandro/projects/ns-pond/catalog")
CATALOG, BLOBS = f"{ROOT}/catalog.sqlite", f"{ROOT}/blobs"

ABBR = re.compile(r"\b(?:et al|e\.g|i\.e|Fig|Figs|vs|cf|approx|Eq|No|Dr|resp|ca|Tab|Ref|Suppl|St|s\.d|S\.D)\.$")
CUT = re.compile(r"(?<=[.!?])\s+(?=[A-Z(\[\"'0-9])")
HEAD = re.compile(r"^(#{1,6})\s+(.*)$")


def split_line(line):
    """Sentence pieces of one paragraph; a piece ending in an abbreviation joins the next."""
    out = []
    for piece in CUT.split(line):
        if out and ABBR.search(out[-1]):
            out[-1] = out[-1] + " " + piece
        else:
            out.append(piece)
    return out


def blob(h):
    with gzip.open(f"{BLOBS}/{h[:2]}/{h}.json.gz", "rt") as f:
        return json.load(f)


def sentences(text):
    """(section, start, sentence) for each sentence; markdown headers set the section."""
    section, pos = "", 0
    for line in text.splitlines(keepends=True):
        m = HEAD.match(line.strip())
        if m:
            section = m.group(2).strip()[:80]
        elif line.strip():
            off = 0
            for s in split_line(line):
                i = line.find(s.split(" ")[0], off)
                off = i + len(s)
                s = s.strip()
                if 20 <= len(s) <= 2000:
                    yield section, pos + max(i, 0), s
        pos += len(line)


def work(row):
    aid, h = row
    try:
        path = blob(h).get("full_text_path")
        text = open(path, encoding="utf-8", errors="replace").read()
    except Exception as e:  # noqa: BLE001 - missing file or blob: record and move on
        return aid, None, str(e)[:200]
    first = re.match(r"#\s+(.+)", text)
    return aid, path, (first.group(1).strip()[:300] if first else None, list(sentences(text)))


def plan(scope, limit):
    cat = sqlite3.connect(f"file:{CATALOG}?mode=ro", uri=True)
    cat.execute("pragma query_only=1")
    ext = {}
    for aid, h, sha in cat.execute(
            "select article_id, blob, json_extract(summary,'$.text_sha256') from artifacts "
            "where stage='extract' and status='ok' and json_extract(summary,'$.has_text')=1"):
        ext.setdefault(aid, {})[sha] = h
    meta = {aid: (json.loads(s).get("title"), json.loads(s).get("publication_year")) for aid, s in
            cat.execute("select article_id, summary from artifacts where stage='metadata' and status='ok'")}
    rows, shas = [], {}
    if scope == "records":
        for aid, sha in cat.execute("select article_id, json_extract(summary,'$.text_sha256') from artifacts "
                                    "where stage='record' and status='ok'"):
            by = ext.get(aid) or {}
            h = by.get(sha) or next(iter(by.values()), None)
            if h:
                rows.append((aid, h)); shas[aid] = sha
    else:
        for aid, by in ext.items():
            sha, h = next(iter(by.items()))
            rows.append((aid, h)); shas[aid] = sha
    rows.sort()
    return rows[:limit] if limit else rows, shas, meta


def main():
    out, scope = sys.argv[1], sys.argv[2]
    limit = int(sys.argv[3]) if len(sys.argv) > 3 else 0
    t0 = time.time()
    rows, shas, meta = plan(scope, limit)
    print(f"planned {len(rows)} articles in {time.time()-t0:.0f}s", flush=True)
    db = sqlite3.connect(out)
    db.executescript("""
        pragma journal_mode=off; pragma synchronous=off;
        create table if not exists docs(article_id text primary key, path text, text_sha256 text,
                                        title text, year int, n_sentences int, error text);
        create virtual table if not exists sents using fts5(text, article_id unindexed, section unindexed,
                                                            sid unindexed, start unindexed,
                                                            tokenize='porter unicode61');
    """)
    done = {r[0] for r in db.execute("select article_id from docs")}
    rows = [r for r in rows if r[0] not in done]
    n = 0
    def results(pool):  # batches bound the backlog of parsed papers waiting for the single writer
        for i in range(0, len(rows), 2000):
            yield from pool.imap_unordered(work, rows[i:i + 2000], chunksize=16)

    with mp.Pool(4) as pool:
        for aid, path, res in results(pool):
            title, year = meta.get(aid, (None, None))
            if path is not None:
                title, res = title or res[0], res[1]
            if path is None:
                db.execute("insert into docs values (?,?,?,?,?,?,?)", (aid, None, shas.get(aid), title, year, 0, res))
            else:
                db.executemany("insert into sents(text, article_id, section, sid, start) values (?,?,?,?,?)",
                               ((s, aid, sec, i, st) for i, (sec, st, s) in enumerate(res)))
                db.execute("insert into docs values (?,?,?,?,?,?,?)",
                           (aid, path, shas.get(aid), title, year, len(res), None))
            n += 1
            if n % 2000 == 0:
                db.commit()
                print(f"{n}/{len(rows)} {time.time()-t0:.0f}s", flush=True)
    db.commit()
    db.execute("insert into sents(sents) values('optimize')")
    db.commit()
    print(f"done {n} in {time.time()-t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()
