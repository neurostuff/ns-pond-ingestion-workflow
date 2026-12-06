#!/bin/bash
# The ~293k task-targeted articles (construct-claims catalog), then which task searches found each one.
cd /data2/james/contrast-agent-20261205
unset VIRTUAL_ENV
exec 9>build_tasks.lock; flock -n 9 || exit 1
NS_CATALOG=/data2/james/construct-claims/catalog nice -n 19 ionice -c3 python3 -I src/build_index.py index/tasks.sqlite all || exit 1
nice -n 19 python3 -I - <<'PY'
import json, sqlite3
db = sqlite3.connect('index/tasks.sqlite')
db.execute('create table if not exists article_tasks(article_id text, task text, source text)')
db.execute('delete from article_tasks')
with open('/data2/james/construct-claims/data/article_tasks.jsonl') as f:
    db.executemany('insert into article_tasks values (?,?,?)',
                   ((x['article'], t, s) for x in map(json.loads, f) for t, s in x['found']))
db.execute('create index if not exists article_tasks_task on article_tasks(task, article_id)')
db.commit()
print('article_tasks', db.execute('select count(*), count(distinct task), count(distinct article_id) from article_tasks').fetchone())
PY
echo TASKS INDEX DONE
