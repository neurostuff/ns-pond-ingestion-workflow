#!/bin/bash
cd /data2/james/contrast-agent-20261205
unset VIRTUAL_ENV
exec flock -n build_records.lock nice -n 19 ionice -c3 python3 -I src/build_index.py index/records.sqlite records
