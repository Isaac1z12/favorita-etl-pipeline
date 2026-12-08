#!/bin/sh
# Daily incremental run for cron. Loads only data newer than each
# source's watermark, appends to logs/pipeline.log, and archives
# processed drop files. Safe to run every day: with no new data each
# source is a no-op.
#
# Both sources run even if one fails (each failure is logged, and the
# script exits non-zero if either failed), so a Favorita problem can
# never silently skip the Rossmann load or vice versa.
#
# Cron example (02:00 daily):
#   0 2 * * * /path/to/favorita-etl-pipeline/run_daily.sh
set -u
cd "$(dirname "$0")"
status=0
python3 src/run_pipeline.py >> logs/pipeline.log 2>&1 || status=1
python3 src/run_rossmann.py >> logs/pipeline.log 2>&1 || status=1
exit $status
