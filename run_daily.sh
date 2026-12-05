#!/bin/sh
# Daily incremental run for cron. Loads only data newer than the
# watermark, appends to logs/pipeline.log, and archives processed
# drop files. Safe to run every day: with no new data it is a no-op.
#
# Cron example (02:00 daily):
#   0 2 * * * /path/to/favorita-etl-pipeline/run_daily.sh
set -e
cd "$(dirname "$0")"
python3 src/run_pipeline.py >> logs/pipeline.log 2>&1
