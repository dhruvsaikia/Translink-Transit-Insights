#!/bin/bash
set -euo pipefail

if [[ "${RUN_ETL:-1}" != "1" ]]; then
  echo "[ETL] $(date -Iseconds) Skipping ETL (RUN_ETL != 1)"
  exit 0
fi

echo "[ETL] $(date -Iseconds) ETL scripts running ..."

COMMON="/opt/spark/bin/spark-submit --master spark://spark-master:7077"

$COMMON etl-scripts/calendar_etl.py translink-data/raw/static/2025-11-21/calendar.txt translink-data/trusted/calendar/2025-11-21
$COMMON etl-scripts/calendar_dates_etl.py translink-data/raw/static/2025-11-21/calendar_dates.txt translink-data/trusted/calendar_dates/2025-11-21



# add more etl scripts here
# $$COMMON etl-scripts/more_scripts.py input output