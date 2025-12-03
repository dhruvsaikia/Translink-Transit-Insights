#!/bin/bash
set -euo pipefail

COMMON="/opt/spark/bin/spark-submit --master spark://spark-master:7077"

$COMMON etl-scripts/calendar_etl.py translink-data/raw/static/2025-11-21/calendar.txt translink-data/trusted/calendar/2025-11-21
$COMMON etl-scripts/calendar_dates_etl.py translink-data/raw/static/2025-11-21/calendar_dates.txt translink-data/trusted/calendar_dates/2025-11-21
