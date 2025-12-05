#!/bin/bash
set -euo pipefail

if [[ "${RUN_ANALYSIS:-1}" != "1" ]]; then
  echo "[ANALYSIS] $(date -Iseconds) Skipping analysis (RUN_ANALYSIS != 1)"
  exit 0
fi

echo "[ANALYSIS] $(date -Iseconds) Analysis scripts running ..."

RELEASE_DATE="$RELEASE_DATE" # release date for the static files from GTFS translink data

COMMON="/opt/spark/bin/spark-submit --master spark://spark-master:7077"

$COMMON analysis-scripts/potential_transfer_detector.py
$COMMON analysis-scripts/static_trips_speed.py "$RELEASE_DATE"
$COMMON analysis-scripts/lateness_analyzer.py
$COMMON analysis-scripts/bus_bunching_analysis.py
$COMMON analysis-scripts/analysis_bus_bunching_dss.py
$COMMON analysis-scripts/polyline-creator.py

# add more scripts here:
# $COMMON analysis-scripts/another_script.py optional_args