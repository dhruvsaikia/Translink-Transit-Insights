#!/bin/bash
set -euo pipefail

if [[ "${RUN_ANALYSIS:-1}" != "1" ]]; then
  echo "[ANALYSIS] $(date -Iseconds) Skipping analysis (RUN_ANALYSIS != 1)"
  exit 0
fi

echo "[ANALYSIS] $(date -Iseconds) Analysis scripts running ..."

COMMON="/opt/spark/bin/spark-submit --master spark://spark-master:7077"

$COMMON analysis-scripts/potential_transfer_detector.py


# add more scripts here:
# $COMMON analysis-scripts/another_script.py optional_args