#!/bin/bash
set -euo pipefail

if [[ "${RUN_ANALYSIS:-1}" != "1" ]]; then
  echo "[ANALYSIS] $(date -Iseconds) Skipping analysis (RUN_ANALYSIS != 1)"
  exit 0
fi

echo "[ANALYSIS] $(date -Iseconds) Analysis scripts running ..."