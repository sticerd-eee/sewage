#!/bin/bash
set -eu
d=docs/reports/2026-12-14-002-hedonic-control-explorer
export VECLIB_MAXIMUM_THREADS=1
bash "$d/compile.sh"
workers=${WORKERS:-2}
for radius in 250 500 1000
do
  jobs=()
  for ((i=0;i<workers;i++))
  do
    Rscript "$d/worker.R" "$i" "$workers" "$radius" > "$d/cache/$radius-$i.log" 2>&1 &
    jobs+=("$!")
  done
  for job in "${jobs[@]}"; do wait "$job"; done
done
Rscript "$d/validate.R" screen
for market in Sales Rentals
do
  Rscript "$d/check_models.R" "$market" TRUE 250
  for radius in 250 500 1000
  do
    Rscript "$d/check_models.R" "$market" FALSE "$radius"
  done
done
Rscript "$d/validate.R"
python3 "$d/build.py"
