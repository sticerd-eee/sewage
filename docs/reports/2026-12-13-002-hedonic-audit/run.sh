#!/bin/sh
# From the repository root, using the project's existing rv profile.
set -eu
d=docs/reports/2026-12-13-002-hedonic-audit
test -f "$d/common.R"
mkdir -p "$d/cache" "$d/results"
run_audit_stage() {
    stage="$1"
    shift
    printf '\nRunning %s %s\n' "$stage" "$*"
    Rscript "$d/$stage.R" "$@"
}
for stage in 01_sample 02_time 03_market 04_events 05_housing 06_tails 07_influence
do
    run_audit_stage "$stage"
done
run_audit_stage events_raw binary
run_audit_stage events_raw other
for stage in events events_sensitivity reliability_rain reliability_sites reliability_properties reliability_sets \
             spatial_geo spatial_data spatial_models spatial_pairs spatial_shift spatial_split spatial_grid
do
    run_audit_stage "$stage"
done
for model in 1 2 3 4 5 6 7
do
    run_audit_stage 08_recovery "$model"
done
for stage in 09_clock 10_scope 11_forward 12_units 13_equivalence 14_mix review review_market review_overlap 15_validate
do
    run_audit_stage "$stage"
done
python3 "$d/build.py"
