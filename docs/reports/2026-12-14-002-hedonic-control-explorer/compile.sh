#!/bin/bash
set -eu
d="$(dirname "$0")"
mkdir -p "$d/cache" "$d/results"
clang++ -O3 -std=c++17 -dynamiclib -undefined dynamic_lookup -framework Accelerate \
    -I"$(Rscript -e 'cat(R.home("include"))')" "$d/scores.cpp" -o "$d/cache/scores.so"
