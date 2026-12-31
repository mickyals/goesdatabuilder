#!/usr/bin/env bash
# Run from the checkout root with the project's Python environment active.
set -euo pipefail
umask 077
if [[ $# != 1 ]]; then
    printf 'Usage: bash tests/profile_week.sh NEW_OUTPUT_DIRECTORY\n' >&2
    exit 2
fi
output=$1
python_bin=${PY:-python}
manifest=goesdatabuilder-docs/refactor/intervals/g16-20240703-176.csv
cache=${JULY_CACHE:-"$HOME/.cache/goesdatabuilder/m042/g16-20240703-176"}
export PROJ_NETWORK=OFF PYTHONDONTWRITEBYTECODE=1
export OPENBLAS_NUM_THREADS=${OPENBLAS_NUM_THREADS:-1}
export DASK_NUM_WORKERS=${DASK_NUM_WORKERS:-2}
arguments=(--manifest "$manifest" --cache "$cache" --hours 176)
# Verify the manifest and file inventory before creating any destination.
"$python_bin" - "$manifest" "$cache" <<'PY'
from pathlib import Path
import sys
from tests.profile_native import inputs
from goesdatabuilder import load_recipe
from goesdatabuilder.abi_netcdf import ALL_BANDS

sources, rows = inputs(Path(sys.argv[1]), Path(sys.argv[2]), 176)
if len(sources) != 176 or None in sources.values():
    raise ValueError("Expected the complete July inventory")
for name in ("build", "blosc"):
    if load_recipe(f"configs/{name}.yaml").build_bands != ALL_BANDS:
        raise ValueError("Both profiles require all bands")
print("Verified 176 inventory entries. Each timed planner checks all source digests.")
PY
mkdir -- "$output"
df -h -- "$output"
cp -- configs/build.yaml configs/blosc.yaml "$manifest" "$output/"
if [[ -e .git ]] && command -v git >/dev/null; then
    git rev-parse HEAD > "$output/revision.txt"
else
    printf '%s\n' 'Source export. See code.sha256 for the measured files.' > "$output/revision.txt"
fi
sha256sum goesdatabuilder/*.py goesdatabuilder/zarr_store/*.py tests/*.py tests/profile_week.sh configs/{build,blosc}.yaml > "$output/code.sha256"
for name in build blosc; do
    printf 'Starting %s in %s\n' "$name" "$output"
    nice -n 8 "$python_bin" -B -u -m tests.profile_native "$output/$name" "${arguments[@]}" \
        --recipe "$output/$name.yaml" 2>&1 | tee "$output/$name.log"
    nice -n 8 "$python_bin" -B -u -m tests.profile_queries "$output/$name" "${arguments[@]}" \
        2>&1 | tee "$output/$name.reads"
done
