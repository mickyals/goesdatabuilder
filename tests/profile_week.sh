#!/usr/bin/env bash
# Run from the checkout root with the project's Python environment active.
set -euo pipefail
umask 077
profiles=(build blosc-shuffle)
if [[ ${1:-} == --reverse ]]; then
    profiles=(blosc-shuffle build)
    shift
fi
if [[ $# != 1 || $1 == -* ]]; then
    printf 'Usage: bash tests/profile_week.sh [--reverse] NEW_OUTPUT_DIRECTORY\n' >&2
    exit 2
fi
output=$1
python_bin=${PY:-python}
manifest=goesdatabuilder-docs/refactor/intervals/g16-20240703-176.csv
settings=goesdatabuilder-docs/refactor/runs/2026-12-31-july-settings.json
cache=${JULY_CACHE:?Set JULY_CACHE to the July input directory}
export PROJ_NETWORK=OFF PYTHONDONTWRITEBYTECODE=1
export OPENBLAS_NUM_THREADS=${OPENBLAS_NUM_THREADS:-1}
export DASK_NUM_WORKERS=${DASK_NUM_WORKERS:-2}
# Verify the manifest and file inventory before creating any destination.
"$python_bin" - "$manifest" "$cache" "$settings" <<'PY'
import json
import sys
from pathlib import Path

from goesdatabuilder import load_recipe
from goesdatabuilder.abi_netcdf import ALL_BANDS
from tests.profile_native import inputs

sources, rows = inputs(Path(sys.argv[1]), Path(sys.argv[2]), 176)
if None in sources.values() or len(set(sources.values())) != 176 or len({r["file_sha256"] for r in rows}) != 176:
    raise ValueError("Expected 176 distinct July revisions")
settings = json.loads(Path(sys.argv[3]).read_bytes())
for name, variant in (("build", "baseline"), ("blosc-shuffle", "blosc-shuffle")):
    recipe = load_recipe(f"configs/{name}.yaml")
    if recipe.build_bands != ALL_BANDS or recipe.encoding != settings[variant]:
        raise ValueError(f"Expected all bands and the screened {variant} encoding")
print("Verified 176 inventory entries. Each timed planner checks all source digests.")
PY
mkdir -- "$output"
df -h -- "$output"
df -i -- "$output"
printf '%s\n' "${profiles[@]}" > "$output/order.txt"
cp -- configs/{build,blosc-shuffle}.yaml "$manifest" "$settings" "$output/"
arguments=(--manifest "$output/${manifest##*/}" --cache "$cache" --hours 176)
if [[ -e .git ]] && command -v git >/dev/null; then
    git rev-parse HEAD > "$output/revision.txt"
else
    printf '%s\n' 'Source export. See code.sha256 for the measured files.' > "$output/revision.txt"
fi
sha256sum goesdatabuilder/*.py goesdatabuilder/zarr_store/*.py tests/*.py tests/profile_week.sh configs/{build,blosc-shuffle}.yaml "$settings" > "$output/code.sha256"
for name in "${profiles[@]}"; do
    printf 'Starting %s in %s\n' "$name" "$output"
    nice -n 8 "$python_bin" -B -u -m tests.profile_native "$output/$name" "${arguments[@]}" \
        --recipe "$output/$name.yaml" 2>&1 | tee "$output/$name.log"
    nice -n 8 "$python_bin" -B -u -m tests.profile_queries "$output/$name" "${arguments[@]}" \
        2>&1 | tee "$output/$name.reads"
done
"$python_bin" - "$output" <<'PY' | tee "$output/comparison.log"
import sys
from pathlib import Path
from tests.profile_native import compare_pair

root = Path(sys.argv[1])
compare_pair(root / "build", root / "blosc-shuffle")
PY
