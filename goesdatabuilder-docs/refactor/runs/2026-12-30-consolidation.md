# M03.5 · Consolidate the GOES processing paths

[Handoff](../PLAN.md#current-handoff) · [Ledger](2026-12-30-consolidation.csv) · [Decision](../GOES-refactor-framework.md#architectural-consolidation) · [Protocol](../REAL-DATA.md#architectural-consolidation) · [Migration](../../migration.md)

## Revision and inputs

30 December 2026, Toronto. The clean starting checkout was `e803ccf901ec286956fea2abeae2e7c092121921` on `refactor/native-goes-zarr`. This record covers working changes after M03. The combined SHA-256 of the final package, tests, README and pyproject is `805cedf1c0f8ed90d0317cc3fe2ef73009a0d15b3656d756e2e7d5338ff49555`. From the repository root, reproduce it with

```bash
printf '%s\n' README.md pyproject.toml goesdatabuilder/*.py goesdatabuilder/zarr_store/*.py tests/*.py | LC_ALL=C sort | xargs sha256sum | sha256sum
```

**Question.** Can we retire the legacy pipeline and generic storage layer while preserving each original scan, its interpretation and every binding from a time or geographic query back to the source?

The six [Toronto THREDDS originals](../goes16-point-checks.csv) and [reference evidence](../evidence/netcdf-audit.csv) were already cached. Check each filename, length and SHA-256 before use. The source files, the [earlier publication](2026-12-30-publish.md#results) and the archived controls are read-only. There was no archive discovery, data acquisition, installation, production publication or change to the admission rule.

| Case ID | Orbital slot | Grid prefix | Group prefix | Physical slot |
|---|---|---|---|---:|
| G16-20170228-00 | GOES-Test | f969ccee | 775f7cdc | 0 |
| G16-20180629-18 | GOES-East | 6a9e78da | 2ed4283d | 0 |
| G16-20240628-04 | GOES-East | 6a9e78da | f36194d0 | 0 |
| G16-20240628-18 | GOES-East | 6a9e78da | f36194d0 | 1 |
| G16-20240628-19 | GOES-East | 6a9e78da | f36194d0 | 2 |
| G16-20250404-18 | GOES-East | 6a9e78da | f36194d0 | 3 |

The source digest identifies the revision. The group constrains both geometry and field declarations. The physical slot is local to the group in this inventory. Compare the 2018 and 2024 DQF definitions on a common grid. The platform alone cannot distinguish the 2017 Test grid from the East grid.

## What changed

- The package went from 23 Python files and 12,508 lines to 12 and 5,451, counting docstrings and recipe tables. It now defines one public class, `GOESMetadataCatalog`, for the related observation, band, quality and error tables. A private `_ScanHeader` retains inspected metadata after the source handle closes. The other operations use functions, xarray datasets and Zarr arrays.
- The [code map](../../migration.md#choose-the-operation) gives the replacement names. There is one writer for a packed field. Single-scan preservation and the time series builder share its schema and checks. The time series writer reads one pair at a time, checks the stored codes, and measures joint support from that same pair. A separate source comparison remains at publication. A changed or interrupted source must be revalidated.
- Native storage, geographic selection and explicit target geometry have separate contracts. The [invariants](../GOES-refactor-framework.md#representation-invariants) specify which indices, coordinates, definitions and masks must travel together. No default interpolation, categorical reduction or daylight filter was added.
- The previous append pipeline, configuration classes, YAML, schema, weight cache and generic Zarr builder were removed. Historical stores remain readable through xarray. `numcodecs`, `fsspec`, `tqdm`, `pyyaml` and `jsonschema` ceased to be direct requirements. Libraries can still provide transitive dependencies. The installed environment was unchanged.

## Environment

Local POSIX filesystem, Python 3.14.2 in the [existing environment](2026-12-29-group.md#commands-and-settings). The direct requirements resolved to xarray 2026.12.0, netCDF4 1.7.6, Zarr 3.5.0 with the cast-value codec, Dask 2026.11.0, pandas 3.1.2, NumPy 2.6.0, SciPy 1.18.1, Matplotlib 3.11.2 and Cartopy 0.26.0. The wheel was built offline with cached setuptools 84.2.1. It imported directly from the wheel on the Python path in a scratch directory.

The historical writer uses the dependencies already present in that environment. A fresh installation of the smaller package need not supply that writer's dependencies. Tests used the Agg backend, disabled external map features in the rendering control, limited the test interpreter's NetCDF chunk cache to 4 MiB and ran at reduced priority. Several checks overlapped. These are correctness checks only.

## Commands

Start from the repository root. Set `M03_ROOT` to the retained six-scan root. The scratch directory for this run was `m035/consolidate-twCVCd9R` inside the digest cache. Always create a new one on replay.

```bash
set -euo pipefail
export M02_CACHE="$HOME/.cache/goesdatabuilder/m01-a002273"
export M03_ROOT="$M02_CACHE/m02/publish-8mWIP4"
export M01_SOURCE="$M02_CACHE/5aa3d2811ce736b0648f8124ba17b75ed63355f05cbf08b2183a71372c1c07af/OR_ABI-L2-MCMIPF-M6_G16_s20241801800209_e20241801809529_c20241801810005.nc"
PY="$M02_CACHE/venv/bin/python"
export PATH="$M02_CACHE/venv/bin:$PATH"
export PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 OPENBLAS_NUM_THREADS=1 DASK_NUM_WORKERS=2
mkdir -p "$M02_CACHE/m035"
TMPDIR=$(mktemp -d "$M02_CACHE/m035/consolidate-XXXXXXXX")
export TMPDIR MPLBACKEND=Agg MPLCONFIGDIR="$TMPDIR/matplotlib" M03_LEGACY="$TMPDIR/geographic.zarr"
(cd goesdatabuilder-docs/refactor/evidence && sha256sum -c SHA256SUMS)
"$PY" -B -c 'from tests.reference import verified_inventory; print(len(verified_inventory()))'
sha256sum "$M03_ROOT/CURRENT.json" "$M03_ROOT"/generations/second/{manifest,prepared}.json > "$TMPDIR/published.sha256"
```

The previous writer and both baseline tests ran before removal. To reproduce without changing the checkout, extract the pinned revision in scratch space.

```bash
mkdir "$TMPDIR/baseline"
git archive e803ccf goesdatabuilder tests goesdatabuilder-docs/refactor | tar -x -C "$TMPDIR/baseline"
(
cd "$TMPDIR/baseline"
"$PY" -B -m unittest -v tests.test_legacy
"$PY" -B - <<'PY'
import os, shutil
from tests.test_legacy import GeographicBaseline
case=GeographicBaseline("test_geographic")
case.setUpClass()
try:
    case.setUp()
    case.test_geographic()
    shutil.copytree(case.dest,os.environ['M03_LEGACY'])
finally:
    case.doCleanups()
    case.doClassCleanups()
PY
)
```

Build, interrupt, recover, publish and compare in fresh processes. Use the same source paths and inventory labels as the previous root when comparing exact files.

```bash
trial="$TMPDIR/publication"
mkdir -p "$trial/generations"
nice -n 7 "$PY" -B -m tests.verify_resume "$trial/generations/second" field --prepare
nice -n 7 "$PY" -B -m tests.verify_publish "$trial" publish second
nice -n 7 "$PY" -B -m tests.verify_publish "$trial" compare second
nice -n 12 "$PY" -B - <<'PY'
import os
from pathlib import Path
from tests.reference import verified_inventory
from tests.verify_time_series import snapshot
old=Path(os.environ["M03_ROOT"]) / "generations/second"
new=Path(os.environ["TMPDIR"]) / "publication/generations/second"
a,b=snapshot(old),snapshot(new)
print('files',len(a),len(b))
diff=[k for k in a.keys() | b.keys() if a.get(k)!=b.get(k)]
print('differences',len(diff), sorted(diff)[:5])
assert a==b
print('reverified',len(verified_inventory()))
PY
sha256sum -c "$TMPDIR/published.sha256"
```

### Wheel and tests

Build in a separate tree. `setuptools_wheel` points to a previously downloaded local wheel with SHA-256 `ca140b45d5325a9478f880e351484f62fef15f336462e449ca0c03c873d589c2`. No package index is involved. Run the two explicit lists in separate processes. Together they cover discovery.

```bash
setuptools_wheel="$HOME/.cache/pip/http-v2/6/f/5/8/3/6f58315105f89fee1362c31502969537488db877c79a9478a63bd668.body"
sha256sum "$setuptools_wheel"
target=$(mktemp -d "$TMPDIR/wheel-XXXXXXXX")
echo "$target"
mkdir -p "$target"/{checkout,dist}
cp -R goesdatabuilder LICENSE README.md pyproject.toml "$target/checkout/"
(cd "$target/checkout"
PYTHONPATH="$setuptools_wheel" "$PY" -B -c 'from setuptools.build_meta import build_wheel;print(build_wheel("../dist"))' > "$target/build.log" 2>&1 || { tail -25 "$target/build.log"; exit 1; })
echo "$target" > "$TMPDIR/wheel-location"
mkdir -p "$target/goesdatabuilder-docs/refactor/runs"
cp -R goesdatabuilder-docs/refactor/{evidence,goes16-point-checks.csv} "$target/goesdatabuilder-docs/refactor/"
cp goesdatabuilder-docs/refactor/runs/2026-12-30-{full-disk-counts,illumination}.csv "$target/goesdatabuilder-docs/refactor/runs/"
cp -R tests "$target/"
(
cd "$target"
export PYTHONPATH="$(echo "$target"/dist/*.whl)"
run_wheel_tests() {
    /usr/bin/time -v nice -n 7 "$PY" -B -c '
import netCDF4, unittest, goesdatabuilder as g
assert ".whl/" in g.__file__
netCDF4.set_chunk_cache(size=4194304)
unittest.main(module=None)' -v "$@"
}
run_wheel_tests tests.test_analysis tests.test_catalog tests.test_full_disk tests.test_historical_zarr tests.test_reference tests.test_time_series_plan
run_wheel_tests tests.test_prepared tests.test_queries tests.test_write_scan
)
ruff check --no-cache tests goesdatabuilder
ruff format --no-cache --check tests goesdatabuilder
git diff --check
"$PY" -B -m pip check
```

Exercise the user examples in scratch space, with the original checkout used only for documentation. These blocks read the historical and published stores, write a disposable catalogue and compute a plan. They leave both stores alone.

```bash
export REPO="$PWD"
target=$(cat "$TMPDIR/wheel-location")
(
cd "$target"
export PYTHONPATH="$(echo "$target"/dist/*.whl)"
nice -n 10 "$PY" -B - <<'PY'
import os, re, sys
from pathlib import Path
import netCDF4, numpy as np
import goesdatabuilder as g
netCDF4.set_chunk_cache(size=4194304)
assert ".whl/" in g.__file__
assert not any("goesdatabuilder." + x in sys.modules for x in ("interpolation", "plotting", "composites"))
def blocks(path):
    return re.findall(r"```python\n(.*?)\n```", (Path(os.environ["REPO"]) / path).read_text(), re.S)
root = Path(os.environ["M03_ROOT"])
path = Path(os.environ["M03_LEGACY"])
exec(blocks("goesdatabuilder-docs/migration.md")[0])
assert point.CMI_C13.item() == 264.4740295410156
for block in blocks("goesdatabuilder-docs/observation_catalog.md"):
    exec(block)
exec(blocks("README.md")[2])
exec(blocks("README.md")[0])
np.testing.assert_allclose(series.values,[282.58342782,265.43795151,230.8397323],rtol=0,atol=1e-6)
exec(blocks("README.md")[1])
exec(blocks("goesdatabuilder-docs/analysis.md")[0])
print('Wheel examples passed',temperature.values.ravel(),flags.shape)
PY
)
```

## Results

### Packaging and test coverage

**All 49 tests passed across the wheel runs, with no skips.** The first batch passed 26 tests. The second passed 22 of 23 before the [scratch input correction](#failures-and-corrections). The six prepared tests then passed together. The union of passing test names matched all 49 test methods in the checkout. The package and test sources matched the final scratch copy.

All 12 Python files in the wheel matched the checkout byte for byte. The wheel's SHA-256 was `6e10f6421fcd7f80ab86474ad3a87b9aa2847f13102533be01abfe7430acab17`. Its metadata declared nine direct runtime dependencies and the optional Ruff development dependency. Loading the main package left interpolation, plotting and composite recipes unloaded.

The historical read, catalogue export and reload, source inspection, plan, orbital view, geographic queries, definition lookup and explicit analysis examples all ran from the wheel. The June Toronto native temperatures were 282.583428, 265.437952 and 230.839732 K. The local interpolation example returned 282.856643, 264.448184 and 230.845792 K and kept all three contributing flags per time.

Earlier source-tree discovery runs passed 44 and then 48 tests while consolidation was in progress. The final wheel includes the RGB correction. The two additional checks within existing tests cover incorrect field dtype and a missing orbital slot. Ruff 0.17.8 passed lint and formatting on the full package and tests. The installed environment passed `pip check`.

### Historical and native reads

Before removal, both old baseline tests passed. The second is an intentional append interruption that demonstrates an incomplete product. See [BASE-03](2026-12-29-m01.md#geographic-baseline-and-controlled-interruption). The specimen for LEGACY was generated separately by the successful path. Its 3 × 3 geographic grid uses the original 5 × 7 Toronto control window and C13 and C15. The [historical test](../../../tests/test_historical_zarr.py) checks the same product through plain xarray and refuses both overwrite and a nested native destination. The saved specimen's combined file digest was `801a3bbf6428e6678141bec525cafb270ee80e24d7dce8a6ad185b9a402def88` using `find . -type f | LC_ALL=C sort | xargs sha256sum | sha256sum` from its root. New writes can have different creation metadata.

| G16-20240628-18 request | Address | C13 in K | Quality |
|---|---|---:|---|
| Historical regional product | 43.65°, −79.38° | 264.47402954 | DQF 0 |
| Native selection | (638, 2545) at 43.65603563°, −79.37466786° | 265.43795151 | DQF 0 |
| Explicit local Delaunay example | 43.65°, −79.38° with three contributors | 264.44818352 | Three separate flags |

The original C13 code at (638, 2545) is 2861. The historical C15 value was 259.98492432 K with DQF 0. The last row is a requested calculation on decoded measurements in a specific window. There is no equivalence claim between either calculation and the historical encoding.

### Catalogue and addresses

The standalone and caller-owned catalogue inspections, CSV round trip, optional error table and isolated malformed files are covered by [CATALOG](../../../tests/test_catalog.py). All six source digests matched the trusted manifest. The [plan checks](../../../tests/test_time_series_plan.py) compare all pairwise grid and group memberships. Reversing discovery order preserves the assignments. Reversing a group's sequence and repairing every inverse entry still fails the time-order check. The remaining controls change the inventory, inverse slot and grid separately.

The [field tests](../../../tests/test_write_scan.py) supply a transposed 5424 × 5424 C13 field, a shortened field, byte flags with the CMI name and slot indices −1 and 1 for a one-slot group. The writer rejects each before assignment. Removing the orbital slot in a decoded header records an issue. The orbital reader rejects a missing label even when platform and time are known. No G18 or G19 imagery was used.

### Recovery and publication

A separate scratch root received an injected exit 75 after CMI_C01 and before DQF_C01 of the daylight scan. Three earlier receipts existed. The trial damaged the pending chunk and reversed discovery order. Restart rewrote exactly the 96 fields in the three pending scans. Replay wrote zero and retained all six receipts. All six revisions were eligible. No reflective band was removed. Daylight was descriptive throughout.

The published candidate and the earlier `second` generation matched byte for byte across **28,552 files**, including `verified.json`. Both prepared indexes had SHA-256 `74fd2040c93f386e5d05dc74c736b7b7d9c77a5f2262a78801931b2b49ba1beb`. Both pointer records named `second`. The original six filenames, sizes and digests were reverified after comparison.

The interrupted build started during consolidation, before the last module renames and additional validation. The subsequent publication and independent comparison ran in new interpreters. The [time series audit](../../../tests/verify_time_series.py) and [field comparison](../../../tests/verify_scan.py) compare the public packed and decoded views against signed NetCDF values. The new wheel tests exercise fresh single-scan and time series writes. This run covers one injected process exit. The earlier [RESUME](2026-12-30-resume.md), [PREPARED](2026-12-30-prepared.md) and [PUBLISH](2026-12-30-publish.md) records still own their broader fault matrices.

**Independent audit passed.** Each of the six scans contributed 32 fields × 5,424 rows × 5,424 columns. All 5,648,596,992 signed codes and missingness masks matched. Decoded quality flags matched exactly. The largest CMI deviation from the source conversion was 0.74755859375 source float32 ULP for 2017 and 1 ULP for each remaining scan. The audit also checked the revision keys, axes, declarations, bounds, catalogue, physical addresses and prepared ordering. The earlier publication's pointer, manifest and prepared index digests stayed unchanged.

### Queries and analysis

The [query checks](../../../tests/test_queries.py) reuse the immutable six-scan generation. East contributes five observations and Test one. Their Toronto windows retain 15 and 23 centres respectively. June's Ontario window has 100,266 included centres out of 109,395. Its first native address lies outside. The Toronto C13 series in the region and at the selected point agrees. The expected 05:00–17:59 gap on 28 June remains empty.

The [read accounting](2026-12-30-queries.md#read-accounting) separates opening from subset computation. For each open the integrity check read 28,543 files totalling 2,159,048,806 bytes. For either a point or a small box, the C13 pair across both slots used 12 science chunks totalling 1,505,342 bytes. These counts are specific to the local store and queries.

The bounded [analysis checks](../../../tests/test_analysis.py) exercise geometry, field definitions, RGB placement and vertex selection. Locating contributors for the explicit target used zero Zarr reads after creating the geographic window. The original DQF codes remain attached to their respective vertices.

## Failures and corrections

- The first equal-shape interpolation trial reused `latitude` and `longitude` as target dimension names. Those names also describe the source centres. Vectorised xarray selection could no longer distinguish them reliably. Separate `target_latitude` and `target_longitude` axes now allow the original centre coordinates to reconstruct the requested positions. Exterior targets have missing weights and addresses.
- The previous RGB path discarded the two-dimensional centres and forced the first row to the south. The Toronto control starts in the north. The rendering test failed on the old image path. It passed after drawing a mesh through the supplied coordinates. It checks the unchanged pixel order and displayed centres within 0.0001° on this small window.
- The first scratch copy for the wheel tests omitted the [full-disk reference counts](2026-12-30-full-disk-counts.csv) and [illumination table](2026-12-30-illumination.csv). The catalogue fault test raised `FileNotFoundError` for the counts. The other 22 tests in the second batch passed. After copying both inputs into scratch, `run_wheel_tests tests.test_prepared` passed all six tests on the same wheel. The commands above include both inputs from the start.
- Old configuration validation emitted a jsonschema deprecation warning. New builds have no such configuration path. Setuptools emitted warnings about the existing licence table and classifier. The wheel built successfully. No licence, version or release decision was made.

## Scope and next action

The [ledger](2026-12-30-consolidation.csv) retains the 26 agreed cases, with 18 passes and eight unrun. It updates evidence for LEGACY, CATALOG, GROUP, SERIES, BOX, DOMAIN and READS. The other rows retain their original revision and evidence. Neither the bounded geometry control nor the plot checks establish a derived product policy.

Review the [new interfaces](../../migration.md) before M04. Discuss how to preserve verification while reducing the cost of each open. RATE and DRIFT require a separate verified interval and agreed destinations. Keep historical products, published generations and their original environments available.
