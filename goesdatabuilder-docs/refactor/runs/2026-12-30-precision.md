# Source precision, statistics and paired support

## Revision and inputs

Working tree on `refactor/native-goes-zarr` from `d0ea71462b31c54c5df5c9204b8bfaba74de4492`, including the [YAML changes](2026-12-30-yaml.md). Use the [six University of Toronto THREDDS originals](../goes16-point-checks.csv), the existing [six-source publication](2026-12-30-index.md) and fresh private candidates. The [researcher decision](../GOES-refactor-framework.md#source-precision-in-time-series-readers) covers decoding in new and verifiable existing time-series groups. No scientific input, mask, flag dictionary, test tolerance or existing publication changed. The 176-hour performance work stays deferred.

## Why the previous reader missed the means

The [earlier comparison](2026-12-30-yaml.md#reader-review) failed STAT-01 on all six windows. The signed C13 codes were correct. Zarr JSON numbers kept the calibration values but lost the scalar types that determine how xarray applies the two arithmetic operations. At Toronto on G16-20240628-18, observation `3c31e389-8609-4cab-812a-97ddd1dd24d1`, code 2861 and flag 0 at (638, 2545) gave 265.43795151263475 K through float64 arithmetic and 265.4379577636719 K through the source's float32 arithmetic. A final cast left 13 of the 98 window values different.

For a controlled counterexample, change only the original C13 scale and offset to float64 in memory. The numbers remain equal. The group changes from `f36194d0…` to `3e04593e…`. A reader that always assumes float32 would misread this input.

## Reader and storage checks

New groups store each CMI field's scale and offset types in one group attribute. The [builder](../../../goesdatabuilder/zarr_store/build_time_series.py) gets them from the same header used to create the arrays. Publication compares those types against the fresh source header. The reader restores the scalars before calling `xr.decode_cf`. A caller requesting packed data skips that operation. Plain `xr.open_zarr` follows xarray's ordinary JSON interpretation.

The earlier groups have no such declaration. A trial reconstructed the original time references and applied the existing compatibility check under the float32 interpretation. All three identities matched. The [reader](../../../goesdatabuilder/zarr_store/open_time_series.py) uses that interpretation only on a match. The controlled float64 example keeps its original decoding on a mismatch. This test covers a uniform float32 legacy declaration. It cannot recover arbitrary mixtures of scalar types from old JSON.

At the exact G16-20240628-18 midpoint, the older published group needed 209 successful Zarr reads (218,258 bytes) and 44 index reads (518,520 bytes) to open. The [previous open](2026-12-30-index.md) used 177 and 12. The extra 32 band metadata objects added 368 bytes and 32 index reads added 399,936 bytes. Opening read zero science chunks. The Toronto C13 pair still used two science chunks. New groups carry the types in the existing header. These local observations establish no S3 latency or throughput.

## Results

All 74 distinct tests passed without skips across seven batches, including the six [store tests](../../../tests/test_store_publication.py) after correcting how the test counted science reads. Ruff and Git whitespace checks passed.

The [preparation tests](../../../tests/test_prepared.py) checked a new typed group, the signed packed view, rejection of a lossy declaration, a float64 control and the fallback for an older group with a different identity. The new copy on MemoryStore opened without the legacy check. The older generation retained all 28,553 keys on a memory-backed FsspecStore. Index reads used byte ranges and computing a selected flag detected both missing and changed chunks.

[STAT-01](../REAL-DATA.md#2-a-statistic-and-its-support) matched every signed source code, selected centre and decoded C13 value at the 98 included addresses. All selected DQFs were 0. Each equal-pixel mean with float64 accumulation matched the original reference exactly in the separate comparison. [Query tests](../../../tests/test_queries.py) also check units and departures. The mean at 18 UTC was 262.459511311849 K with a departure of 2.97844645182289 K at the Toronto address.

| Case | Included centres | C13 mean in K |
|---|---:|---:|
| G16-20170228-00 | 23 | 271.24230028235394 |
| G16-20180629-18 | 15 | 293.8580647786458 |
| G16-20240628-04 | 15 | 279.8016398111979 |
| G16-20240628-18 | 15 | 262.459511311849 |
| G16-20240628-19 | 15 | 233.3347391764323 |
| G16-20250404-18 | 15 | 286.0330118815104 |

[PAIR-01](../REAL-DATA.md#3-real-contributors-and-controlled-weights) matched the [control pixels](../evidence/control-pixels.csv). On row 681 only column 4501 supplied a C13 and C15 pair. Column 4502 kept C13 at 238.45993041992188 K, with C15 missing and DQF_C15 equal to 3. The mean paired difference was 5.65289306640625 K. Subtracting separate available-pixel means gave 4.4545440673828125 K. The fully observed control at (638, 2545) gave 5.21868896484375 K with both flags 0.

## Reproduction

Use the [store environment and test function](2026-12-30-stores.md#environment-and-commands) with PyYAML 6.0.5. Keep the six-source generation unchanged. Scratch for this run was `~/.cache/goesdatabuilder/precision-UMnTmIVX`. Repeat the [same window comparison](2026-12-30-yaml.md#reader-review) to compare with the earlier failure.

**Store test correction.** At [code digest](2026-12-30-yaml.md#commands-and-results) `6d1142b56cee73f7d99d6947719e6d262b2eec08cb8b9ad7db4745383bf84054` the first transfer suite passed five tests and failed its assertion about reads at open. Its predicate counted any chunk key containing `_C`. Tracing the original generation through a read-only LocalStore showed only `band_id_C01` through `band_id_C16` and the corresponding 16 wavelengths matched at open. During computation the two matching keys belonged to CMI_C13 and DQF_C13. The corrected test checks the exact native field names and requires one chunk from each requested field. Only test code changed. The final digest was `15d5c5b545c6f89c9340ef2e47f5c02d7397314330e992657e7cd991e7b64e96`.

The [offline wheel](2026-12-30-consolidation.md#wheel-and-tests) had SHA-256 `4858ec5ac13bbc71c16925e433eb6ffc23c2f850109b1fa3ecfee4effc23d310`. Its package sources matched the checkout. A separate interpreter imported the wheel from scratch and returned 15 daylight C13 values with dtype float32 and a float64 mean of 262.459511311849 K.

```bash
run_native_tests tests.test_prepared
run_native_tests tests.test_queries tests.test_publication_index tests.test_analysis
run_native_tests tests.test_cli
run_native_tests tests.test_write_scan
run_native_tests tests.test_time_series_plan tests.test_reference tests.test_catalog tests.test_historical_zarr
run_native_tests tests.test_full_disk
run_native_tests tests.test_store_publication
ruff check --no-cache goesdatabuilder tests
ruff format --no-cache --check goesdatabuilder tests
git diff --check
```

The following additional check compared all 16 CMI and DQF pairs at Toronto on each of the six originals. All 192 individual comparisons matched. It is a point check, with no claim of a new full-disk audit.

```bash
"$PY" -B -u - <<'PY'
from contextlib import ExitStack
import os
import netCDF4
import numpy as np
from goesdatabuilder import open_goes, select_geographic
from tests.reference import verified_inventory

sources = verified_inventory()
with ExitStack() as stack:
    views = {}
    for path, ref in sources.items():
        with netCDF4.Dataset(path) as nc:
            slot = nc.orbital_slot
            if slot not in views:
                ds = stack.enter_context(open_goes(os.environ["M041_ROOT"], orbital_slot=slot))
                views[slot] = select_geographic(ds, latitude=43.65, longitude=-79.38).compute()
            view = views[slot]
            sample = view.isel(time=view.source_sha256.values.tolist().index(ref["file_sha256"]))
            i, j = int(ref["row_0"]), int(ref["column_0"])
            assert (sample.row.item(), sample.column.item()) == (i, j)
            assert sample.observation_id.item() == nc.id
            for band in range(1, 17):
                for field in ("CMI", "DQF"):
                    name = f"{field}_C{band:02d}"
                    expected = nc[name][i, j]
                    actual = sample[name].item()
                    if np.ma.is_masked(expected):
                        assert np.isnan(actual)
                    else:
                        assert actual == expected.item(), (name, actual, expected)
            print(ref["case_id"], i, j, "all 16 CMI and DQF pairs matched")
PY
```

## Legacy YAML check

At the final code digest above, the archived default exited with status 2 and `Recipe requires exactly root, generation and sources`. Only the input YAML remained in the disposable directory. The five CLI tests independent of the original file also passed on repeat. This checks rejection and leaves the earlier successful native builds and [historical geographic read](2026-12-30-consolidation.md#historical-and-native-reads) as separate evidence.

At `e803ccf`, trace `Config` in `goesdatabuilder/utils/config.py`, `get_nc_files` in `data/goes/multicloud.py`, and `initialize_regridder`, `initialize_store` and `process_single_observation` in `pipelines/goesmulticloudpipeline.py` under the package. The orchestrator forced `chunk_size=-1` for input and appended regridded fields. The store builder used array presets in `store/zarrstore.py`. A setting appearing in the old default alone does not establish its effect. See the [migration table](../../migration.md#migrating-a-legacy-yaml-file).

```bash
legacy=$(mktemp -d "$TMPDIR/legacy-yaml-XXXXXXXX")
git show e803ccf:goesdatabuilder/configs/default.yaml > "$legacy/default.yaml"
(
    export PYTHONPATH="$PWD"
    cd "$legacy"
    status=0
    "$PY" -B -m goesdatabuilder build default.yaml || status=$?
    test "$status" -eq 2
    test "$(ls -A)" = default.yaml
)
```

## Historical quality control

This separate diagnostic used the retired classifier at `e803ccf901ec286956fea2abeae2e7c092121921` and the verified daylight C01 field. The four signed codes in row order from (401, 2151) were 3239, 3130, 2653 and 2562. Their flags were 2, 0, 0 and 0. Use the [controlled weights](../GOES-refactor-framework.md#4-a-quality-flag-is-a-category), bypassing geometry so only the classifier varies. The retired method returned 1 for (0, 0, 2) and 0 for (0, 0, 0). Its documented mixed rule would give 5 for the first triple. This reproduces a historical mismatch. The current code has no replacement derived classifier. DQF-01 and DQF-02 remain open for the intended product.

Run in an empty scratch directory from the checkout. The test uses the old implementation directly. The two target labels only provide output shape.

```bash
CASE=$(mktemp -d "$TMPDIR/quality-XXXXXXXX")
(
set -euo pipefail
git archive e803ccf goesdatabuilder/{regrid/geostationary.py,data/goes/multicloudconstants.py,utils/grid_utils.py} | tar -x -C "$CASE"
cd "$CASE"
"$PY" -B - <<'PY'
import os, hashlib
from pathlib import Path
import netCDF4
import numpy as np
from goesdatabuilder.regrid.geostationary import GeostationaryRegridder
source=Path(os.environ['M01_SOURCE'])
with source.open('rb') as f:
    assert hashlib.file_digest(f,'sha256').hexdigest()==source.parent.name
with netCDF4.Dataset(source) as nc:
    nc.set_auto_maskandscale(False)
    flags=nc['DQF_C01'][401:403,2151:2153]
    codes=nc['CMI_C01'][401:403,2151:2153]
    print(nc.id, flags, codes)
obj=object.__new__(GeostationaryRegridder)
obj._target_lat=np.array([0.])
obj._target_lon=np.array([0.,1.])
obj._source_coord_mask=np.ones(4,dtype=bool)
obj._vertices=np.array([[2,1,0],[2,1,3]])
obj._mask=np.zeros(2,dtype=bool)
obj._weights=np.array([[.25,.25,.5]]*2,dtype='f4')
print('triples',flags.ravel()[obj._vertices])
print('actual',obj._classify_dqf_2d(flags))
PY
)
```
