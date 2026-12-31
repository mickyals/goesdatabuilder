# Selected storage and explicit interpolation

Working tree on `refactor/native-goes-zarr` from `2ced3e2b514c57cb6a7e3af18102a3cb70413bf4`. The [ledger](2026-12-31-representation.csv) carries forward the [previous 20 passes](2026-12-30-precision.csv) and adds DQF-01, DQF-02, GRID-01 and EQUIV-01. RATE and DRIFT remain unrun over the full interval. The [research handoff](../../native-handoff.md) explains the two timed builds and the separate checks for the receiving team.

## Question and controls

The [package description](../../../pyproject.toml) calls for native Zarr preservation and geographic selection through time with xarray. Test whether a different representation preserves the selected observations and whether explicitly requesting the same spatial estimate from original and stored arrays gives the same answer. CMI packing, DQF meanings, time and navigation are source declarations. Support, daylight fraction, encoded size and elapsed times are measurements. Band selection, representation, target location and contributor policy are research choices.

All scientific data are full-disk GOES-16 ABI-L2-MCMIPF observations from the [University of Toronto THREDDS collection](../REAL-DATA.md). The [six-source manifest](../goes16-point-checks.csv) and [July manifest](../intervals/g16-20240703-176.csv) own the original file URLs, IDs, UTC times and SHA-256 values. File addresses below are zero-based, in native row and column order. The original and prior published stores were read only. Fresh outputs used private local scratch.

| Key | Observation ID | Purpose |
|---|---|---|
| G16-20240628-18 | `3c31e389-8609-4cab-812a-97ddd1dd24d1` | Full and selected builds, flags, near-limb support, Toronto, Atlantic |
| G16-20170228-00 | `e73e9a3d-1d47-4c00-aab3-a7c881c4b272` | Same dimensions, different projection origin |
| G16-20240703-00 | `93ca80cc-7ea1-473b-bbef-01365efd79d6` | One complete July scan for the two benchmark paths |

## Representation checks

The [default recipe](../../../configs/build.yaml) preserves the existing 16 pairs. The [partial trial](../../../tests/test_storage_options.py) preserved C01, C13 and C15 and requested only C13 on retrieval. Science fields used chunks (1, 452, 452), shards (1, 904, 904), transpose (0, 2, 1), big-endian bytes, Blosc with Zstd level 3 and bitshuffle. The publisher verified the physical declarations and reread all six fields as signed codes from the original. The candidate contained one prepared revision, a known gap and exactly three measured band rows. Applying an independent retrieval subset left membership unchanged.

**Injected checks.** Interrupted a disposable write after one field. No receipt survived. Changed layout and selected bands were rejected. Recovery rewrote six fields and a second replay wrote none. Zeroing in-memory support counts for C01 retained the revision. Zeroing C13 then excluded it, while a reflective-only plan remained eligible. A late changed shard failed on computation. A separate small integer storage check deliberately omitted an all-zero inner chunk inside a present shard. The decoded values still matched. The index check rejected the missing chunk and accepted complete edge shards. These faults are separate from source observations.

The recipe selected a named StorePath on a MemoryStore. Transfer and reopening retained the requested pair, bounds and identity. The existing six-source publication transferred 28,553 objects to a separate memory-backed FsspecStore. Delayed damage, incomplete copy and ambiguous-write controls passed. A remote service was never contacted. The [S3 verification](../REAL-DATA.md#configured-store-checks) remains with the receiving team.

## Derived controls

The [tests](../../../tests/test_interpolation.py) use the [approved method and policy](../GOES-refactor-framework.md#bounded-spatial-interpolation). Source fields retain the native decode precision. Geometry and weighted sums use float64. A coefficient with magnitude at most 1e-12 is treated as a boundary residual. Geometric coordinates must reconstruct within 1e-10 degrees. No redistribution follows a missing contributor.

**DQF-01.** Original C01 flags at A (402, 2151), B (401, 2152), C (401, 2151) are 0, 0, 2. At D (402, 2152) the flag is 0. Controlled weights (¼, ¼, ½) on A, B, C gave [historical code 1 instead of documented 5](2026-12-30-precision.md#historical-quality-control). The new result is `mixed` and has no unanimous instrument code. Replacing C with D gives `unanimous` with source category 0. No 5 is inserted into the instrument vocabulary.

**DQF-02.** The actual Delaunay controls use latitude 51.895–51.94 and longitude −92.985 to −92.925. Reopen netCDF4 with mask and scale disabled, inspect each returned address, reinterpret signed codes as unsigned and apply the source scale and offset. Compare the sum independently with those decoded values.

| Target latitude, longitude | Active source centres | C01 estimate | Quality |
|---|---|---:|---|
| 51.93, −92.965 | A, B, C | 0.983166238642 | mixed |
| 51.91, −92.94 | A, B, D | 0.877279120805 | unanimous 0 |

C15 at (680, 4500) preserved 241.874542236 K and flag 0 on a direct hit. At (681, 4502) the measurement stayed missing and flag 3 survived. The midpoint of the two measured vertices ignores the missing vertex. A positive weight of about 0.0001 on the missing vertex blocks the estimate. Missing and undeclared DQFs were injected in memory only. Both gave unresolved quality and incomplete support. Outside-hull and off-disk results were distinct and had no active addresses.

**GRID-01.** At Toronto (43.65, −79.38) the June native C13 centre at (638, 2545) gives 265.437958 K. The target estimate gives 264.448185853 K. On the original 2017 geometry it gives 272.914875791 K. A copied weight table from the other grid failed before either paired field was sampled. Edited method, target, source address, coefficient and crop also failed. Restricting the C01 window to longitudes from −92.97 removed C and put the mixed target outside the hull. A wider C15 window changed the previously incomplete (47.45, −1.45) estimate to 237.652959855 K. The domain matters even at a fixed target.

**EQUIV-01.** Compared original and newly opened Zarr at the two C01 targets, incomplete C15, Toronto C13 and the local Atlantic C13 target (15, −55). Exact xarray identity held for values, masks, flags, addresses, weights, decoded coordinates, times and bounds, policy, units and source identity after removing only the additional Zarr generation locator. Repeated against the new sharded publication from the offline wheel. The multi-time East check retained both flag vocabularies through their original group references.

## Atlantic selection

The [independent check](../../../tests/verify_regions.py) projects every source centre with pyproj, independent of the candidate search bounds. For G16-20240628-18 the box [north 30, west −105, south 0, east 0] contained **6,097,855** centres in half-open row range [1171, 2712) and column range [1162, 5407). Both layouts matched the full mask, DQF codes and missingness exactly. C13 agreed within one source float32 ULP. Geographic selection read no imagery before computation. The large region is a native selection. The separate interpolation check uses a local window only.

| June layout | Atlantic science reads | Atlantic bytes | Toronto science reads | Toronto bytes |
|---|---:|---:|---:|---:|
| Original Zstd | 80 | 9,147,629 | 2 | 261,639 |
| Selected, sharded Blosc | 20 | 7,975,427 | 4 | 1,772,562 |

The Toronto sharded point read two unique objects twice, including index-range access. Whole-object authentication precedes range delivery. These two layouts change several factors. They demonstrate access costs and correctness and cannot isolate a compressor effect.

## Failures and corrections

- The first exact NetCDF/Zarr comparison exposed missing time attributes and scalar image coordinates on the original view. Restoring them allowed the unchanged exact comparison to pass.
- An additional C15 edge control lay 0.0001 of the way from the valid centre toward the missing one. The third coefficient was about −6.13e-14. SciPy's default point-location tolerance classified the point outside before the coefficient check could run. Point location and coefficient cleanup now share 1e-12. The estimate is correctly incomplete. The valid edge midpoint remains measurable.
- The interruption test first used an exception handled by the CLI as an operating-system failure. It now injects a distinct runtime error. The first Store comparison dropped time bounds on the local expected side by selecting two data variables. Dropping only the unrequested fields preserved the coordinate on both sides. The corrected test compares the bounds as well.
- An initial read of the new scratch destination before publication correctly reported no published collection. A later ad hoc benchmark command referred to the wrong shell array, invoking the default six-source control. Stopped that scratch process before any receipt. Checked the manifest and one-hour selection in the replacement run's settings. The timings below exclude the abandoned attempt.
- The system journal recorded suspension from 00:28:00 to 09:35:47 Toronto time on 31 December. The Blosc build had published before sleep. Its separate reader crossed the suspension and was repeated after resume. The Zstd trial started after resume. The timing environment included concurrent regression work. No existing pilot or publication was modified.

## Regression coverage

All **85 distinct discovered test IDs** appeared in successful batches without skips. The grouped runs covered 39 native, planning, catalogue, source and historical tests, 29 CLI, query, index and analysis tests, six Store tests, the selected build and the option and interpolation checks. The last 14-test batch repeated the four analysis tests, included the new missing-inner-chunk guard, and reran the revised edge tolerance cases. A separate interpreter checked 941,432,832 signed codes in the single-scan round trip. Ruff lint and formatting, shell syntax, Git whitespace and both reference checksum sets passed. This is aggregate test coverage across the implementation and targeted reruns. The wheel replay was a separate focused check.

## Reproduction

Use the [store environment](2026-12-30-stores.md#environment-and-commands) with the existing offline cache, a fresh private scratch directory, `OPENBLAS_NUM_THREADS=1`, `DASK_NUM_WORKERS=2`, `PROJ_NETWORK=OFF` and the existing YAML extra. Python 3.14.2, Zarr 3.5.0, xarray 2026.12, SciPy 1.18.1 and PyYAML 6.0.5. Linux local POSIX on eCryptfs. No dependency change, installation, external transfer or cache eviction. Never use an existing output as scratch.

The package, recipe and test digest at wheel build was `993c05c8b422f9e06d0f7268da46c43af1e687d5982f840ffa7d0ff0cf060e64`. A subsequent shell-only change records a source-export marker if the launcher has no Git checkout. The final digest is `ecc909c61227cbc91767dad53a97d2b91ee7ff6c45a5827f2afbfcba7c476d6f`. Verified the preflight, manifest, output creation and code hashes in an isolated source export without starting a week run. Reproduce from the checkout root.

```bash
printf '%s\n' pyproject.toml configs/*.yaml goesdatabuilder/*.py goesdatabuilder/zarr_store/*.py tests/*.py tests/profile_week.sh | LC_ALL=C sort | xargs sha256sum | sha256sum
(cd goesdatabuilder-docs/refactor/evidence && sha256sum -c SHA256SUMS)
(cd goesdatabuilder-docs/refactor/intervals && sha256sum -c SHA256SUMS)
run_native_tests() {
    nice -n 10 "$PY" -B -u -c 'import netCDF4, unittest; netCDF4.set_chunk_cache(size=4194304); unittest.main(module=None)' -v "$@"
}
run_native_tests tests.test_prepared tests.test_write_scan tests.test_time_series_plan tests.test_catalog tests.test_full_disk tests.test_reference tests.test_historical_zarr
run_native_tests tests.test_cli tests.test_queries tests.test_publication_index tests.test_analysis
run_native_tests tests.test_store_publication
run_native_tests tests.test_storage_options
run_native_tests tests.test_interpolation
ruff check --no-cache goesdatabuilder tests
ruff format --no-cache --check goesdatabuilder tests
git diff --check
bash -n tests/profile_week.sh
"$PY" -B -u -m tests.verify_regions
```

For the sharded check use the selected example in the [README](../../../README.md#choose-bands-representation-and-backend) with `root` under scratch, `generation: day` and `sources` mapping label `day` to the verified daylight file. Build then publish. Repeat `tests.verify_regions` with `M041_ROOT` pointing to that new root. Keep that variable local to the check. The five-case wheel replay used the four single-day or geometry cases below and the invalid-recipe control. For the geometry case the 2017 grid comes directly from its original.

```bash
M041_ROOT="$TMPDIR/partial" run_native_tests \
  tests.test_interpolation.Derived.test_same_revision_both_formats \
  tests.test_interpolation.Derived.test_strict_support \
  tests.test_interpolation.Derived.test_actual_triangles \
  tests.test_interpolation.Derived.test_geometry_reuse \
  tests.test_cli.Recipe.test_invalid_recipes_create_nothing
```

The [offline wheel procedure](2026-12-30-consolidation.md#wheel-and-tests) used an isolated export of HEAD with the working changes and new files applied. The wheel SHA-256 was `05e85aa07e745b4e310da4b6deb9e2d7df178eedc29ec5b514cd8c1a5804dad4`. All 17 Python modules matched the checkout byte for byte. Imported the wheel outside the source tree. The existing setuptools warning about the TOML license table remains. No release metadata changed.

## July single-scan checks

Run from the repository root or the wheel test directory with the same tests, configs and refactor manifests. The full launcher is [reserved for the researcher](../../native-handoff.md#compare-compression-and-throughput-on-the-july-week). Its inventory preflight was run independently and checked 176 manifest entries and file sizes. Full-file hashes are checked during construction. A separate arithmetic test of the report used 176 counter labels, reversed verification order and known durations to check alignment, percentiles and the slowest rolling day. It gives no evidence about archive throughput.

```bash
arguments=(--manifest goesdatabuilder-docs/refactor/intervals/g16-20240703-176.csv \
           --cache "$HOME/.cache/goesdatabuilder/m042/g16-20240703-176" --hours 1)
for name in blosc build; do
    nice -n 10 "$PY" -B -u -m tests.profile_native "$TMPDIR/$name" "${arguments[@]}" --recipe "configs/$name.yaml"
    nice -n 10 "$PY" -B -u -m tests.profile_queries "$TMPDIR/$name" "${arguments[@]}"
done
```

Both trials used G16-20240703-00, full native shape (1, 5424, 5424), 16 pairs, 4,608 unsharded science objects, chunks (1, 452, 452), no filters, little-endian bytes and the same 1,412,149,248 packed science bytes. The [event rows](2026-12-31-scan-events.csv) retain timings, process counters and the nested timers. The source inventory, group and slot assignments, field lists and eligible decisions were compared between outputs. An independent sum of physical science object sizes reproduced each recorded byte count. The compression ratio excludes metadata, filesystem allocation and index bytes.

| Configuration | Encoded science bytes | Packed / encoded | Through preparation | Publication | Total |
|---|---:|---:|---:|---:|---:|
| [Zstd 0](../../../configs/build.yaml) | 298,368,899 | 4.733 | 91.240 s | 62.413 s | 153.654 s |
| [Blosc Zstd 3 with bitshuffle](../../../configs/blosc.yaml) | 272,060,822 | 5.191 | 116.431 s | 100.678 s | 217.109 s |

Blosc stored 26,308,077 fewer science bytes, a reduction of 8.82% on this scan. Each time exceeded the 120 s sustained-mean ceiling in this single-scan exercise. Shared overhead, machine load and trial order prevent a sustained rate or causal timing comparison. Keep the two independent source comparisons. The measurements include both calls to the full-disk illumination calculation. Profile that cost separately if the complete interval misses its target.

Independent readers checked the exact and empty intervals, Toronto reductions, bounded Toronto and Atlantic C13 estimates against the original, and the first Atlantic C13 box. The Atlantic mask again contained 6,097,855 centres. The reader fetched 80 science objects for that box, 8,980,802 bytes with Zstd and 7,830,736 with Blosc. Empty intervals read no imagery. The 127/128 boundary and longitudinal resource comparisons require the complete 176-hour run.

## Implementation review

- The build and verification use the existing slot planner, catalogue and publication protocol. Band selection does not introduce a second admission pipeline. The source remains a full MCMIPF file with all header declarations validated. Only selected pairs have science arrays and measured rows in a partial build.
- The recipe owns relative paths and a backend name. The caller owns the store and its lifetime. Loading the recipe for retrieval does not walk the original source directory.
- The geographic selector owns centre geometry. Both readers share the decoded view and derived operation. The netCDF4 comparator stays independent. Weights are checked in memory, with no persistent cache, interpolation job or extra native store.
- Scope remains local single-coordinator build and publication, caller-configured immutable copies, explicit bounded geographic interpolation and categorical evidence. No automatic time regularisation, production cutover, publication to an external service or historical rewrite occurred.
