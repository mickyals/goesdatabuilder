# Real-data test protocol

**Source** — [University of Toronto THREDDS catalogue](https://redoak.cs.toronto.edu/thredds/catalog/datasets/GOES/catalog.html) → [GOES16 · ABI-L2-MCMIPF](https://redoak.cs.toronto.edu/thredds/catalog/datasets/GOES/GOES16/ABI-L2-MCMIPF/catalog.html). Full-disk tests cover the complete source arrays. Toronto is one navigation control. Use UTC for scan times and zero-based row, column in file order.

**Acceptance rule.** Every scientific case in [acceptance.csv](acceptance.csv) names its real inputs. Use a verified cache, the original source or a recorded real extract where the case permits it. Report an unavailable required input as blocked. A mock, random array, successful metadata request, skipped test or download alone cannot pass a scientific case. Controlled corruptions, faults, query positions and weights supplement a real positive example. Identify the change explicitly and keep the source intact.

## Which data does a test use?

| Ledger scope | Required selection |
|---|---|
| daylight | G16-20240628-18, the [28 June 2024 18 UTC entry](https://redoak.cs.toronto.edu/thredds/catalog/datasets/GOES/GOES16/ABI-L2-MCMIPF/2024/180/18/catalog.html). Its observation time is 18:05:06.934811 UTC. |
| daylight+2017 | The daylight case plus G16-20170228-00, which has the same array shape and a different projection. MEANING may use the signed controls for the older scan. GRID-01 needs both original grids. |
| six | All six entries in the [source manifest](goes16-point-checks.csv), including both 2024 afternoon scans. Retain each source identity. |
| interval | Use the frozen 176-hour manifests from the same collection. Record expected UTC hours, actual entries, gaps and revisions before the run. Never count repeated files as additional hours. |

The [manifest](goes16-point-checks.csv) fixes the reference keys, original file URLs, observation timestamps, source IDs, SHA-256 digests and comparison points. An ID ending in 18 denotes the archive hour. Read the actual midpoint and bounds from the file.

## Hourly interval caches

Use the [interval commands](runs/2026-12-30-intervals.md#offline-checks) for the two additional GOES-East G16 ABI-L2-MCMIPF collections. Each manifest covers 176 successive UTC **archive hours**. Preserve every label even if no scan is listed. Keep the six earlier controls and their checksums separate.

| UTC archive hours, endpoints inclusive | Present | Gaps | Use |
|---|---:|---:|---|
| [3 July 2024 00 through 10 July 07](intervals/g16-20240703-176.csv) | 176 | 0 | Complete interval with day and night |
| [4 September 2024 00 through 11 September 07](intervals/g16-20240904-176.csv) | 166 | 10 | Real missing hours and two scans omitted by an older metadata extraction |

1. Verify [the interval checksums](intervals/SHA256SUMS). For a present hour, `catalog_xml` identifies the hourly catalogue. Match its dataset ID, path, filename and HTTPServer service to `url`. For a gap, the URL of the **daily** catalogue is recorded instead. Check for an absent hour link and a 404 from its hourly catalogue. A failed transfer, absent local file, changed source or unreadable catalogue blocks verification. Keep any discrepancies separate from the frozen inventory.
2. Resolve each original under `~/.cache/goesdatabuilder/m042/<manifest stem>/<file_sha256>/<original filename>`. Follow the [input check](#reproduce-the-input-check) when acquiring an absent file. The digest fixes the downloaded revision. The two raw control columns are the original signed codes at Toronto (638, 2545) on this grid. They do not determine membership.
3. Run the [offline verifier](../../tests/verify_interval.py) for each interval. It passes a path for every present hour and `None` only for an explicit gap. Check the complete file hashes, source identities, actual times and bounds, and the two directions of the revision-to-slot mapping. Planning alone does not establish pixel support.
4. Run the September trial in a fresh private directory. The 24 labels from 8 September 21 through 9 September 20 span all ten gaps. Check packed writes, completion, per-band joint counts against direct reads of the originals, prepared decisions and publication. Compare the returned Toronto pair, identity and timestamp for each observation. Query each missing hour separately and require zero times and zero science chunk reads.
5. Run the [September xarray checks](../../tests/test_sampling.py) against the frozen manifest and a verified gap publication. Test the 176-hour schedule independently of image access. Compare every actual timestamp and gap against the expected inventory. From midnight, a four-hour stride must give 44 positions with gaps at 04 and 16 UTC on 9 September. A four-hour window starting at 04 UTC instead selects 06:25.
6. For the 24-hour trial compare every source ID and revision, then verify the selected times, bounds, paired Toronto missingness and the 08:05 Atlantic C13 and DQF against the original. Scheduling may read coordinates but must request zero science objects. Report the manifest and image populations separately.

For the [local retrieval comparison](../../tests/verify_regions.py), select the Toronto point and `ATL_BOX = [30, -105, 0, 0]` in north, west, south, east order. Pass `latitude=(0, 30)` and `longitude=(-105, 0)` to `select_geographic`. Use the same daylight scan and C13 pair. Check the box against inverse projection of all native centres and the original signed fields. Time opening, selection and computation separately. The interval and retrieval checks do not by themselves satisfy RATE or DRIFT.

## Reproduce the input check

1. Use [source-checks.csv](evidence/source-checks.csv) to open the hourly catalogue XML for the case. Match the full dataset path and filename against the manifest. Follow its HTTPServer service for the original NetCDF bytes. Use the recorded OPeNDAP subset URL for independent spot checks.
2. Prefer an existing read-only cache keyed by digest outside Git. On first acquisition download to a temporary path. Check transfer completion, file type and SHA-256 against the manifest before promoting the file to the cache. Resume an interrupted transfer only against the same source. A hash mismatch blocks the run pending investigation. Never replace a fixed expected digest automatically.
3. Check the original ID, instrument, sector, observation time and bounds, geometry and field definitions. A new provider revision is separate evidence. Keep its URL and measured digest and resolve the difference with the researcher before changing a reference.
4. For small tests, verify the bundled extracts against [the evidence digests](evidence/SHA256SUMS) and join on the case ID and zero-based indices. Full ingestion, storage, recovery and performance checks must open original files. Run network acquisition separately from normal test collection.

From the repository root on a system with GNU coreutils, verify the bundled records offline.

```bash
(cd goesdatabuilder-docs/refactor/evidence && sha256sum -c SHA256SUMS)
```

For a cached original, run `sha256sum` on the actual NetCDF and compare its output with `file_sha256` in the manifest. The checksums cover the six evidence tables and the original-source manifest. Full scenes are intentionally excluded from the ZIP.

## Reference evidence from the 29 December review

| Record | Coverage and limits |
|---|---|
| [Original-file audit](evidence/netcdf-audit.csv) | Per-source byte count, digest and ID comparisons, time, grid and field compatibility groups. Each original has 32 science field headers. Hash equality covers the full file. The sampled numerical check covers selected cells only. |
| [Native grids](evidence/native-grids.csv) | The two measured fixed grids. Original packed x and y vectors each equal the integers 0 through 5423. Decode each axis with its own scale and offset. |
| [Field definitions](evidence/field-definitions.csv) | Selected native attributes for all 32 arrays in each strict group. Use the original header for the complete specification. Look up a case's storage group in the file audit. |
| [Native windows](evidence/native-windows.csv) | 223 actual pixel addresses with original C01, C13 and C15 packed readings and associated quality codes. All 1,338 codes were compared between the live OPeNDAP windows and the original NetCDF files. Centre coordinates and inclusion masks are derived. |
| [Control pixels](evidence/control-pixels.csv) | Eleven additional field and quality pairs, including the wrong-grid lookup, a transpose, fill, the mixed-flag example and band-dependent missingness. The column `channel` is a two-digit label. Blank decoded cells denote fill. |
| [Source checks](evidence/source-checks.csv) | Exact remote subset and metadata links, observation times and calculated point and box references. These are reproducible comparisons, independent of the package under review. |

The check used GDAL 3.10.3 multidimensional reads through the HDF5 driver to inspect the signed native storage, NumPy 2.2.4 for decoding and pyproj 3.7.1 with PROJ 9.6.0 for navigation. The audit used Python 3.13.5. These describe the audit environment and add no project dependencies. Several large transfers were interrupted and resumed. Only complete, matching files counted.

## Reproduce the scientific comparisons

### 1. Native codes and navigation

- Compare original signed packed codes by address first. Identify fill in the correct storage representation, respect the source unsigned convention and decode valid values with the field's own scale and offset once. Raw arrays, masks, flags and identities must agree exactly. Compare decoded values within one ULP of the source's decoded type.
- In the 2017 scan, C01 at (641, 3094) has code 0 with flag 2. At (0, 0) both signed fields contain −1. The [OPeNDAP byte for that flag](https://redoak.cs.toronto.edu/thredds/dodsC/datasets/GOES/GOES16/ABI-L2-MCMIPF/2017/059/00/OR_ABI-L2-MCMIPF-M3_G16_s20170590006095_e20170590016467_c20170590017037.nc.ascii?CMI_C01%5B0%5D%5B0%5D,DQF_C01%5B0%5D%5B0%5D) is 255. The service reports `_Unsigned=false` on DQF_C01 while its source HDF5 attribute reads `true`. The service metadata cannot establish the original signed storage convention. Preserve the native signedness and mask. Never promote 255 to a scientific category.
- Project the test longitude −79.38° and latitude 43.65° with the scan's ellipsoid, perspective height, sweep and origin. Decode the scan axes in float32, convert radians to projected metres using the height and minimise the distance on each axis independently. Check visibility first. Compare source indices and centres rounded to eight decimal places. Independently compare the science fields at those indices without going through the candidate selector.
- The 2017 result is (641, 3094). Using (638, 2545) in that file moves the answer to 93.87467° W with flag 0. Swapping the daylight indices yields 288.237 K with flag 0. Both must fail the location check.

### 2. A statistic and its support

Use C13 and the inclusive latitude range 43.60°–43.70° N and longitude range −79.45° to −79.30°. Invert the projection for each native centre. The 2017 sample window spans rows 639–644 and columns 3091–3098. Later windows span rows 636–640 and columns 2542–2548. These windows include a border. Select by the geographic condition and compare the complete key set against `in_box`. Expect 23 included centres in 2017 and 15 in each of the other five windows. All selected C13 codes have DQF 0.

Use float32 multiplication followed by float32 addition for source temperatures. Accumulate the equal-pixel mean in float64. Compare the aggregate within 0.000001 K against the recorded float64 reference after matching the keys and decoded float32 inputs. This example uses no area weighting. The daylight mean is 262.459511 K. Including its border gives 261.729681 K.

For the [source precision check](GOES-refactor-framework.md#source-precision-in-time-series-readers), compare the C13 support, flags and individual decoded values through the published orbital view against all six originals. Check each equal-pixel mean and point departure against the independent references. Exercise a newly built candidate, its publication and its configured Store copy separately. Use the [earlier publication](runs/2026-12-30-index.md) to test the branch without type declarations. Vary only the C13 packing scalar types in memory to test that identical numeric values cannot justify a float32 conversion. Preserve all existing stores.

### 3. Real contributors and controlled weights

DQF-01 takes the daylight C01 triplet `mixed_1, mixed_2, mixed_3` from the control file in order. The original flags are (0, 0, 2). Chosen weights (0.25, 0.25, 0.50) yield an integer mean of 1. A categorical rule that explicitly classifies mixed support gives 5. Use `unanimous_3` instead of the third pixel to obtain all zeros. Document the policy being checked. DQF-02 independently tests the actual target, triangulation, dispatcher and output. The controlled weights establish no frequency in production.

For the [31 December policy](GOES-refactor-framework.md#bounded-spatial-interpolation), use the [derived controls](runs/2026-12-31-representation.md#derived-controls). Retain the historical mismatch. The new result distinguishes mixed quality from a unanimous instrument category. Check direct hits, zero-weight neighbours, genuine small positive support, missing values, undeclared flags, visibility, hull membership and a change of domain. Repeat on original NetCDF and reopened native Zarr. A mismatched weight table from another grid must fail before sampling the pair.

PAIR-01 uses row 681, columns 4501 and 4502 in the daylight file. Keep the code 3 on the missing C15 measurement. The mean of paired C13 minus C15 values is 5.652893 K. The difference of independent available-band means is 4.454544 K. Check contributors and flags first, then the unrounded calculation from the control records. The six-decimal values are for display.

## Observation time and sampling

**Read-only review, 30 December 2026.** With the [GROUP environment](runs/2026-12-29-group.md#commands-and-settings) and the [RESUME revision](runs/2026-12-30-resume.md#revision-and-inputs), the six verified originals reproduced the [group assignments](runs/2026-12-29-group.md#sources-and-bindings) in reverse discovery order. G16-20240628-18 has coverage start 18:00:20.9 UTC and decoded observation time 18:05:06.934811008 UTC. The following interval distinguishes the two queries.

```bash
"$PY" -B - <<'PY'
from datetime import datetime, timezone
from goesdatabuilder import GOESMetadataCatalog, plan_time_series
from tests.reference import verified_inventory

sources = {r["case_id"]: p for p, r in verified_inventory().items()}
plan = plan_time_series(dict(reversed(sources.items())))
catalog = GOESMetadataCatalog().scan_files(sources.values())
start, end = [datetime(2024, 6, 28, 18, m, tzinfo=timezone.utc) for m in (4, 6)]
assert catalog.get_files_for_period(start, end) == []
obs = catalog.observations
ids = obs.loc[obs.time.between(start, end), "observation_id"].tolist()
slot = plan["slots"][plan["inventory"]["G16-20240628-18"]]
assert ids == [slot["observation_id"]] == ["3c31e389-8609-4cab-812a-97ddd1dd24d1"]
assert slot["slot"] == 1
PY
```

The [catalogue query](../observation_catalog.md#times-and-queries) uses coverage start by design. Opening the four compatible original files in plan order with `GOESMultiCloudObservation` and selecting `ds.sel(time=slice("2024-06-28", "2024-06-28"))` returned C13 shape `(3, 5424, 5424)` at approximately 04:05, 18:05 and 19:05 UTC. This checks the time coordinate and shape on NetCDF. Adjacent slots have irregular spacing. These sparse references say nothing about missing hours in the archive.

Repeat both queries on the unmodified prepared view. Expect the same three revisions for the day and only G16-20240628-18 for 18:04–18:06 UTC by observation time. The interval 05:00–17:59 UTC should be empty. Check exact stored times and bounds against each source. Round to microseconds only when comparing with the displayed manifest time. The daylight coordinate retains another 8 ns. These controls leave SERIES and READS open.

## Prepared timestep checks

**PREPARED uses an [index over native slots](GOES-refactor-framework.md#prepared-membership-over-native-slots).** The [catalogue run](runs/2026-12-30-full-disk.md) checks source inspection and selection. [RESUME](runs/2026-12-30-resume.md) checks an unfiltered native build. All six originals are eligible, so a reader ignoring the index would also return six. Test the unchanged inputs and controlled trials separately using the [GROUP environment](runs/2026-12-29-group.md#commands-and-settings). See the [PREPARED commands](runs/2026-12-30-prepared.md#commands).

Measure each of the 16 pairs over every native row and column. Count co-located non-fill CMI and non-fill declared DQF, including a measured CMI zero and declared nonzero flags. Inspect all 32 fields and preserve the original arrays. C01–C06 remain eligible even if a whole reflective band has zero pairs. Require positive counts on each of C07–C16. Unknown counts need inspection. Measure daylight separately using only Earth-facing centres, as specified in the [full-disk rule](GOES-refactor-framework.md#prepared-timesteps).

The [manifest](goes16-point-checks.csv) points and the two neighbouring pixels below test navigation, pairing and missingness. No point chooses which full disks are included.

| G16-20240628-18 control | Direct source evidence | Expected behaviour |
|---|---|---|
| Row 681, column 4501 | All 16 pairs present. C15 is 2314 with DQF 0. | Count one C15 pair. |
| Row 681, column 4502 | 15 pairs present. C13 is 2422 with DQF 0. C15 is signed fill −1 with DQF 3. | Keep the C13 reading and the C15 mask and flag. No C15 pair here. |
| Entire original | 23,046,007 C15 pairs across 5,424 × 5,424 addresses. | Include this full disk with the missing value at 4502 intact. |

From the repository root, reproduce the single-cell counts independently of the library selector. The final column lists bands without a pair and their signed measurement and flag codes.

```bash
"$PY" - <<'PY'
from netCDF4 import Dataset
from tests.reference import verified_inventory

for path, row in verified_inventory().items():
    case = row["case_id"]
    addresses = [(int(row["row_0"]), int(row["column_0"]))]
    if case == "G16-20240628-18":
        addresses += [(681, 4501), (681, 4502)]
    with Dataset(path) as ds:
        assert ds.id == row["observation_id"]
        ds.set_auto_maskandscale(False)
        for i, j in addresses:
            missing = []
            for b in range(1, 17):
                c, q = ds[f"CMI_C{b:02d}"], ds[f"DQF_C{b:02d}"]
                assert q.name in c.ancillary_variables.split()
                x, flag = int(c[i, j]), int(q[i, j])
                if x == c._FillValue or flag == q._FillValue or flag not in q.flag_values:
                    missing.append((b, x, flag))
            print(case, i, j, 16 - len(missing), missing)
PY
```

For software acceptance, hold the requested grid, mask, source revisions and quality rule fixed.

1. Compare the [independent full-disk counts](runs/2026-12-30-full-disk-counts.csv), source keys and selection reasons before export and after CSV reload. Check the [2017 zero with DQF 2](#1-native-codes-and-navigation). Reproduce the [illumination controls](runs/2026-12-30-illumination.csv) using independent navigation and solar position.
2. In separate disposable copies remove a band row, duplicate another, change a grid or rule and cross-link a DQF. These inputs cannot establish eligibility. Inject all-fill reflective pairs with the fields still present and verify retention. Confirm that a measured zero for C07 excludes a revision. Separate these controlled trials from the original observations.
3. Interrupt a write after CMI and before its DQF, then repeat after catalogue persistence. Recover with reversed input order and compare with a clean run. A partially written timestep with one observed cell must still fail completion. A faithfully copied all-fill field may be complete in native storage.
4. Reopen the prepared candidate in a fresh process. Establish the expected selection independently from the original signed arrays and declared flags, including for excluded revisions. Check the exact set of revisions, their order within each group and the inverse of each slot assignment. Compare time, bounds, grid, all 32 fields, masks, flag meanings, paired counts and completion evidence. Check the two pixel controls above. [PUBLISH](acceptance.csv) separately requires the previous generation to remain readable on failure.

### Distinguishing trial for PREPARED

In a disposable copy of G16-20240628-18, set only CMI_C07 to its declared signed fill code throughout. Substitute that copy for the original in the test inventory. Record its new digest, measure the arrays and reload the CSVs. Keep the original evidence intact.

- Require the copied revision to be excluded for C07 with its full native slot, catalogue and completion retained. Expect six physical revisions and five selected revisions. The four-member group selects slots 0, 2 and 3 in order G16-20240628-04, G16-20240628-19 and G16-20250404-18. Check the 19 UTC revision at prepared position 1 against its own data, time, bounds and source ID. Expect two June 28 observations and none in the narrow interval. Verify the raw group still contains the altered 18 UTC source, including its original DQF_C07 and its other 15 pairs of arrays.
- In a separate trial, retain a complete recording with C01–C06 and their DQFs set to fill on G16-20240628-04 as in the [catalogue test](../../tests/test_full_disk.py). Require all six eligible, all stored fields and verified completion, even where no pairs were observed.
- On a scratch catalogue alone, set C07 joint support to zero and the CMI missing count to the disk size. This plausible but false exclusion must disagree with the signed source reference. The changed CSV must also invalidate the prior receipt. A missing count is unresolved. Neither fault is evidence of a naturally unobserved band.
- Interrupt after CMI_C01, after CSV export before reload, and after catalogue persistence on the original inventory with preparation requested. At each exit require no prepared index. Truncate a pending CSV in the export trial. Restart in reverse order and require byte equality with the clean candidate, including the index. Refuse a changed decision, an absent receipt or a partial index. A restart after the final native receipt can finish preparation without rewriting science data.

## Whole-timestep recovery

Run the [RESUME commands](runs/2026-12-30-resume.md#commands) with the six verified originals in disposable local directories. Preserve the same frozen group and slot inventory in all trials. The interrupted source is G16-20240628-18 at slot 1 in the four-member group.

1. Establish a clean native comparison. Reopen it independently and compare every source code, mask, decoded value, flag vocabulary, source binding, time, axis, scan-specific attribute and keyed catalogue record. Use exact packed equality and a one-source-ULP bound for CMI.
2. In separate builds exit the writer process immediately after CMI_C01 and after catalogue persistence. Require the first three completions to survive and the interrupted source to have none. Inject damage into one already-written chunk of that pending slot.
3. Start a fresh interpreter with reversed inputs. Require the interrupted 32 fields and the remaining two slots to be written. Preserve the first three slots. Replay again with field writes forbidden.
4. Compare every relative file key and digest with the audited clean result. Reject changed revisions before writing. Check the previous native single-source and geographic regressions separately.

A matching native build establishes recovery only. PREPARED requires the verified index and its independently checked xarray views. PUBLISH requires a reader-visible transition with a previous generation protected.

## Local publication checks

Use the [PUBLISH commands](runs/2026-12-30-publish.md#commands) in a new private root. Verify all six pinned NetCDFs. Change one inventory entry only. In the first generation explicitly set G16-20240628-18 to `None`. In the second supply the original at that label. This is a controlled gap in the trial inventory. It makes no claim about archive availability.

1. Prepare and publish the first generation. Keep it intact. Stop the second build after CMI_C01 in the daylight slot. Confirm the earlier 04 UTC slot is complete and the partial slot lacks DQF_C01 and a receipt. Refuse publication, preserve the pointer bytes and open the old generation successfully.
2. Resume in reverse order. On the private candidate alone, truncate one committed band table. Require refusal and a readable first generation, then restore the exact trial bytes. Separately try an internally consistent false C07 exclusion against the unchanged source.
3. Stop the publisher after it has synchronised the temporary pointer and before replacement. Reopen the first generation. Hold ordinary and Dask readers open across the retry. Read their pixels only after the switch. Require physical position 1 to retain the old 19 UTC time, ID, C13 code 2298, DQF 0 and associated catalogue. A new reader must instead see 18 UTC, code 2861 and DQF 0 at the same position. Require two and three June 28 scans respectively, with zero and one observations in the 18:04–18:06 UTC window.
4. For each advertised generation independently reopen packed and decoded views in a fresh process. Compare every physical and selected slot with its own verified source as in PREPARED. Require the same limits, exact metadata bindings and all expected chunk keys. Check the pointer and verification record against the prepared index. Preserve the previous generation throughout. No production switch is part of this trial.

## Orbital slot and geographic queries

Run [M03](runs/2026-12-30-queries.md#commands) against the verified six-source generation from [PUBLISH](#local-publication-checks). Use its stable local root and all six original NetCDFs. The [tests](../../tests/test_queries.py) recheck every digest before the first query. They never write to the generation. Use the [orbital slot contract](GOES-refactor-framework.md#orbital-slot-queries).

1. **SERIES.** Partition by the original `orbital_slot` and compare the selected revisions in manifest time order. Check source identity, platform, time bounds, group, source flags and calibration. Resolve the Toronto point once per geometry. Check the [navigation tolerances](#1-native-codes-and-navigation), the wrong 2017 address and the [three time windows](#observation-time-and-sampling). Reverse group traversal. Reject incompatible units or a reversed axis. Test the handover with controlled platform labels at the boundary and one nanosecond before. This is a policy test only.
2. **BOX.** Use the inclusive [reference box](evidence/native-windows.csv). Derive the minimum rectangle from the independent included addresses. Compare every centre at eight decimal places, the full mask, missingness and both C13 fields against direct NetCDF slices. Check the excluded corner and every included centre. Also request 42–50° N, 85–74° W. The independently projected East window spans rows 443–697 and columns 2322–2750 with 100,266 included centres. Compare its Toronto column through time with the point request.
3. **DOMAIN.** Use the daylight grid. Test a hidden target, a visible target snapping to an off-Earth centre, a genuine scan-axis tie, a box without centres and a box spanning the visible edge. Construct the midpoint test with the literal header radii. Verify [C15 fill with DQF 3 and C01 with DQF 2](evidence/control-pixels.csv) without moving to another pixel. A time slice with no scans must remain empty.
4. **READS.** Count the initial integrity reads separately. Trace local Zarr paths, byte ranges and bytes through the actual compute, including metadata. Compare the exact multiset of science paths with the reference addresses and physical slots. Both control windows fit in one 452 × 452 chunk per field per scan. Reject extra chunk requests, duplicated reads or unexpected partial ranges. Report decoded pair bytes separately. These are backend requests, with no inference about physical disk traffic or remote performance.

## Legacy CSV observations

The researcher supplied four local CSVs in `~/Downloads`. They are optional context outside Git. The [CATALOG record](runs/2026-12-29-catalog.md#results) gives the original row counts. These files describe a different inventory from the six verified originals. The following read-only comparisons on 29 December 2026 establish CSV contents only.

Group `band_statistics.csv` by `observation_id`. Of 109,209 IDs, 109,191 have 16 rows and 18 have 32 rows for 16 distinct bands. Every row reports `has_cmi=True`. For the examples below select a unique ID in `observations.csv` and count bands with a nonblank `mean_reflectance` or `mean_brightness_temp`. The legacy global quality file has no revision key. Never join it by row position.

| GOES-16 observation ID | UTC archive hour | Reported means |
|---|---|---|
| `09620275-0659-4435-9978-647eaa2b904d` | 13 March 2019 00 | 0 of 16 |
| `dea80fb2-aa27-45ab-8855-996cb58cff6f` | 22 November 2021 19 | 10 of 16, C07–C16 |
| `3c31e389-8609-4cab-812a-97ddd1dd24d1` | 28 June 2024 18 | 16 of 16 |

The suspected all-fill 2019 scan and the partially reported 2021 scan need their own verified originals to decide pixel support. Missing means alone cannot do so. The 2017 day 074 hour 09 GOES-16 entry in `validation_errors.csv` records `cannot convert float NaN to integer`. A failed extraction leaves support unknown. It cannot establish an absent observation. For competing hourly candidates, group `file_path` by parent directory. GOES-18 and GOES-19 each have two distinct IDs in 2025 day 205 hour 23. Preserve both until an explicit selection policy applies.

## Architectural consolidation

Use the same six verified originals and the previously published six-scan generation. Keep the original inputs and generation read-only. Follow the [consolidation commands](runs/2026-12-30-consolidation.md#commands) to create separate scratch outputs.

1. Generate a bounded geographic specimen with the historical writer at `e803ccf` from G16-20240628-18. Check the original axes, time, platform, fields, declarations and Toronto values through xarray. Refuse native writes over or inside this store.
2. Check both directions of the revision-to-slot mapping. Independently change the inventory, order and grid. Test transposed square fields, incorrect code types and out-of-range slots before assignment. Inject failures only in private candidates.
3. Stop a six-source build after a measurement and before its flag. Restart in reverse order, check the write count and replay, publish to a private root and compare every packed field and decoded view with the originals in a fresh process. Recheck the earlier generation separately.
4. Use the [Toronto centres](evidence/native-windows.csv) for an explicit bounded interpolation request. Give the target and source equal shapes but different coordinates. Check contributor addresses, reconstructed positions, hull membership and the absence of science reads while locating contributors. Keep flags separate. This check establishes geometry only.

Retain the prior ledger results for cases whose full protocol was not repeated. Report any failed controls and their corrections separately.

## Indexed publication checks

Follow the [offline commands](runs/2026-12-30-index.md#commands) with the six pinned originals, a new local POSIX root and a disposable copy of the previous five-scan generation. The archive and retained publications stay unchanged.

1. Build and prepare all six. Replay and check the write count. Keep the index out of construction. Verify the native codec metadata in every group. Reject a self-consistent catalogue with false support before installing a publication index.
2. Stop before pointer replacement, inspect the seal and retry. Repeat the [pinned reader controls](#local-publication-checks). Compare packed and decoded groups independently against every original. Repeat [SERIES, BOX, DOMAIN and READS](#orbital-slot-and-geographic-queries), including the different 2017 geometry.
3. Pass the original midpoint of G16-20240628-18 as both bounds. Check the revision, platform, group and Toronto pair. Trace data, Zarr metadata and index requests separately. Exclude a full commitment scan and per-scan source JSON reads from that open. Check the June interval and the 05:00 through 17:59 UTC gap on 28 June both at open and through xarray selection. Compute the empty point and box with zero science reads.
4. After opening, simulate a missing, changed or neighbouring DQF_C01 chunk at (401, 2151). Check against the original flag 2 and the same in-chunk position at column 1699 with flag 0. Reject each fault. Remove a metadata object from a read and truncate a private index copy. Exercise equal keys across page boundaries separately with integer addresses.
5. Compute C13 sum, mean, maximum and argmax together at Toronto for the three June instants. Compare with the independent point records and count physical reads. These tests establish correctness and request counts on this backend. RATE and DRIFT require a separate verified interval.

## Configured store checks

Use a verified local generation, a new destination and the caller's [configured store](../storage.md#copy-a-published-generation-to-a-zarr-store). Use [the transfer checks](../../tests/test_store_publication.py) on the six controls. Keep all fault injection in disposable destinations. No driver installation or live S3 access is needed for the local checks.

1. Exercise interruption immediately before a real `LocalStore` chunk replacement. Check that the slot has no receipt. Restart and require all 32 fields to agree with the source, the exact chunk addresses to be present, and the old temporary objects to survive outside the generation. Reject unrelated objects and missing keys. Publish and reopen.
2. Transfer to an empty prefix using ordinary Zarr Store operations. Compare the full key set with the original generation. Reopen using a separate read-only store, verify each group's membership, and select the exact G16-20240628-18 Toronto pair. Require index ranges, zero science chunks at open, two during computation, and no remote prefix scan during retrieval.
3. Reject occupied and read-only destinations. Simulate a bad readback and a lost response after a data write. Require no seal and no readable publication in either failed prefix. Retain the partial objects. Test a truncated index and missing or damaged delayed chunks separately. Keep earlier published data unchanged.
4. On an authorised S3-compatible service repeat the positive transfer and reader checks with that service's store. Confirm single-writer ownership, post-copy immutability, listing and range semantics, response-loss handling and a separately reopened reader. Record successful and retried operations, transferred bytes and time through readback and the final seal. No local test can establish those service guarantees.

## YAML construction checks

Use the [checked-in recipe](../../configs/build.yaml) in a separate directory with the verified G16-20240628-18 source under `data/scans`. Check the original ID and digest, 32 native fields, one slot, the prepared decision and absence of a reader switch until publication. Then check the published Toronto pair against the [source controls](goes16-point-checks.csv).

In a second recipe, use two labels for the same file and one explicit control gap. Keep all three labels, write one slot and require zero slot rewrites on replay. Remove just the gap before publication and require refusal. Restore it, publish, and reject a subsequent build at the sealed destination. Independently check duplicate keys, blank paths, unknown settings, invalid generation names, relative paths, reused basenames and an unavailable optional dependency. See the [commands and results](runs/2026-12-30-yaml.md).

## Local native throughput

**Deferred until near the end of the refactor.** Use [the offline benchmark](../../tests/profile_native.py) with a fresh root and all 176 expected hours of the [complete July inventory](intervals/g16-20240703-176.csv). Include every source and preserve atypical midpoints. Compare day and night without filtering. Record the slowest observed contiguous 24-hour block by mean commit time within the series, keeping all candidate hours in the overall rate. This identifies a relative maximum in the measured population. It cannot establish which part of the archive is slowest. Measure any authorised store transfer and remote retrieval separately.

Start with cached originals. Charge the public call's file hashing, header inspection, layout, all fields, support statistics, catalogue, durable receipts, membership, independent source comparison, indexing and final pointer switch. Divide by the number of distinct committed scans. Report construction through preparation separately from publication. Compare the total mean with the 60 s target and 120 s ceiling. Report commit and verification distributions separately. A fast inner write alone cannot pass RATE.

For DRIFT compare the first and last 24 commits in the complete series using median and linearly interpolated p95. Match independent verification rows by revision. Include memory, descriptors, object operations, bytes and retries. Do not add overlapping timers or treat process I/O counters as physical device traffic. Record settings and competing work. Keep network acquisition and sample retrieval out of the timed build. Reopen the published generation independently for point, box, empty, time boundary and reduction checks.

## Reporting

Use the [plan](PLAN.md) to select cases. In a run copy of the ledger, supply the revision, exact command, environment, effective settings, case IDs and file evidence, result, deviations and next action. Use `pass`, `fail`, `blocked` or `unrun`. A missing required source blocks that case. Failed comparisons stay visible even when a later run succeeds. Only a run against the actual library can close a software case.
