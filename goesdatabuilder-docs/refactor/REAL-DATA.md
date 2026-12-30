# Real-data test protocol

**Source** — [University of Toronto THREDDS catalogue](https://redoak.cs.toronto.edu/thredds/catalog/datasets/GOES/catalog.html) → [GOES16 · ABI-L2-MCMIPF](https://redoak.cs.toronto.edu/thredds/catalog/datasets/GOES/GOES16/ABI-L2-MCMIPF/catalog.html). The example query is in Toronto, Ontario, Canada. Use UTC for scan times and zero-based row, column in file order.

**Acceptance rule.** Every scientific case in [acceptance.csv](acceptance.csv) names its real inputs. Use a verified cache, the original source or a recorded real extract where the case permits it. Report an unavailable required input as blocked. A mock, random array, successful metadata request, skipped test or download alone cannot pass a scientific case. Controlled corruptions, faults, query positions and weights supplement a real positive example. Identify the change explicitly and keep the source intact.

## Which data does a test use?

| Ledger scope | Required selection |
|---|---|
| daylight | G16-20240628-18, the [28 June 2024 18 UTC entry](https://redoak.cs.toronto.edu/thredds/catalog/datasets/GOES/GOES16/ABI-L2-MCMIPF/2024/180/18/catalog.html). Its observation time is 18:05:06.934811 UTC. |
| daylight+2017 | The daylight case plus G16-20170228-00, which has the same array shape and a different projection. MEANING may use the signed controls for the older scan. GRID-01 needs both original grids. |
| six | All six entries in the [source manifest](goes16-point-checks.csv), including both 2024 afternoon scans. Retain each source identity. |
| interval | Freeze an additional manifest from the same collection for the agreed slow period. Record expected UTC hours, actual entries, gaps and revisions before the run. A 24-hour subset of the 168-hour interval may serve as the matched pilot. Never count repeated files as additional hours. |

The [manifest](goes16-point-checks.csv) fixes the reference keys, original file URLs, observation timestamps, source IDs, SHA-256 digests and comparison points. An ID ending in 18 denotes the archive hour. Read the actual midpoint and bounds from the file.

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

### 3. Real contributors and controlled weights

DQF-01 takes the daylight C01 triplet `mixed_1, mixed_2, mixed_3` from the control file in order. The original flags are (0, 0, 2). Chosen weights (0.25, 0.25, 0.50) yield an integer mean of 1. A categorical rule that explicitly classifies mixed support gives 5. Use `unanimous_3` instead of the third pixel to obtain all zeros. Document the policy being checked. DQF-02 independently tests the actual target, triangulation, dispatcher and output. The controlled weights establish no frequency in production.

PAIR-01 uses row 681, columns 4501 and 4502 in the daylight file. Keep the code 3 on the missing C15 measurement. The mean of paired C13 minus C15 values is 5.652893 K. The difference of independent available-band means is 4.454544 K. Check contributors and flags first, then the unrounded calculation from the control records. The six-decimal values are for display.

## Reporting

Use the [plan](PLAN.md) to select cases. In a run copy of the ledger, supply the revision, exact command, environment, effective settings, case IDs and file evidence, result, deviations and next action. Use `pass`, `fail`, `blocked` or `unrun`. A missing required source blocks that case. Failed comparisons stay visible even when a later run succeeds. Only a run against the actual library can close a software case.
