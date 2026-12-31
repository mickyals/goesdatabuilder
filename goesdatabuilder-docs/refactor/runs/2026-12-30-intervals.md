# GOES-East hourly caches and real gaps

## Inputs and boundaries

Working tree on `refactor/native-goes-zarr` from `c42d9454db3c6ff61120726ba82f7f31d52203d6`. The production package and storage settings are unchanged. The [protocol](../REAL-DATA.md#hourly-interval-caches) separates archive verification, planning, preparation, publication and retrieval. The [M04.1 ledger](2026-12-30-index.csv) retains 18 passes and eight unrun cases. Neither interval was selected from measured construction latency. RATE and DRIFT remain unrun.

The researcher requested a complete 176-hour cache and a second example with missing hours. Both are G16 on GOES-East, ABI-L2-MCMIPF, from the University of Toronto THREDDS archive. Each label names one expected UTC archive hour. Each present observation retains its own ID, actual midpoint, bounds and original bytes. Source URLs, catalogue checksums and file digests are in the two [pinned manifests](../intervals/SHA256SUMS). The file hashes are local first-acquisition measurements. They allow later byte comparisons without claiming a provider signature.

| Manifest | UTC archive hours, inclusive | Files | NetCDF bytes |
|---|---|---:|---:|
| [Complete](../intervals/g16-20240703-176.csv) | 3 July 2024 00 to 10 July 07 | 176 | 50,879,115,617 |
| [With gaps](../intervals/g16-20240904-176.csv) | 4 September 2024 00 to 11 September 07 | 166 | 47,931,499,782 |

### Selection and acquisition

The June candidate included a missing 2 July 17 UTC entry. The July interval starts at midnight after that gap. For September, [day 252](https://redoak.cs.toronto.edu/thredds/catalog/datasets/GOES/GOES16/ABI-L2-MCMIPF/2024/252/catalog.xml) listed 23 hours and [day 253](https://redoak.cs.toronto.edu/thredds/catalog/datasets/GOES/GOES16/ABI-L2-MCMIPF/2024/253/catalog.xml) listed 15. Each absent child catalogue returned HTTP 404. This establishes availability in the observed archive at acquisition. It does not identify the cause of any gap.

| UTC date | Absent archive hours |
|---|---|
| 8 September | 23 |
| 9 September | 01, 02, 03, 04, 05, 16, 17, 18, 19 |

The legacy `observations.csv` helped locate candidates. Two additional hours missing from it had metadata extraction errors in `validation_errors.csv`. For these two, the hourly catalogues identified original files. The IDs, times and sizes came directly from those files before freezing the September inventory. Each of the 342 present hours had a single listed dataset. Its ID and URL path matched the original filename under that hour. The HTTPServer service supplied the file.

The pre-transfer inventories in the two cache directories were fixed before each bulk transfer. SHA-256 for July was `8155006aac35b3f64a01f9c1e1628a1093fa14a83eeba79f9429ba2cdda9760e` and for September `a231ef25553b28abf30aa7fdc73815de2843e5f637053ff505cbb48d42376828`. These files do not replace the final manifests. Retain `catalogs/`, `logs/` and `receipts/` for the acquisition history.

Originals went through private temporary files with transfer length and content type checks. A resumed request required the same Last-Modified validator, HTTP 206 and the exact remaining byte range. The acquisition check covered the HDF5 signature, full SHA-256, original ID and filename, platform, orbit, instrument, sector, observation time within the archive hour and time bounds, 16 signed CMI and DQF pairs with matching 5424 × 5424 dimensions and ancillary links, and the Toronto raw C13 pair. Complete files became read-only under their digest directories. No source was rewritten to simulate a gap.

**Transfer failures and recovery.** Short responses, a connection reset, timeouts and DNS failures led to 20 retries across seven July files and 21 retries across nine September files. All 16 resumed files finished with an exact HTTP 206 range. The other 326 finished with HTTP 200. The final audit matched each cached XML digest, dataset path, local size, read-only mode and final response range or length. Both incoming directories were empty. The 342 IDs, URLs and file digests were distinct across 98,810,615,399 source bytes.

**Time and missing pixels.** Consecutive archive labels do not imply equal intervals between observations. On 8 July the 11 UTC observation occurred at 11:02:43.212839040. On 4 September the 05 and 16 UTC observations both have signed C13 and DQF values of −1 at Toronto. Both files are present. Those two observations were outside the 24-hour publication trial below.

## Offline checks

**Passed for both full intervals.** The package planner rehashed each source and checked compatibility. July assigned 176 revisions to 176 slots. September preserved ten explicit gaps and assigned 166 revisions to 166 slots. Both runs found one group, `f36194d02138b154e473556f8dae4997fe5172764942b9ebc87dc4b2a2923305`. The inventories, file hashes, IDs, filenames, platform, observation instants, bounds and slot references matched. These checks cover planning. The end-to-end trial below covers 14 of the 166 September observations.

Use the [existing environment](2026-12-30-index.md#environment-and-settings) at the repository root. The local publication uses Zarr 3, (1, 452, 452) science chunks, bytes, Zstandard level 0, no filters or shards, and a format 2 index. The data, download logs and disposable publication stay outside Git. Ordinary test discovery performs no acquisition.

```bash
set -euo pipefail
export M02_CACHE="$HOME/.cache/goesdatabuilder/m01-a002273"
export M041_ROOT="$M02_CACHE/m041/index-qC3nl20S/publication"
export M03_ROOT="$M041_ROOT"
export PYTHONDONTWRITEBYTECODE=1 OPENBLAS_NUM_THREADS=1 DASK_NUM_WORKERS=2 PROJ_NETWORK=OFF
PY="$M02_CACHE/venv/bin/python"
base="$HOME/.cache/goesdatabuilder/m042"
refs=goesdatabuilder-docs/refactor/intervals
(cd "$refs" && sha256sum -c SHA256SUMS)
for name in g16-20240703-176 g16-20240904-176; do
    cmp "$refs/$name.csv" "$base/$name/manifest.csv"
    nice -n 10 "$PY" -B -u -m tests.verify_interval "$refs/$name.csv" "$base/$name"
done
scratch=$(mktemp -d "$base/trial-XXXXXXXX")
nice -n 10 "$PY" -B -u -m tests.verify_interval "$refs/g16-20240904-176.csv" \
    "$base/g16-20240904-176" --gap-trial "$scratch/publication"
/usr/bin/time -v nice -n 10 "$PY" -B -u -m tests.verify_regions
```

The trial directory for this run was `trial-bG2y14BD`. The gap trial started as soon as its 14 files were verified. It used the corresponding 24 manifest rows in `trial.csv`, SHA-256 `a6f0b7c5579893666075602795e08e57c6d7d27bd5a6991795589908355f723f`. The command above selects those rows from the full September manifest. The verifier rejects an existing trial destination.

The trial CSV matched the header and selected rows of the final September manifest byte for byte. Both repository manifests matched their local copies. The verifier files had SHA-256 `ac35c9f63a3d70bdf25fe16ac1c9a74fb85cda5da7f67a87f0c4799f831f5d9c` for `tests/verify_interval.py` and `e847986431d44fefdf4030c071200578208c349c35b29f9371cf8a40b3bb5e7e` for `tests/verify_regions.py`.

## What a gap looks like

The [gap trial](../../../tests/verify_interval.py) processed 3,666,273,684 source bytes from 8 September 21 UTC through 9 September 20 UTC. The inventory retained 24 labels, ten mapped to `None`. All 14 files received native slots, completion records and eligible decisions. Each of the 224 band-level joint counts agreed with [independent signed source counts](../../../tests/full_disk_reference.py). Local publication checked the expected chunks and the packed fields against their originals. The SHA-256 of the prepared record was `935e84010ef2825516a8e4b29a4fc71d5b297cece551a41093438e8f1c591699`. The index digest was `73ba6dd279e466101dd7e5f737ea80519bf298048afa71a6844a7d70e1bcd27c`.

A fresh reader returned all 14 observation IDs, digests and original timestamps in order. All Toronto C13 values and flags matched their own originals. Querying each of the ten absent hours separately returned an empty point series with zero science chunk requests. The reader still needs metadata to describe an empty view.

| September UTC label | Physical slot | Actual observation UTC | Toronto C13 (K) | DQF | Full-disk joint C13 count |
|---|---:|---|---:|---:|---:|
| 8th 22 | 1 | 22:05:05.853570048 | 287.622600 | 0 | 3,881,493 |
| 8th 23 | — | — | — | — | — |
| 9th 00 | 2 | 00:35:05.855597952 | missing | 0 | 2,496,074 |
| 9th 01–05 | — | — | — | — | — |
| 9th 06 | 3 | 06:25:06.662137984 | 283.873948 | 0 | 23,046,362 |
| 9th 15 | 12 | 15:05:06.684962048 | 281.170001 | 0 | 23,045,610 |
| 9th 16–19 | — | — | — | — | — |
| 9th 20 | 13 | 20:05:05.883402880 | 289.036026 | 0 | 23,045,595 |

The two scans missed by the older extraction are `02e12ff5-fa6d-4a8d-af4c-039daf83b616` and `07330385-467b-4ed1-bbc2-a2a7385d8dac`. Their minimum C07–C16 joint counts were 3,012,756 and 307,580. Both qualify under the [full-disk rule](../GOES-refactor-framework.md#prepared-timesteps). At 00:35 the signed Toronto C13 code was −1 and its DQF was 0. The missing measurement remains visible with that flag. There is no observation at the intervening missing hours.

Reopen the retained private trial to see three timestamps and two nonmissing temperatures across nine archive hours.

```python
from pathlib import Path
from goesdatabuilder import open_goes, select_geographic

root = Path.home() / ".cache/goesdatabuilder/m042/trial-bG2y14BD/publication"
with open_goes(root, orbital_slot="GOES-East", time=slice("2024-09-08T22", "2024-09-09T06")) as east:
    point = select_geographic(east[["CMI_C13", "DQF_C13"]], latitude=43.65, longitude=-79.38).compute()
    print(point.to_dataframe()[["CMI_C13", "DQF_C13"]])
    assert point.sizes["time"] == 3 and point.CMI_C13.count("time").item() == 2
```

Five separate controls rejected a missing local input, a skipped hourly row, a present source relabelled as a gap, a wrong byte count and an unknown status. These tests changed only the in-memory rows or the cache lookup path. The 18 existing local query and publication index tests also passed.

```bash
nice -n 12 "$PY" -B -c 'import netCDF4, unittest; netCDF4.set_chunk_cache(size=4194304); unittest.main(module=None)' \
    -v tests.test_publication_index tests.test_queries
```

## Toronto and the Atlantic

The [region check](../../../tests/verify_regions.py) used the unchanged six-source publication and the exact G16-20240628-18 revision. Opening the 18 UTC hour took 2.208 seconds with zero science reads. The subsequent measurements include local request instrumentation. Each selection used just CMI_C13 and DQF_C13 on that open view. No science chunks were requested before computation.

| Request | Selection seconds, three runs | Compute seconds, three runs | Science chunks | Encoded science bytes | Index reads | Index bytes |
|---|---|---|---:|---:|---:|---:|
| Toronto | 0.179, 0.015, 0.018 | 0.055, 0.044, 0.044 | 2 | 261,639 | 11 | 79,126 |
| Atlantic | 5.329, 3.934, 4.048 | 0.929, 0.896, 0.597 | 80 | 9,147,629 | 248 | 765,424 |

For `ATL_BOX = [30, -105, 0, 0]` in north, west, south, east order, rows 1171–2711 and columns 1162–5406 contained 6,097,855 included centres in 6,541,545 cells. The box crossed four chunk rows and ten chunk columns per field. An independent pyproj inverse projection of every original centre matched the full inclusion mask and rectangle. The signed NetCDF slices agreed with the computed masks, flags and valid temperatures within one source float32 ULP. Toronto matched the existing control.

The checks ran during acquisition and the gap trial with no cache eviction. They measure local requests and elapsed time under that load. They cannot establish device traffic, standalone throughput or remote cost. The first benchmark attempt called `.item()` on a lazy revision coordinate. The corrected check loads that coordinate before obtaining its scalar value.

## Next action

Keep these inputs fixed for comparison. Establish which interval qualifies as slow from measured evidence. Profile the six controls first and keep acquisition, construction, independent verification, publication, opening, selection and computation separate. Compare matched 24-hour pilots before 168-hour trials. Report the count of committed scans and elapsed archive hours separately. The gapped trial supplies a correctness check. It supplies no sustained throughput estimate. The [store compatibility decision](../GOES-refactor-framework.md#zarr-store-compatibility) requires separate recovery and performance evidence for each backend. No remote writes or production changes were made.
