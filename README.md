# GOESDataBuilder

Build time series from local GOES ABI-L2-MCMIPF NetCDF files and work with them in xarray. Each scan retains the full geostationary disk, original packing, time bounds and source identity. Store all 16 CMI/DQF pairs by default or select the bands for a particular build. Geographic queries select the original pixels.

## Installation

Use Python 3.12 or later. Build and verify on a local POSIX filesystem. You can then [copy a published generation to a Zarr Store](#copy-a-published-generation-to-a-zarr-store) and query it at its immutable prefix.

```bash
python -m pip install .
```

## Build from YAML

Install the optional PyYAML extra with `python -m pip install '.[yaml]'`. Edit [configs/build.yaml](configs/build.yaml) to point to your local NetCDF directory. Paths are relative to the YAML file. For an older pipeline configuration, see [Migrating a legacy YAML file](goesdatabuilder-docs/migration.md#migrating-a-legacy-yaml-file).

```yaml
root: ../output/goes
generation: first
sources: ../data/scans
```

From the checkout root, build the native Zarr groups and prepare the time series. Repeat the same command to resume an interrupted candidate.

```bash
python -m goesdatabuilder build configs/build.yaml
```

The candidate is in `output/goes/generations/first`. To independently verify it against the originals and switch the local publication, run

```bash
python -m goesdatabuilder publish configs/build.yaml
```

Use `root = "output/goes"` in the [xarray examples](#select-a-native-region-through-time). Keep source files available through publication. A changed inventory requires a new generation name. For object storage, [pass your configured Zarr store](#copy-a-published-generation-to-a-zarr-store) to `copy_generation` in Python.

A directory includes every `.nc` file recursively, labelled by its relative path. The YAML command ignores catalogue CSVs and infers no missing hours. To identify expected observations and gaps explicitly, replace the `sources` line with a mapping.

```yaml
sources:
  scan-1: ../data/scans/first.nc
  missing-hour: null
  scan-2: ../data/scans/second.nc
```

Use literal `null` only for a known gap. Blank values, duplicate labels and missing files stop the command. Quote labels that look like dates, numbers or booleans. Each distinct source revision occupies one slot, ordered by the observation time stored in the file.

### Choose bands, representation and backend

The minimal recipe above uses all bands and the original Zstd layout. The checked-in example builds all bands and reads C13. To build only C01, C13 and C15 and examine C13, set these optional keys in the same recipe.

```yaml
build_bands: [1, 13, 15]
read_bands: [13]
backend: local
encoding:
  chunks: [1, 452, 452]
  shards: [1, 904, 904]
  filters: [{name: transpose, order: [0, 2, 1]}]
  serializer: {name: bytes, endian: big}
  compressors: [{name: blosc, cname: zstd, clevel: 3, shuffle: bitshuffle}]
```

```python
from goesdatabuilder import load_recipe

recipe = load_recipe("configs/build.yaml")
with recipe.open(orbital_slot="GOES-East") as east:
    print(east)
```

A build always stores matching CMI and DQF. Omit `read_bands` to open every built pair. Changing retrieval leaves preparation and membership untouched. A missing requested band is an error. With Python, pass the same `bands=` and `encoding=` to `plan_time_series`, `build_time_series` and `publish_generation`. Choose `bands=` independently in `open_goes` and the group readers.

Encoding applies to the science fields. Chunks and optional shards are ordered by time, y and x. Each must span one observation so recovery can replace it independently. A shard must contain an integral number of chunks along each axis. Use `shards: null` for unsharded storage. Options include a reversible transpose or no filters, bytes in little or big endian order, and a compressor list with `zstd`, `blosc`, `gzip` or `crc32c`. Use `compressors: []` to leave bytes uncompressed. Select a fresh generation for changed construction settings. The publisher compares actual declarations and all packed codes against the requested layout and source. The reader authenticates entire physical objects, including shards, before serving byte ranges.

Build and verify locally. For a second destination set `backend: lab` and supply a configured Zarr Store or StorePath under that name. Keep credentials outside the recipe. The caller must reserve an empty prefix for the copy. Both methods require the generation named in YAML.

```python
stores = {"lab": configured_store_or_prefix}
recipe = load_recipe("configs/build.yaml")
recipe.copy(stores=stores)  # once, after local publication
with recipe.open(stores=stores, orbital_slot="GOES-East") as east:
    print(east)
```

See the [colleague handoff and July comparison](goesdatabuilder-docs/native-handoff.md) for an end-to-end run.

## Select a native region through time

Start with a [published root](#publish-a-local-collection). This example uses the [six verified scans](goesdatabuilder-docs/refactor/goes16-point-checks.csv). Supply an inclusive UTC time slice when opening an indexed publication to limit the groups, coordinates and lazy arrays constructed for the query. Omit it to open the complete timeline and use ordinary xarray selections such as `east.sel(time="2024-06")`.

```python
from goesdatabuilder import open_goes, select_geographic

with open_goes(root, orbital_slot="GOES-East", time=slice("2024-06-01", "2024-06-30")) as june:
    volume = select_geographic(june, latitude=(42, 50), longitude=(-85, -74))
    print(volume.CMI_C13.dims)            # ('time', 'row', 'column')
    print(volume.in_region.sum().item())  # 100266 centres per scan
    series = volume.CMI_C13.sel(row=638, column=2545).compute()

    toronto = select_geographic(june, latitude=43.65, longitude=-79.38)
    print(toronto[["CMI_C13", "DQF_C13"]].compute())
```

The three June scans are at approximately 04:05, 18:05 and 19:05 UTC on 28 June. Gaps stay empty. The East research view selects G16 before 7 April 2025 15:10 UTC and G19 from that instant. The underlying groups retain all preserved observations.

- **Regions** use inclusive south/north and west/east bounds in degrees. A west bound greater than east crosses the antimeridian. The result is the smallest native rectangle enclosing the included centres. Use `latitude(row, column)`, `longitude(row, column)` and `in_region` to locate them.
- **Indices** retain zero-based source labels. In this example `.isel(row=0, column=0)` selects native (443, 2322), which lies outside the requested bounds. Measurements and flags there are masked in the view. Inside the region, missing CMI retains its own DQF.
- **Points** use the nearest centre on each scan axis. Compare `query_latitude` and `query_longitude` with the returned centre. Check `selection_status` for an exact tie, a request beyond the limb, a centre outside coverage or an empty box.
- **Definitions** can change with time. The 2018 and 2024 C13 quality vocabularies differ. A selected time carries its `platform_id`, `observation_id`, `source_sha256` and `group_id`. For original definitions, open the corresponding group in the pinned generation.

### Measurement precision

`open_goes` and the decoded prepared and published group readers restore the original CMI scale and offset types before xarray decodes the packed measurements. For a mean over a selected window, use `volume.CMI_C13.mean(("row", "column"), dtype="float64", keep_attrs=True)` to accumulate the already decoded temperatures in float64. The geographic mask excludes cells outside the window. Specify the support and weighting appropriate to your analysis.

New time-series groups record the types in their header. For an older group, the reader checks whether float32 packing reproduces its stored group identifier. This needs additional band metadata reads. A mismatch keeps the original reader behaviour. A direct `xr.open_zarr` call can decode JSON numbers at a different precision. Use `open_published_groups(root, decode_cf=False)` to inspect signed packed codes.

### Inspect a field definition in a local publication

```python
from pathlib import Path
import xarray as xr

with open_goes(root, orbital_slot="GOES-East") as east:
    scan = east.sel(time="2024-06-28").isel(time=1)
    path = Path(east.attrs["generation"]) / "groups" / f"{scan.group_id.item()}.zarr"
    with xr.open_zarr(path, decode_cf=False, consolidated=False, chunks=None) as group:
        print(group.DQF_C13.attrs["flag_meanings"])
```

## Build a time series

### Catalogue and file discovery

`discover_goes_files` accepts a NetCDF path, paths, a directory, a newline-delimited list or an exported catalogue. Directory discovery prefers `observations.csv`. Use `GOESMetadataCatalog().scan_directory(...)` to inspect all NetCDF candidates and report invalid filenames. The [catalogue guide](goesdatabuilder-docs/observation_catalog.md) covers caller-owned datasets, CSVs, support and coverage-start queries.

### Plan native groups

Use explicit labels and paths. The example reads the manifest from this checkout and the six original files from the [verified cache](goesdatabuilder-docs/refactor/REAL-DATA.md#reproduce-the-input-check). For your own inventory, supply your own mapping. Use `None` for a known gap.

```python
import csv
import os
from pathlib import Path

from goesdatabuilder import plan_time_series

cache = Path(os.environ["M02_CACHE"])
with open("goesdatabuilder-docs/refactor/goes16-point-checks.csv", newline="") as stream:
    scans = list(csv.DictReader(stream))
sources = {r["case_id"]: cache / r["file_sha256"] / Path(r["url"]).name for r in scans}
plan = plan_time_series(sources)
assert plan["inventory"] == {r["case_id"]: r["file_sha256"] for r in scans}
```

Each unique revision has one group and slot in this inventory. Repeated labels for identical bytes share that address. Conflicting revisions stop planning. Groups require matching geometry and field definitions. Slot order follows observation time.

### Measure full-disk support and daylight

The writer measures support while storing each pair. For a separate source audit, use `GOESMetadataCatalog().scan_files(sources.values(), measure_full_disk=True)` and call `full_disk_selection(plan)` on the result.

A default prepared observation requires all 16 pairs. A partial build requires only its declared pairs. Retain selected C01–C06 even when completely dark. Each selected C07–C16 needs at least one jointly observed pixel anywhere on the disk. Daylight fraction describes illumination. It never filters observations.

### Resume a native collection

Choose a new generation name and a dedicated root. The same call resumes an interrupted build with the same inventory. It checks all existing commitments before rewriting any unfinished slot. A changed plan or damaged completed slot stops the build.

```python
from goesdatabuilder import build_time_series

root = Path("output/goes")
name = "first"
candidate = build_time_series(sources, root / "generations" / name, expected=plan, prepare=True)
```

### Open a prepared collection

Preparation records membership by source digest. Excluded observations retain their native slots. A prepared time index can therefore differ from the physical slot. Keep the candidate unchanged while it is open.

```python
from goesdatabuilder import open_prepared_groups

with open_prepared_groups(candidate) as groups:
    for key, dataset in groups.items():
        print(key, dataset.time.values)
```

### Publish a local collection

```python
from goesdatabuilder import publish_generation

publish_generation(root, name, sources=sources)
```

Construction and preparation require no sample queries. New local publications add one [index file](goesdatabuilder-docs/refactor/GOES-refactor-framework.md#indexed-publication) to the generation. Its time records locate the scans. Its digests check the Zarr metadata and encoded chunks that each query reads, including delayed computations. Missing, damaged or misplaced science chunks raise an error. Older publications still use a full integrity check at open.

Publication independently checks the packed arrays, declarations, support and catalogue against the originals before switching `CURRENT.json`. Keep verified generations immutable and available to previous readers. Use a new name for a changed inventory. See the [publication protocol](goesdatabuilder-docs/refactor/GOES-refactor-framework.md#local-publication).

A direct filesystem or `xr.open_zarr` read bypasses these checks and can include excluded scans. Use `open_published_groups(root)` as a context manager to inspect the pinned directory and prepared groups without orbital precedence. A single orbital view requires a common native geometry and compatible decoded quantities. Use the groups separately when those differ.

### Copy a published generation to a Zarr Store

Pass an open Zarr 3 `Store` rooted at a **new, empty prefix reserved for one writer**. A `StorePath` inside an existing store also works. The source is the current local indexed publication. Keep that generation unchanged while the copy runs. The caller owns the store and its credentials.

```python
from goesdatabuilder import copy_generation, open_goes, select_geographic

prefix = copy_generation(root, destination)
with open_goes(prefix, orbital_slot="GOES-East", time=slice("2024-06-28T18", "2024-06-28T18")) as east:
    toronto = select_geographic(east[["CMI_C13", "DQF_C13"]], latitude=43.65, longitude=-79.38)
    print(toronto.compute())
```

For S3, your storage environment supplies the configured store. Pass it directly as `destination`, or bind a new prefix with `StorePath(destination, "runs/<unique-id>")`. A later reader can use a separately configured read-only store at the same prefix. These are the store object and store path forms of [Zarr StoreLike](https://zarr.readthedocs.io/en/stable/api/zarr/storage/#zarr.storage.StoreLike). Plain paths still identify local publication roots. No cloud client, credentials or endpoint configuration is needed in GOESDataBuilder.

The copy checks the local commitments and index, requires listing to reject occupied destinations, writes and reads back each object, checks index range access, and installs `verified.json` last. Budget for a full readback and many object requests. Readers use the prefix directly. They need ordinary reads and byte ranges for `index.bin`. Keep the store open through delayed computation. `open_published_groups` yields a `StorePath` for catalogue access.

An empty-prefix check cannot lock a bucket. Enforce single-writer access and immutability at the destination. An interrupted transfer may leave objects. Preserve the prefix for diagnosis and use a fresh one for a retry. If the final write timed out, check the seal and reopen the original prefix before deciding to retry. No remote latest pointer, overwrite, cleanup or automatic retry is performed. Live S3 service behaviour requires a separate check on the intended backend.

### One native scan

`write_native_scan(source, destination)` writes one packed observation to a new local Zarr store for independent inspection. Use `read_native_point(ds, 13, latitude=43.65, longitude=-79.38)` with a decoded single-scan dataset. For a collection, pass the original NetCDF paths directly to the builder.

## Explicit interpolation and analysis

The [Delaunay example](goesdatabuilder-docs/analysis.md) locates source contributors for an explicitly requested target. Call `interpolate(window, band, weights)` explicitly for an estimate with categorical quality, contributors, status and provenance. Use `open_native_scan` to apply the same operation to an original NetCDF. See also the [composite recipes](goesdatabuilder-docs/composites.md) and [plotting guide](goesdatabuilder-docs/plotting.md).

## Reference

- [Migration and code map](goesdatabuilder-docs/migration.md)
- [Mathematical framework and representation invariants](goesdatabuilder-docs/refactor/GOES-refactor-framework.md#representation-invariants)
- [Real-data checks](goesdatabuilder-docs/refactor/REAL-DATA.md) and [current handoff](goesdatabuilder-docs/refactor/PLAN.md)
- [MIT licence](LICENSE)
