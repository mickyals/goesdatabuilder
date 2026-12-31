# GOES Data Builder

GOES Data Builder brings individual GOES ABI NetCDF scans together into time-indexed Zarr datasets for analysis and machine learning with xarray.

## Overview

The [native refactor](goesdatabuilder-docs/refactor/GOES-refactor-framework.md#collection-through-time) aims to store each full disk once in its original observation geometry, expose geographic selection through xarray and interpolate only on request.

- **Build a native time series locally.** [Plan compatible groups](#plan-native-groups) and [build or resume a collection](#resume-a-native-collection) of ABI-L2-MCMIPF files. Open each group with xarray to select observation times on its original `(time, y, x)` grid. [Single-scan conversion and point lookup](#one-native-scan) are also available.
- **Open eligible observations.** The [full-disk catalogue](#measure-full-disk-support-and-daylight) measures all 16 measurement and quality pairs. [Prepared views](#open-a-prepared-collection) select eligible times over the same native arrays. [Local publication](#publish-a-local-collection) lets readers keep one verified generation open during an update.
- **Query an orbital slot.** [Select a time interval, point or geographic box](#select-a-native-region-through-time) on the original geostationary grid. Read actual pixel centres, source identities and flags alongside the measurements.
- **Create a regular latitude–longitude grid.** The existing [geographic pipeline](#geographic-pipeline-architecture) produces interpolated output separately. Native storage requires no regridding.

### Geographic pipeline features

- **Pipeline orchestration** with checkpointing, error recovery, retry logic, and data-driven region detection (`GOESPipelineOrchestrator`)
- **CF-compliant Zarr V3 storage** with region groups, band arrays, cached validation, and provenance attributes (`GOESZarrStore`)
- **Delaunay regridding** with barycentric interpolation and cached weights (~1s load vs ~40min compute) (`GeostationaryRegridder`)
- **Sequential metadata cataloging** with validation and CSV persistence (`GOESMetadataCatalog`)
- **Extended DQF flags** 0-6 tracking original quality, interpolation artifacts, and NaN sources
- **Dask integration** for lazy observation loading and parallel regridding across time
- **YAML configuration** with environment variable expansion and user-defined compression presets
- **Multiple storage backends** via ZarrStoreBuilder: local, memory, zip, fsspec (S3/GCS/Azure), object
- **Single orbital slot per run** with automatic region detection from loaded data

## Geographic pipeline architecture

```
Raw NetCDF Files
       |
       v
GOESMetadataCatalog ---- scan, validate, extract metadata to CSV
       |
       v
GOESMultiCloudObservation ---- lazy xarray Dataset, multi-file, per-band CMI/DQF access
       |
       v
GeostationaryRegridder ---- Delaunay triangulation, barycentric weights, DQF propagation
       |
       v
GOESZarrStore ---- CF-compliant Zarr V3 with region groups, band arrays, provenance
```

Each geographic pipeline run processes one orbital slot (GOES-East, GOES-West, etc.). Several satellites can serve the same slot over time. The scan axes and declared projection determine which observations share a native grid.

### Core Components

**Data Access Layer** (`goesdatabuilder.data.goes`)

- `GOESMultiCloudObservation`: Lazy xarray interface for GOES MCMIP NetCDF files with per-band `get_cmi(band)` / `get_dqf(band)` accessors and promoted metadata attributes
- `GOESMetadataCatalog`: Sequential file scanning with validation, band statistics extraction, and CSV persistence
- `multicloudconstants`: Central definitions for band metadata (`DEFAULT_BAND_METADATA`, `REFLECTANCE_BANDS`, `BRIGHTNESS_TEMP_BANDS`, `BANDS`), DQF flags (`DQF_FLAGS`, named constants 0-6), region names (`REGIONS`), filename patterns, and validation sets

**Processing Layer** (`goesdatabuilder.regrid`)

- `GeostationaryRegridder`: Geostationary to lat/lon regridding using Delaunay triangulation with barycentric interpolation, cached weight arrays, DQF classification logic, and diagnostic maps

**Utilities** (`goesdatabuilder.utils`)

- `grid_utils`: Antimeridian-safe `build_longitude_array`, `is_antimeridian_crossing` detection, and `validate_longitude_monotonic` (checks in 0-360 space for crossing grids)

**Storage Layer** (`goesdatabuilder.store`)

- `ZarrStoreBuilder`: Configuration-driven Zarr V3 store builder supporting local, memory, zip, fsspec, and object backends with user-defined compression presets (`default`, `secondary`, custom), env var expansion in store paths, and context manager support
- `GOESZarrStore`: GOES-specific subclass with region/band hierarchy, CF attributes from `multicloudconstants`, per-region shape/band caches for fast append validation, append workflows (`append_observation`, `append_batch`), and `finalize_dataset`

**Orchestration Layer** (`goesdatabuilder.pipelines`)

- `GOESPipelineOrchestrator`: Coordinates all components with data-driven region detection, checkpointing, error recovery with cross-call retry limits, progress tracking, and optional Dask client management

## Installation

### Prerequisites

- Python 3.12+
- Sufficient disk space for data and regridding weight cache

### Setup

```bash
git clone https://github.com/mickyals/goesdatabuilder.git
cd goesdatabuilder

conda create -n goesdatabuilder python=3.13
conda activate goesdatabuilder

pip install -e .
```

### Verify

```python
from goesdatabuilder.data.goes.multicloud import GOESMultiCloudObservation
from goesdatabuilder.regrid.geostationary import GeostationaryRegridder
from goesdatabuilder.store.datasets import GOESZarrStore
print("GOES Data Builder installed successfully!")
```

## Quick Start

### One native scan

Use a verified local ABI-L2-MCMIPF NetCDF and a **new** local directory outside any existing Zarr store. The example uses [the daylight reference](goesdatabuilder-docs/refactor/REAL-DATA.md). Set `M01_SOURCE` to the cached file and run from the repository root.

```python
import csv
import os

import xarray as xr

from goesdatabuilder import build_native, read_native_point

with open("goesdatabuilder-docs/refactor/goes16-point-checks.csv", newline="") as manifest:
    scan = next(row for row in csv.DictReader(manifest) if row["case_id"] == "G16-20240628-18")

path = build_native(
    os.environ["M01_SOURCE"],
    "output/daylight.native.zarr",
    expected_observation_id=scan["observation_id"],
    expected_sha256=scan["file_sha256"],
)
with xr.open_zarr(path, consolidated=False) as ds:
    point = read_native_point(ds, 13, latitude=43.65, longitude=-79.38)
    print(point["status"], point.get("value"), point["units"], point.get("quality"))
```

This example returns about 265.438 K with DQF 0 at row 638, column 2545. Use the full, decoded dataset for point queries. The reader selects the nearest centre on each projected scan axis and reports the actual centre. Check `status` before using a value. A missing measurement can still have a quality flag. An invisible point, a point outside coverage or an exact tie has no selected measurement.

The root contains one time slot and 32 named fields on `time, y, x`. Open with `decode_cf=False` for signed codes. The `x` and `y` axes contain exact decoded scan angles in radians. Original coordinate codes and their packing attributes are in `packed_x` and `packed_y`. The source ID, original dataset name, content digest and inspection issues are root attributes. Keep the original file. This pilot has no multi-scan append, restart or publication step.

### Catalogue and file discovery

The [catalogue guide](goesdatabuilder-docs/data/goes/multicloudcatalog.md) covers the six verified scans, single-source inspection, revision keys and legacy CSVs. For a new export, choose a fresh directory.

```python
from goesdatabuilder import GOESMetadataCatalog, GOESMultiCloudObservation

catalog = GOESMetadataCatalog().scan_directory("data/GOES16", hash_sources=True)
print(catalog.summary())
if len(catalog):
    catalog.to_csv("output/catalog")
    files = GOESMultiCloudObservation.get_nc_files("output/catalog")
```

### Plan native groups

Use `plan_native` to assign each source revision a zero-based slot in a compatible storage group. The function reads local files and returns a JSON-compatible plan without creating a store. For this example, set `M02_CACHE` to the [verified cache of six originals](goesdatabuilder-docs/refactor/REAL-DATA.md#reproduce-the-input-check).

```python
import csv
import json
import os
from pathlib import Path

from goesdatabuilder import plan_native

cache = Path(os.environ["M02_CACHE"])
with open("goesdatabuilder-docs/refactor/goes16-point-checks.csv", newline="") as manifest:
    scans = list(csv.DictReader(manifest))
sources = {r["case_id"]: cache / r["file_sha256"] / Path(r["url"]).name for r in scans}
plan = plan_native(sources)
assert plan["inventory"] == {r["case_id"]: r["file_sha256"] for r in scans}

digest = plan["inventory"]["G16-20240628-18"]
binding = plan["slots"][digest]
assert plan["groups"][binding["group"]][binding["slot"]] == digest
frozen = json.loads(json.dumps(plan))
plan_native(dict(reversed(sources.items())), expected=frozen)
```

The daylight scan occupies slot 1 of the four-member group. The 2018 scan uses the same grid and a different DQF vocabulary, so it belongs to another group. Slots are stable within a frozen inventory. Replaying with `expected` checks the labels, revisions and assignments. Repeated bytes share a slot. Use `None` for an explicit gap. The planner infers no hourly cadence and stops on conflicting revisions.

### Measure full-disk support and daylight

Continue from the six-source example above. Request this pass when you need pixel evidence. A normal metadata scan leaves the science arrays unread.

```python
from goesdatabuilder import GOESMetadataCatalog

catalog = GOESMetadataCatalog().scan_files(sources.values(), measure_full_disk=True)
if not catalog.validation_errors.empty:
    raise ValueError(catalog.validation_errors)
catalog.to_csv("output/full-disk-catalog")
loaded = GOESMetadataCatalog.from_csv("output/full-disk-catalog")
print(loaded.observations[["time", "daylight_fraction"]])
print(loaded.full_disk_selection(plan)[["time", "status", "reason"]])
```

Each full disk needs all 16 CMI fields and their matching DQFs. Retain reflective C01–C06 even when completely dark. Each of C07–C16 needs at least one jointly observed pixel. Daylight fraction estimates the share of Earth-facing centres with the Sun above the horizon at observation time. The [catalogue guide](goesdatabuilder-docs/data/goes/multicloudcatalog.md#what-a-catalogue-row-can-establish) explains the counts and unresolved cases. Eligibility alone cannot establish that the arrays were stored.

### Resume a native collection

Continue from [Plan native groups](#plan-native-groups). Use a dedicated new directory on a local POSIX filesystem. Keep the plan and all original files available. Each call checks the inventory before writing. To restart, supply the same labels and source revisions in any order.

```python
import xarray as xr

from goesdatabuilder import GOESMetadataCatalog, build_native_collection

candidate = build_native_collection(sources, "output/native-candidate", expected=plan)
digest = plan["inventory"]["G16-20240628-18"]
binding = plan["slots"][digest]
group = candidate / "groups" / (binding["group"] + ".zarr")
with xr.open_zarr(group, consolidated=False, chunks=None) as ds:
    day = ds.sel(time=slice("2024-06-28", "2024-06-28"))
    print(day.time.values, day.CMI_C13.shape)
    scan = ds.isel(time=binding["slot"])
    assert scan.source_sha256.item() == digest
    print(scan.time.values, scan.CMI_C13.shape)
catalog = GOESMetadataCatalog.from_csv(candidate / "catalog" / digest)
print(catalog.observations[["observation_id", "daylight_fraction"]])
```

For this reference inventory, the selected day contains three full disks near 04:05, 18:05 and 19:05 UTC. Check the timestamps before constructing fixed-duration training windows. The example uses one compatible group. The collection directory holds a manifest and multiple Zarr groups.

`build_native_collection` preserves each unique native scan and measures the full disk while writing. It does not filter by prepared eligibility. You can omit a separate catalogue pass. Only use the candidate after the call succeeds. The initial layout includes all planned times, even for unfinished slots.

An interruption before the completion record leaves that slot pending. Restart rewrites its 32 fields and catalogue. Replaying a verified complete slot checks its bytes without writing it again. A changed inventory, modified completed data, or corrupt shared metadata stops the build. Keep the affected directory for diagnosis and use a fresh destination for a new generation. Never edit completion records to bypass verification.

The [recovery protocol](goesdatabuilder-docs/refactor/GOES-refactor-framework.md#what-must-survive-a-restart) covers one coordinator and bounded local inventories. Building and preparing a candidate leave the published selection unchanged.

### Open a prepared collection

Use the six `sources` and `plan` from [Plan native groups](#plan-native-groups). You can request preparation on the first build or on a replay of the same native candidate. A complete replay verifies the existing observations and writes no science arrays. A separate measurement pass is unnecessary.

```python
import json

from goesdatabuilder import build_native_collection, open_prepared_collection

candidate = build_native_collection(sources, "output/native-candidate", expected=plan, prepare=True)
index = json.loads((candidate / "prepared.json").read_text())
digest = plan["inventory"]["G16-20240628-18"]
print(index["decisions"][digest])

with open_prepared_collection(candidate) as groups:
    ds = groups[plan["slots"][digest]["group"]]
    day = ds.sel(time="2024-06-28")
    print(day.time.values, day.CMI_C13.shape)
    window = day.sel(time=slice("2024-06-28T18:04:00", "2024-06-28T18:06:00"))
    assert window.source_sha256.values.tolist() == [digest]
    print(window.CMI_C15.isel(y=681, x=4502).values, window.DQF_C15.isel(y=681, x=4502).values)
```

Each value in `groups` is an xarray Dataset. The six originals yield groups of 1, 1 and 4 observations. June 28 has three full disks. The interval contains one by observation time. Its missing C15 measurement retains quality code 3. Use `decode_cf=False` for packed signed fields or `chunks={}` for Dask with stored chunks. Read or compute results inside the context.

The [prepared index](goesdatabuilder-docs/refactor/GOES-refactor-framework.md#prepared-membership-over-native-slots) records eligibility and reasons by revision. An excluded revision remains in the physical group. A prepared position can therefore differ from a physical slot. Resolve `source_sha256` through the manifest for the original address. Direct `xr.open_zarr` on a group bypasses preparation and completion checks.

Opening this bounded, unpublished candidate verifies the complete set of encoded chunks and catalogue receipts before yielding lazy views. This incurs a full local verification read. Keep the directory unchanged while using it. Missing evidence blocks preparation. A changed commitment or decision stops replay and opening. Preserve the affected directory for investigation.

### Publish a local collection

For a bounded local POSIX trial, start with `sources` and `plan` from [Plan native groups](#plan-native-groups). Choose a dedicated root and a new generation name. Build directly in its permanent directory. Keep the original files at the same verified paths for publication.

```python
from pathlib import Path

from goesdatabuilder import (
    GOESMetadataCatalog, build_native_collection, open_published_collection, publish_collection,
)

root = Path("output/local-trial")
name = "first"
build_native_collection(sources, root / "generations" / name, expected=plan, prepare=True)
publish_collection(root, name, sources=sources)

with open_published_collection(root) as (generation, groups):
    for ds in groups.values():
        for digest in ds.source_sha256.values.tolist():
            catalog = GOESMetadataCatalog.from_csv(generation / "catalog" / digest)
            print(generation.name, catalog.observations[["time", "daylight_fraction"]])
```

Publication reopens all native fields and their sources, compares signed codes, declarations and support with the stored data and catalogue, and records the exact verified prepared index. Only then does it replace `CURRENT.json`. Each open resolves that file once. Use the returned directory for catalogue, manifest and decision reads. Compute lazy results inside the context. As with prepared reads, the initial integrity check reads the entire encoded collection.

Treat verified generations as immutable. For the next inventory use a fresh name in the same root. Keep earlier directories for existing readers. If interrupted before the switch, retry publication with the same inputs. If an error occurs after replacement, check which generation opens and retry with the intended name. The [local protocol](goesdatabuilder-docs/refactor/GOES-refactor-framework.md#local-publication) assumes cooperating processes and provides no remote coordination or automatic removal of old data.

### Select a native region through time

Use the published `root` above. The example assumes the [six reference observations](goesdatabuilder-docs/refactor/goes16-point-checks.csv). Open once and compute results inside the context. Each open verifies the entire encoded generation before exposing Dask arrays.

```python
from goesdatabuilder import open_goes, select_geographic

with open_goes(root, orbital_slot="GOES-East") as east:
    june = east.sel(time=slice("2024-06-01", "2024-06-30"))
    volume = select_geographic(june, latitude=(42, 50), longitude=(-85, -74))
    print(volume.CMI_C13.dims)                 # ('time', 'row', 'column')
    print(volume.in_region.sum().item())       # 100266 centres per scan
    image = volume.CMI_C13.isel(time=1).compute()
    series = volume.CMI_C13.sel(row=638, column=2545).compute()
    point = select_geographic(june, latitude=43.65, longitude=-79.38)
    print(point[["CMI_C13", "DQF_C13"]].compute())
```

The three June observations are at about 04:05, 18:05 and 19:05 UTC on June 28. Time selection uses the original observation instants. A time slice with no observations stays empty. East selects G16 before 7 April 2025 15:10 UTC and G19 from that instant, without filling gaps. Use `open_published_collection` to inspect prepared groups independently of the handover.

- **Box.** Supply inclusive (south, north) and (west, east) bounds in degrees. West greater than east crosses the antimeridian. `latitude(row, column)` and `longitude(row, column)` locate the actual centres. `.sel(row=..., column=...)` uses zero-based original file indices. `.isel(row=0, column=0)` takes the first cell in this window. Here that is native (443, 2322), outside the region. Measurements and flags are masked there. Check `in_region` to distinguish geographic exclusion from source missingness.
- **Point.** Scalars select the nearest visible centre on each scan axis. Compare `query_latitude` and `query_longitude` with the returned `latitude` and `longitude`. A missing measurement retains its observed flag. `selection_status` describes the geometry and can be `selected`, `empty_box`, `ambiguous_tie`, `outside_coverage` or `beyond_limb`. A failed point lookup has no science variables.
- **Definitions.** Each time carries its platform, observation ID, revision digest and group key. Only common declarations apply across groups. For exact packing and flag meanings, open the pinned path `Path(east.attrs["generation"]) / "groups" / f"{east.group_id.isel(time=0).item()}.zarr"` with `xr.open_zarr(..., decode_cf=False, consolidated=False, chunks=None)` for the corresponding time. See the [query contract](goesdatabuilder-docs/refactor/GOES-refactor-framework.md#orbital-slot-queries).

### Pipeline Usage

```python
from goesdatabuilder import GOESMetadataCatalog, GOESPipelineOrchestrator

catalog = GOESMetadataCatalog.from_csv("output/catalog")
files = catalog.get_files_for_period(orbital_slot="GOES-East", platform_id="G16")
pipeline = GOESPipelineOrchestrator(data_access={"file_source": files})
pipeline.initialize_all(store_path="output/east.zarr", region="GOES-East")
pipeline.process_all(show_progress=True, continue_on_error=False)
pipeline.finalize()
pipeline.print_summary()
```

Use a compatible source grid and one orbital slot per geographic run. Select the files before initializing the pipeline. For separate control over initialization, call `initialize_observation()`, `initialize_regridder()` and `initialize_store(...)` in that order.

### Individual Components

```python
from goesdatabuilder.data.goes.multicloud import GOESMultiCloudObservation
from goesdatabuilder.regrid.geostationary import GeostationaryRegridder
from goesdatabuilder.store.datasets import GOESZarrStore

# Load data
obs = GOESMultiCloudObservation(config)

# Initialize regridder with weight caching
regridder = GeostationaryRegridder(
    source_x=obs.x.values,
    source_y=obs.y.values,
    projection=obs.satellite_projection,
    target_resolution=0.02,
    weights_dir='./weights/GOES-East/',
    load_cached=True
)

# Initialize store
store = GOESZarrStore('./configs/store/goesmulticloudzarr.yaml')
store.initialize_store('./output/goes_data.zarr')
store.initialize_region(
    region='GOES-East',
    lat=regridder.target_lat,
    lon=regridder.target_lon,
    bands=list(range(1, 17)),
    include_dqf=True,
    regridder=regridder
)

# Process observations
for t in range(len(obs.time)):
    cmi_data = {}
    dqf_data = {}
    for band in range(1, 17):
        cmi_2d = obs.get_cmi(band).isel(time=t)
        dqf_2d = obs.get_dqf(band).isel(time=t)
        cmi_data[band] = regridder.regrid(cmi_2d).values
        dqf_data[band] = regridder.regrid_dqf(dqf_2d).values

    timestamp = obs.time.isel(time=t).values
    platform_id = str(obs.isel_time(t)['platform_id'].values)

    store.append_observation(
        region='GOES-East',
        timestamp=timestamp,
        platform_id=platform_id,
        cmi_data=cmi_data,
        dqf_data=dqf_data
    )

store.finalize_dataset()
store.close_store()
```

Or using the regridder's convenience method:

```python
for t in range(len(obs.time)):
    obs_dict = regridder.regrid_to_observation_dict(obs, time_idx=t, bands=list(range(1, 17)))
    store.append_observation('GOES-East', **obs_dict)

store.finalize_dataset()
store.close_store()
```

## Project Structure

```
goesdatabuilder/
├── goesdatabuilder/
│   ├── __init__.py
│   ├── data/
│   │   ├── __init__.py
│   │   └── goes/
│   │       ├── __init__.py
│   │       ├── multicloud.py              # GOESMultiCloudObservation
│   │       ├── multicloudcatalog.py       # GOESMetadataCatalog
│   │       └── multicloudconstants.py     # Band metadata, DQF flags, validation sets
│   ├── regrid/
│   │   ├── __init__.py
│   │   └── geostationary.py               # GeostationaryRegridder
│   ├── store/
│   │   ├── __init__.py
│   │   ├── zarrstore.py                   # ZarrStoreBuilder (base)
│   │   └── datasets/
│   │       ├── __init__.py
│   │       └── goesmulticloudzarr.py      # GOESZarrStore
│   ├── pipelines/
│   │   ├── __init__.py
│   │   └── goesmulticloudpipeline.py      # GOESPipelineOrchestrator
│   └── utils/
│       ├── __init__.py
│       └── grid_utils.py                  # Longitude array construction, validation
├── configs/
│   ├── data/
│   │   └── goesmulticloudnc.yaml
│   ├── pipeline/
│   │   └── goespipeline.yaml
│   └── store/
│       └── goesmulticloudzarr.yaml
├── goesdatabuilder-docs/
│   ├── configs/
│   │   └── configuration-files.md
│   ├── data/goes/
│   │   ├── GOESMultiCloudObservation.md
│   │   ├── GOESMetadataCatalog.md
│   │   └── multicloudconstants.md
│   ├── pipelines/
│   │   └── GOESPipelineOrchestrator.md
│   ├── regrid/
│   │   └── GeostationaryRegridder.md
│   ├── store/
│   │   ├── ZarrStoreBuilder.md
│   │   └── GOESZarrStore.md
│   └── utils/
│       └── grid_utils.md
│
├── pyproject.toml
├── README.md
└── LICENSE
```

## Configuration

### Environment Variables

```bash
export GOES_DATA="/path/to/goes/netcdf/files"
export WEIGHTS_PATH="/path/to/regridding/weights/cache"
export OUTPUT_PATH="/path/to/output"
```

### Configuration Files

The package uses three YAML configuration files:

**Observation Config** (`configs/data/goesmulticloudnc.yaml`): File discovery (`file_dir`, `recursive`), xarray chunking (`chunk_size`), regridding parameters (target grid bounds/resolution, `reference_band`, `weights_dir`, `decimals`), and validation settings (`sample_size`, `sampling_type`).

**Store Config** (`configs/store/goesmulticloudzarr.yaml`): Zarr V3 backend selection (`store.type`, `store.path`), compression presets under the `zarr` key (`default` for CMI arrays, `secondary` for coordinates/DQF, plus any custom presets), and GOES-specific metadata (`goes.orbital_slots`, `goes.bands`, `goes.band_metadata`, `goes.global_metadata`, `goes.processing`).

**Pipeline Config** (`configs/pipeline/goespipeline.yaml`): Catalog settings (`output_dir`, `orbital_slot` filter, `scene_id` filter), Dask client options, batching/checkpointing parameters (`checkpoint_interval`, `continue_on_error`, `max_retries`), progress tracking, validation, and logging. Optional; the orchestrator uses sensible defaults without it.

### Compression Preset Structure

Presets are defined directly under the `zarr` key. Each preset specifies a three-stage codec pipeline (filter, serializer, compressor) plus array parameters:

```yaml
zarr:
  zarr_format: 3
  default:
    compressor:
      codec: 'zarr.codecs:BloscCodec'
      kwargs:
        cname: zstd
        clevel: 5
        shuffle: bitshuffle
    serializer:
      codec: null
    filter:
      codec: null
    chunks: auto
    shards: null
    fill_value: null
  secondary:
    compressor:
      codec: 'zarr.codecs:BloscCodec'
      kwargs:
        cname: zstd
        clevel: 5
        shuffle: bitshuffle
    serializer:
      codec: null
    filter:
      codec: null
    chunks: auto
    fill_value: null
```

Codecs are specified as `'module:ClassName'` strings. Setting `codec: null` disables that stage. Coordinate arrays use `preset='secondary'` with chunk overrides to prevent 3D shard/chunk configs from being applied to 1D arrays.

See [Configuration Documentation](goesdatabuilder-docs/configs/configuration-files.md) for full reference.

## Documentation

### Core Components

- [GOESPipelineOrchestrator](goesdatabuilder-docs/pipelines/goesmulticloudpipeline.md)
- [GOESMultiCloudObservation](goesdatabuilder-docs/data/goes/multicloud.md)
- [GeostationaryRegridder](goesdatabuilder-docs/regrid/geostationary.md)
- [GOESZarrStore](goesdatabuilder-docs/store/datasets/goesmulticloudzarr.md)

### Supporting Components

- [GOESMetadataCatalog](goesdatabuilder-docs/data/goes/multicloudcatalog.md)
- [multicloudconstants](goesdatabuilder-docs/data/goes/multicloudconstants.md)
- [ZarrStoreBuilder](goesdatabuilder-docs/store/zarrstore.md)
- [grid_utils](goesdatabuilder-docs/utils/grid_utils.md)
- [Configuration Files](goesdatabuilder-docs/configs/configuration-files.md)

## Troubleshooting

### Memory

Reduce xarray chunk sizes in the data config. Process in smaller batches via `pipeline.process_batch(start_idx=0, end_idx=100)`. Disable the Dask client if overhead is too high. Ensure spatial chunk dimensions are set to `-1` (full extent) for regridding.

### Weight Computation

If regridding weights are corrupted, delete the weights directory and reinitialize the regridder with `load_cached=False`. Check coverage with `regridder.coverage_fraction`. Weight directories should be per orbital slot (do not share GOES-East weights with GOES-West).

### Shard/Chunk Errors

If you see `ValueError: chunk_shape needs to be divisible by shard's inner chunk_shape`, a 3D shard config from the `default` preset is being applied to a 1D coordinate array. Check the `create_array` debug logs. Coordinate arrays should use `preset='secondary'` which has `shards: null`.

### Mixed Orbital Slots

Filter the file list by orbital slot before passing it to the pipeline. A platform may occupy different slots over time.

### File Discovery

Check `GOESMetadataCatalog.csv_exists(directory)` and inspect the paths returned by `GOESMetadataCatalog.files_from_csv(directory)`. A clean catalogue can omit `validation_errors.csv`.

### Error Recovery

```python
# Save state on failure
pipeline.save_checkpoint('./checkpoint.json')

# Retry failed observations (max_retries enforced across calls)
pipeline.retry_failed(show_progress=True)

# Export failures for manual review
pipeline.export_failed_indices('./failed_indices.json')

# Resume from checkpoint (opens existing store, does not recreate)
pipeline.resume_from_checkpoint(
    checkpoint_path='./checkpoint.json',
    store_path='./output/goes_data.zarr'
)
```

### Diagnostics

```python
results = pipeline.validate_setup()
state = pipeline.processing_state
print(f"Success rate: {pipeline.success_rate:.1%}")
print(f"Failed indices: {state['failed_indices']}")

estimates = pipeline.estimate_output_size()
print(f"Estimated: {estimates['compressed_gb']:.1f} GB compressed")

pipeline.print_summary()
```

## License

This project is licensed under the MIT License. See the [LICENSE](LICENSE) file for details.
