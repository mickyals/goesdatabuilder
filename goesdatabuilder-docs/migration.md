# Migrating from the geographic pipeline

The [previous pipeline](https://doi.org/10.5281/zenodo.18991032) resampled each scan onto a latitude–longitude grid before writing it. The new builder stores the original measurements and flags on the satellite grid. You can select several regions from one collection and decide whether to interpolate each result.

**Keep your existing geographic store.** You can [read it with xarray](#read-an-existing-geographic-product). To build a native collection, start from the original NetCDF files and choose a fresh local directory. Regridding has already combined source pixels in the geographic product.

## Migrate Python calls

Import the new functions from `goesdatabuilder`. The [notebook](../notebooks/01_native_goes.ipynb) runs the workflow on three GOES-16 scans.

| If your code uses… | Use this workflow |
|---|---|
| `set_config(...)` and `get_config()` | Pass options to Python functions or load one [YAML recipe](#migrating-a-legacy-yaml-file) with `load_recipe(path)`. Settings belong to that recipe. |
| `GOESMultiCloudObservation.get_nc_files(source)` | Call `discover_goes_files(source)`. For a [single original](storage.md#one-native-scan), use `open_abi_netcdf(path)` for packed values or `open_native_scan(path)` for decoded values. |
| `catalog.get_files_for_platform("G16")` and `catalog.get_invalid_files()` | Use `catalog.get_files_for_period(platform_id="G16")` and `catalog.validation_errors`. |
| `GOESPipelineOrchestrator.process_all()` and `finalize()` | [Build from a list](storage.md#build-from-a-list) with `build_time_series(..., prepare=True)`. Review the decisions, then call `publish_generation` to verify the collection and make it available to readers. |
| `GOESZarrStore.append_observation(...)` or `append_batch(...)` | To include more scans, build a new generation with the complete list of files you want to keep. To [resume an interrupted build](storage.md#recovery), repeat the original build with the same inputs and settings. |
| `obs.get_cmi(13)` and `obs.get_dqf(13)` | Open a time series with `open_goes`. Read `ds.CMI_C13` and `ds.DQF_C13` together. |
| `GeostationaryRegridder.regrid(...)` and `regrid_dqf(...)` | Use `select_geographic` for [native centres](analysis.md#the-atlantic-region). For a [local target](analysis.md#interpolate-a-bounded-native-window), use `delaunay_weights` and `interpolate`. The result reports the contributing flags and a separate quality summary. |
| `utils.goes_composites` and `utils.plotting` | Import `composites` and `plotting` from `goesdatabuilder`. |

## Why a value can change

For the GOES-16 scan at 18:05 UTC on 28 June 2024, request C13 at 43.65° N, 79.38° W in Toronto.

| Result | Location | Brightness temperature | DQF |
|---|---|---:|---:|
| [Historical geographic cell](../tests/test_historical_zarr.py) | Requested latitude and longitude | 264.474030 K | 0 |
| [Native centre](../tests/fixtures/goes16-point-checks.csv) | Row 638, column 2545 | 265.437958 K | 0 |

Both flags are zero. The geographic cell contains an estimate at the requested coordinates. The native result is a measurement at a nearby pixel centre. Check the returned coordinates before comparing temperatures.

## Migrating a legacy YAML file

Start from [configs/build.yaml](../configs/build.yaml) and set `root`, `generation` and `sources`. Run [build and publish](../README.md#build-from-yaml) with the same recipe. The command line rejects legacy sections. Old checkpoints and saved interpolation weights cannot be reused.

| Legacy setting | How to handle it now |
|---|---|
| `data_access.file_source`, `recursive`, `catalog` | Set `sources` to a directory to include every `.nc` recursively, even beside an exported catalogue. For an exact subset, use a path list or a label-to-path mapping with literal `null` for known gaps. In Python, [discover_goes_files](../goesdatabuilder/observation_catalog.py) also accepts catalogues and file lists. Check the inventory before building. |
| `pipeline.output_path`, `store.path`, checkpoints | `root` contains named generations and the local publication pointer. Rerun `build` with the same inventory to resume an unfinished generation. Use `publish` separately. Old append checkpoints cannot resume this build. |
| `store.zarr` | Choose one [encoding](configs/configuration.md#choose-the-representation) for the selected measurement and flag arrays. Both chunks and shards span one observation. Coordinate arrays use the writer's layout. |
| `store.type`, `storage_options` | Build and verify locally. For a second destination, [copy the verified generation](storage.md#copy-a-published-generation-to-a-zarr-store) to a fresh prefix on a Zarr store you configure in Python. |
| `goes.bands`, `orbital_slots`, band and global metadata | Choose `build_bands` and `read_bands` independently. Default construction preserves all 16 pairs. Choose an orbital slot through `open_goes` or `load_recipe(...).open`. There is no YAML metadata override. |
| `regridding.target`, reference band and saved weights | Native construction retains the full disk. Use `select_geographic` for source centres. [delaunay_weights](../goesdatabuilder/interpolation.py) returns contributors and weights for an explicit local target. Use [interpolate](analysis.md) for a derived result with source flags and a separate quality summary. |
| Sampling, workers, retries, logging, layered defaults and environment overrides | The recipe exposes none of these controls. A missing file stops a build. The [CLI tests](../tests/test_cli.py) distinguish an unreadable inventory from a declared gap. |

## Interpret the names in a result

In the [Toronto example](analysis.md#select-a-native-region-through-time), 28 June 2024 at 18:05 UTC has several identities. They answer different questions.

| Name | Meaning |
|---|---|
| `orbital_slot` | Which observing position was declared for this scan? Here it is GOES-East. |
| `platform_id` | Which satellite made the measurement? Here it is G16. |
| `observation_id`, `dataset_name` | Which observation and source filename did the producer declare? |
| `source_sha256` | Which exact bytes were read? A copy of the file has the same digest. |
| `grid_id` | Which projection and ordered scan axes give a row and column their location? |
| `group_id` | Which scans can share both a grid and the same packed field definitions? The 2018 and 2024 East scans share a grid and have different flag definitions. |
| `slot` in the plan | Which zero-based position inside that group's Zarr arrays holds the revision? The slot depends on the inventory. |
| `row`, `column` | Which source cell supplies a geographic result? The selected Toronto centre is (638, 2545). |

Use observation time for `.sel(time=...)`. An index created by a time slice or a prepared membership filter can differ from the physical slot. Use `source_sha256` to find the original binding in the generation's `manifest.json`. Use `group_id` to look up a field definition. Neither storage key is required for ordinary time and geographic selection.

For multiple scans, use the prepared groups or orbital reader. Concatenating original datasets can silently attach the first DQF vocabulary to later scans.

## Read an existing geographic product

Keep the original environment and pipeline revision with the product. Check that time, platform and field lengths agree before reading. An interrupted append can leave them unequal. Set `path` to an existing geographic store and choose coordinate labels present in that product.

```python
import xarray as xr

with xr.open_zarr(path, group="GOES-East", consolidated=False, chunks=None) as ds:
    point = ds.sel(lat=43.65, lon=-79.38).isel(time=0)
    print(point[["CMI_C13", "DQF_C13"]].load())
```

Interpret the flags using the definitions in each product. The geographic product includes categories introduced during regridding.

## API and implementation

| Task | Current entry point | Implementation |
|---|---|---|
| Open one original file with packing intact | `open_abi_netcdf` | [ABI NetCDF](../goesdatabuilder/abi_netcdf.py) |
| Discover paths or inspect source evidence | `discover_goes_files`, `inspect_packed_scan`, `inspect_decoded_scan`, `GOESMetadataCatalog` | [Observation catalogue](../goesdatabuilder/observation_catalog.py) |
| Build and publish from [a YAML recipe](../configs/build.yaml) | `python -m goesdatabuilder build configs/build.yaml`, then `python -m goesdatabuilder publish configs/build.yaml` | [YAML commands](../README.md#build-from-yaml) |
| Write a single native scan for inspection | `write_native_scan` | [Write a scan](../goesdatabuilder/zarr_store/write_scan.py) |
| Assign revisions, write or resume, and optionally prepare | `plan_time_series`, `build_time_series` | [Build a time series](../goesdatabuilder/zarr_store/build_time_series.py) |
| Compare a complete generation to its sources and publish locally | `publish_generation` | [Publish a generation](../goesdatabuilder/zarr_store/publish_generation.py) |
| Copy a verified generation to a fresh prefix on a configured Zarr store | `copy_generation` | [Copy a generation](../goesdatabuilder/zarr_store/copy_generation.py) |
| Read a scan, a time series or a group | `open_native_scan`, `open_goes`, `open_prepared_groups`, `open_published_groups` | [Open a time series](../goesdatabuilder/zarr_store/open_time_series.py) |
| Select a point or region | `select_geographic`, `read_native_point` for a single-scan record | [Geographic selection](../goesdatabuilder/geographic_selection.py) |
| Calculate contributors for an explicit target | `delaunay_weights`, `interpolate` | [Interpolation](../goesdatabuilder/interpolation.py) |
| Look up recipes and display fields | `composites`, `plotting` | [Recipes](composites.md) and [plots](plotting.md) |
