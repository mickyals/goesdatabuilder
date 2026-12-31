# Building and reading GOES time series

The [Climate Informatics 2026 data cube](https://doi.org/10.5281/zenodo.18991032) stored images after resampling. The native workflow stores each selected pair on the original fixed grid. Use a separate destination for new builds and keep the old product available for comparison.

## Choose the operation

| Task | Current entry point | Implementation |
|---|---|---|
| Open one original file with packing intact | `open_abi_netcdf` | [ABI NetCDF](../goesdatabuilder/abi_netcdf.py) |
| Discover paths or inspect source evidence | `discover_goes_files`, `inspect_packed_scan`, `inspect_decoded_scan`, `GOESMetadataCatalog` | [Observation catalogue](../goesdatabuilder/observation_catalog.py) |
| Build and publish from [a YAML recipe](../configs/build.yaml) | `python -m goesdatabuilder build configs/build.yaml`, then `python -m goesdatabuilder publish configs/build.yaml` | [YAML commands](../README.md#build-from-yaml) |
| Write a single native scan for inspection | `write_native_scan` | [Write a scan](../goesdatabuilder/zarr_store/write_scan.py) |
| Assign revisions, write or resume, and optionally prepare | `plan_time_series`, `build_time_series` | [Build a time series](../goesdatabuilder/zarr_store/build_time_series.py) |
| Compare a complete generation to its sources and publish locally | `publish_generation` | [Publish a generation](../goesdatabuilder/zarr_store/publish_generation.py) |
| Copy a verified generation to a fresh prefix on a configured Zarr store | `copy_generation` | [Copy a generation](../goesdatabuilder/zarr_store/copy_generation.py) |
| Open a slot or inspect the underlying groups | `open_goes`, `open_prepared_groups`, `open_published_groups` | [Open a time series](../goesdatabuilder/zarr_store/open_time_series.py) |
| Select a point or region | `select_geographic`, `read_native_point` for a single-scan record | [Geographic selection](../goesdatabuilder/geographic_selection.py) |
| Calculate contributors for an explicit target | `delaunay_weights`, `interpolate`, `open_native_scan` | [Interpolation](../goesdatabuilder/interpolation.py) |
| Look up recipes and display fields | `composites`, `plotting` | [Recipes](composites.md) and [plots](plotting.md) |

## Migrating a legacy YAML file

The [current recipe](../configs/build.yaml) requires `root`, `generation` and `sources`. It also accepts `build_bands`, `read_bands`, `backend` and `encoding`. Start from that file and choose a fresh local publication root. The [CLI](../goesdatabuilder/__main__.py) rejects the old sections before building. Translating only the paths changes the product if the old job regridded observations.

| Legacy setting | How to handle it now |
|---|---|
| `data_access.file_source`, `recursive`, `catalog` | Set `sources` to a directory to include every `.nc` recursively, even beside an exported catalogue. For an exact subset, use a path list or a label-to-path mapping with literal `null` for known gaps. In Python, [discover_goes_files](../goesdatabuilder/observation_catalog.py) also accepts catalogues and file lists. Check the inventory before building. |
| `pipeline.output_path`, `store.path`, checkpoints | `root` contains named generations and the local publication pointer. Rerun `build` with the same inventory to resume an unfinished generation. Use `publish` separately. Old append checkpoints cannot resume this build. |
| `store.type`, `storage_options`, `store.zarr` | The recipe builds locally with the native writer's layout. For a second destination, [copy the verified generation](storage.md#copy-a-published-generation-to-a-zarr-store) to a fresh prefix on a caller-configured Zarr Store or StorePath in Python. Use [backend and encoding](configs/configuration.md) for a named store, chunks, shards, filters, byte order and compressors. |
| `goes.bands`, `orbital_slots`, band and global metadata | Choose `build_bands` and `read_bands` independently. Default construction preserves all 16 pairs. Choose an orbital slot through `open_goes` or `load_recipe(...).open`. There is no YAML metadata override. |
| `regridding.target`, reference band and saved weights | Native construction retains the full disk. Use `select_geographic` for source centres. [delaunay_weights](../goesdatabuilder/interpolation.py) returns contributors and weights for an explicit local target. Use [interpolate](analysis.md) for a derived result with source flags and a separate quality summary. |
| Sampling, workers, retries, logging, layered defaults and environment overrides | The recipe exposes none of these controls. A missing file stops a build. The [CLI tests](../tests/test_cli.py) distinguish an unreadable inventory from a declared gap. |

For G16-20240628-18 at Toronto, the [historical geographic product](refactor/runs/2026-12-30-consolidation.md#historical-and-native-reads) has C13 **264.474030 K** at the requested target. The [native reader](refactor/runs/2026-12-30-precision.md#why-the-previous-reader-missed-the-means) returns **265.437958 K** at source pixel (638, 2545). Both flags are 0. The two values describe different locations and processing.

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

## Migrate Python calls

| Before | Now |
|---|---|
| `GOESMultiCloudObservation.get_nc_files(source)` | `discover_goes_files(source)` |
| `GOESMultiCloudObservation.open_source(path)` | `open_abi_netcdf(path)` |
| `obs.get_cmi(13)`, `obs.get_dqf(13)` | `ds.CMI_C13`, `ds.DQF_C13` |
| `catalog.inspect_dataset(ds)`, `catalog.inspect_native(raw, ...)` | `inspect_decoded_scan(ds)`, `inspect_packed_scan(raw, ...)` |
| `catalog.get_files_for_platform("G16")` | `catalog.get_files_for_period(platform_id="G16")` |
| `catalog.get_invalid_files()` | `catalog.validation_errors` |
| `build_native`, `plan_native`, `build_native_collection` | `write_native_scan`, `plan_time_series`, `build_time_series` |
| `publish_collection`, `open_prepared_collection`, `open_published_collection` | `publish_generation`, `open_prepared_groups`, `open_published_groups` |
| `utils.goes_composites`, `utils.plotting` | `composites`, `plotting` |

Use `xr.decode_cf(raw)` inside the source context for decoded values. Raw and decoded views share the same file lifetime. Use the prepared groups or orbital reader for multiple scans. Concatenating original datasets can silently attach the first DQF vocabulary to later scans.

## Retired operations

`GOESPipelineOrchestrator`, `GOESMultiCloudObservation`, `GOESZarrStore`, `ZarrStoreBuilder`, `GeostationaryRegridder` and `ConfigMixin` are retired along with their configuration, checkpoint and saved weight formats. There is no implicit YAML, environment override, global configuration or default output directory. Supply paths and operations directly. Historical build configurations and append checkpoints cannot resume a native build.

Start with the [single-source inspection example](observation_catalog.md#inspect-a-single-source). For historical reproduction, keep the original environment and pipeline revision with the product. Verify that time, platform and field lengths agree before accessing a geographic product. An interrupted append can leave them unequal.

## Read an existing geographic product

Set `path` to an existing geographic store. Choose a group and exact coordinate labels present in that product.

```python
import xarray as xr

with xr.open_zarr(path, group="GOES-East", consolidated=False, chunks=None) as ds:
    point = ds.sel(lat=43.65, lon=-79.38).isel(time=0)
    print(point[["CMI_C13", "DQF_C13"]].load())
```

These are geographic target cells. For the archived Toronto control, the original native centre and the historical regridded cell have different addresses and temperatures. Preserve the original DQF vocabulary for each product.
