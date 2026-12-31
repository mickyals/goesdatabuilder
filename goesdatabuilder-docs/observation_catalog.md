# GOESMetadataCatalog

Use `GOESMetadataCatalog` to inspect GOES ABI MCMIP NetCDF headers and scalar metrics. Request `measure_full_disk=True` to measure the 16 pairs and daylight on the original fixed grid. The catalog reads one file at a time. It does not regrid pixels, choose between rival scans, or assign Zarr slots.

## Export and rediscover inputs

Start with a directory of local originals and a fresh export directory. The catalogue is useful for inspection before a build. The builder checks its own inputs independently.

```python
from pathlib import Path

from goesdatabuilder import GOESMetadataCatalog, discover_goes_files

catalog = GOESMetadataCatalog().scan_directory("data/scans", hash_sources=True)
print(catalog.summary())
if not catalog.validation_errors.empty:
    raise ValueError(catalog.validation_errors)
if not len(catalog):
    raise ValueError("Choose a directory containing ABI scans")

out = Path("output/catalog")
catalog.to_csv(out)
reloaded = GOESMetadataCatalog.from_csv(out)
files = discover_goes_files(out)
assert len(files) == len(reloaded) == len(catalog)
```

`discover_goes_files` accepts a file, iterable of paths, directory, newline-delimited list or exported catalogue. For a directory, `observations.csv` takes precedence. By default, discovery keeps matching filenames and sorts by filename coverage start. Use `sort=False` to keep unmatched inputs in their original order. The [YAML directory inventory](configs/configuration.md#define-the-population) includes all nested `.nc` files.

`scan_directory(directory, pattern="**/*.nc", hash_sources=True)` discovers files by glob and requests a digest for each candidate. Repeated calls to `scan_files` or `scan_directory` accumulate candidates. A repeated observation does not establish another hour of data.

## Keep original provider keys

For a build inventory, use `GOESMetadataCatalog.from_inventory`. It accepts the same local path list or labelled mapping as the builder and always measures SHA-256. With a list the labels are absolute paths. With a mapping each label can be a complete provider locator, including bucket and original key. Keep the creation suffix. Give each object a unique label, even within one hour.

This example uses the two byte-matched locators for the 28 June 2024 18 UTC control and a known September gap. The values refer to an already acquired local copy.

```python
from pathlib import Path

from goesdatabuilder import GOESMetadataCatalog, plan_time_series

name = "OR_ABI-L2-MCMIPF-M6_G16_s20241801800209_e20241801809529_c20241801810005.nc"
key = f"ABI-L2-MCMIPF/2024/180/18/{name}"
local = Path("data/scans") / name
sources = {
    f"s3://noaa-goes16/{key}": local,
    f"https://redoak.cs.toronto.edu/thredds/fileServer/datasets/GOES/GOES16/{key}": local,
    "G16-20240908-23": None,
}
catalog = GOESMetadataCatalog.from_inventory(sources)
catalog.to_csv("output/source-catalog")
print(catalog.sources)
if not catalog.validation_errors.empty:
    raise ValueError(catalog.validation_errors)
plan = plan_time_series(sources)
assert len(plan["inventory"]) == 3 and len(plan["slots"]) == 1
```

The labels are caller-supplied provenance. Use public locators without credentials or temporary signatures. Check downloaded bytes against your source evidence before assigning two locators to one copy. The library only opens local paths. A list alone cannot recover the original bucket or key.

`sources.csv` stores each label, local path, measured digest and status. An `inspected` entry points to the observation by digest. An `error` points to a failed path in `validation_errors.csv`. An explicit `gap` has neither path nor digest. A failed download cannot establish absence. Keep the acquisition record for gap evidence and transfer failures.

Pass the **same mapping** to planning, construction and publication. The generation's `manifest.json` preserves all labels in `plan.inventory`, mapped to digests or null. Each digest identifies one stored scan and its catalogue. Reload the standalone inspection with `GOESMetadataCatalog.from_csv` and inspect `.sources` for aliases. A list of successful file paths alone loses aliases, failures and gaps.

## Inspect a large inventory

`scan_files` and `scan_directory` take an optional `workers` count. The default of one runs in the current process. A larger value uses separate processes, each opening and closing its own files. For a script, start the scan under the standard Python entry point guard.

```python
from goesdatabuilder import GOESMetadataCatalog

if __name__ == "__main__":
    catalog = GOESMetadataCatalog().scan_directory("data/scans", workers=2)
    print(catalog.summary())
```

Choose the smallest inspection that answers the question. Header inspection reads declarations and scalar metrics. `hash_sources=True` adds a full byte pass. `measure_full_disk=True` also reads the original images and measures support. The builder measures its own inputs, so a separate full-disk audit is optional.

Workers send metadata and validation failures back in input order. Only the parent accumulates the tables. A few workers can help when files are independent and storage can serve concurrent reads. Each process adds memory use and startup cost. Time your own workload before raising the count. This setting applies to catalogue inspection. Publication and recovery retain one coordinator.

## Inspect a single source

```python
import xarray as xr

from goesdatabuilder import GOESMetadataCatalog, inspect_decoded_scan, open_abi_netcdf

catalog = GOESMetadataCatalog()
record = catalog.scan_file(files[0], hash_source=True)
if record is None:
    raise ValueError(catalog.validation_errors)

with open_abi_netcdf(files[0]) as raw:
    inspected = inspect_decoded_scan(
        xr.decode_cf(raw), source_sha256=record["global_attrs"]["source_sha256"]
    )
    assert inspected["data_quality"] == record["data_quality"]
```

`scan_file` checks the path, opens and closes the file, and adds the path and file size to the returned metadata. `inspect_decoded_scan` accepts a decoded, caller-owned NetCDF dataset. It expects any supplied SHA-256 to have been measured independently. Neither call adds a successful file to the accumulated tables.

A missing orbital slot is recorded as an inspection issue. An orbital reader rejects an unknown slot and never infers it from the satellite. An invalid ID, missing source name, inconsistent orbital metadata or a dangling CF reference fails inspection. A declared CMI ancillary link has to include its own DQF. `scan_file` records failures and returns `None`. A batch continues with the remaining paths. Missing optional outlier counts and anomalous times remain attached to the scan as inspection issues. No primary measurement is replaced.

## Identity and tables

Match rows using `observation_id`, `dataset_name` and `source_sha256`. Add `band` to select one field's statistics. The original name is the source declaration, independent of the current file path. The default metadata scan leaves the digest missing to avoid a full byte pass. To distinguish files that share declarations, request hashing and compare the result with the trusted manifest. Identical or conflicting candidates remain available for subsequent planning.

| File | Contents |
|---|---|
| `sources.csv` | Inventory inspection only. Original labels, local paths, SHA-256 and inspection status, including aliases and gaps |
| `observations.csv` | Promoted source attributes, absolute path, size in MiB, timestamp, bounds, digest and `inspection_issues` as a JSON list |
| `band_statistics.csv` | One row per band (16 for a source inspection, selected bands in a build) with the band number, CMI and DQF presence, reported min, max, mean, standard deviation and nullable outlier count |
| `global_data_quality.csv` | Source identity and the reported GRB and L0 error percentages |
| `validation_errors.csv` | Rejected paths, error messages and timestamps. A clean export may omit this table. |

The `observations`, `band_statistics`, `data_quality` and `validation_errors` properties return copies. The min, max, mean, standard deviation, outlier count and error percentages are the scalars reported by the source. A non-fill statistic can fall outside its declared range. The catalog keeps that value without clipping it or substituting a newly computed statistic.

### What a catalogue row can establish

`has_cmi` and `has_dqf` indicate field presence. Reported means and error rates do not measure joint support. Use the [full-disk example](storage.md#measure-full-disk-support-and-daylight) for that question. Use a new directory for this schema.

`scan_file`, `scan_files` and `scan_directory` accept `measure_full_disk=True`. Each measured scan takes a SHA-256 byte pass and one packed NetCDF open. It checks the full ordered axes and field links, reads aligned strips of both fields and measures daylight from the scan geometry. With an already open packed dataset and a digest you have verified independently, `decoded, record = inspect_packed_scan(raw, source_sha256=digest, measure_full_disk=True)` performs the same inspection. Use the decoded view before closing the source. The planner and writer recheck revisions independently.

| Location | Measured evidence |
|---|---|
| Both tables | `grid_id` from the same ordered axes and projection as the time series plan, and `support_rule=abi-full-disk-joint-v1` |
| `observations.csv` | `grid_height`, `grid_width`, `daylight_method`, `earth_pixel_count`, `daylight_pixel_count`, `daylight_fraction` |
| `band_statistics.csv` | `joint_observed_count`, `cmi_missing_count`, `dqf_missing_count`, `dqf_undeclared_count` |

Support counts use the entire native rectangle, including space. Joint support requires non-fill CMI with its own non-fill declared DQF at the same address. Missing counts refer to each field’s signed fill code. An undeclared non-fill flag has its own count. Preserve measured zeroes and all native flags. These counts do not impose a DQF 0 filter.

`daylight_fraction` is `daylight_pixel_count / earth_pixel_count` in [0, 1]. The [geometric method](refactor/GOES-refactor-framework.md#prepared-timesteps) excludes space and uses the decoded scan time. The formula does not inspect brightness or flags. Time issues leave illumination unmeasured. Missing optional outlier counts do not invalidate the observation.

`full_disk_selection(plan)` takes a [time series plan](storage.md#plan-native-groups) and returns one decision per unique revision. It leaves the catalogue intact. Inventory labels with no file remain gaps in the plan. Keep the decision table with that plan.

- **Eligible** requires an unambiguous revision, a keyed global quality record and all measured pairs selected by the plan, by default all 16. Selected C01–C06 may have zero joint support. Each selected C07–C16 requires a positive count. A complete source catalogue can evaluate a partial plan. Changing read bands leaves membership unchanged.
- **Excluded** identifies the emissive bands with confirmed zero support.
- **Unresolved** means the evidence is missing, ambiguous or inconsistent. Check the source and rerun the measurement. The loader also rejects orphaned revision keys. Neither a blank count nor a failed extraction establishes zero support.

Daylight fraction never filters a scan. Counts describe the source. Independent comparison with all stored fields and the planned bindings is still required before publication.

For a [prepared collection](storage.md#open-a-prepared-collection), the writer measures support and daylight while preserving the native scans. Each committed revision owns its three CSV tables in `catalog/<source_sha256>/`. Preparation reloads those records together and calls `full_disk_selection` once over the inventory. An excluded revision retains its native slot, catalogue and reason. A failed extraction or missing decision blocks preparation. A plain catalogue export alone cannot establish completed storage.

### Times and queries

- `time` preserves the decoded observation coordinate `t`. `time_bounds_start` and `time_bounds_end` preserve its bounds.
- `time_coverage_start`, `time_coverage_end` and `date_created` come from the global attributes. Their precision can differ from that of the coordinate bounds.
- The catalog uses UTC. `get_files_for_period(start, end, orbital_slot="GOES-East")` tests the global coverage **start** inclusively. Naive query times mean UTC. `get_files_for_period(platform_id="G16")` and `get_valid_files()` return lists of paths.

## Compatibility and failure boundaries

`csv_exists(out)` checks for `observations.csv`, which is sufficient for path discovery. `csv_exists(out, all_files=True)` checks the four original files, including the error table. The optional inventory export is independent. `files_from_csv(out)` reads only paths. `from_csv(out)` accepts an absent or empty error table and checks metric references in revision-keyed exports. Supply the directory explicitly as a string or `Path`.

Legacy quality CSVs lack an observation key. They remain readable without assigning identities by row position. Rescan original files into a new directory to obtain keyed metrics. Keep the old directory for comparison.

`to_csv` writes a snapshot. `append_to_csv` writes all accumulated rows, so pass only the new batch. It checks existing headers before any append and restores the previous column order. Neither operation converts a legacy directory to the keyed layout. An empty snapshot cannot silently leave old observation or metric rows in place. A crash during a multi-file write can still leave a partial snapshot. Only the [generation publisher](storage.md#publish-a-local-collection) checks the full relationship between committed slots, their catalogues and the source files before making them visible together.
