# GOESMetadataCatalog

Use `GOESMetadataCatalog` to inspect GOES ABI MCMIP NetCDF headers and scalar metrics. The catalog reads one file at a time. It does not regrid pixels, choose between rival scans, or assign Zarr slots.

## Export and rediscover inputs

Use a new catalog directory for the first export. This example takes the six originals in the verified digest cache from the [M02 run](../../refactor/runs/2026-12-29-catalog.md). Run from the repository root with `M02_CACHE` set.

```python
import csv
import os
from pathlib import Path

from goesdatabuilder import GOESMetadataCatalog, GOESMultiCloudObservation

cache = Path(os.environ["M02_CACHE"])
with open("goesdatabuilder-docs/refactor/goes16-point-checks.csv", newline="") as stream:
    rows = list(csv.DictReader(stream))
sources = [cache / row["file_sha256"] / Path(row["url"]).name for row in rows]

catalog = GOESMetadataCatalog().scan_files(sources, hash_sources=True)
print(catalog.summary())
if not catalog.validation_errors.empty:
    raise ValueError(catalog.validation_errors)
assert set(catalog.observations.source_sha256) == {row["file_sha256"] for row in rows}

out = Path("output/six-scans")
catalog.to_csv(out)
reloaded = GOESMetadataCatalog.from_csv(out)
files = GOESMultiCloudObservation.get_nc_files(out)
assert len(files) == len(reloaded) == 6
```

`scan_directory(directory, pattern="**/*.nc", hash_sources=True)` discovers files by glob. Repeated calls to `scan_files` or `scan_directory` accumulate candidates. A repeated observation does not establish another hour of data.

## Inspect a single source

```python
import xarray as xr

from goesdatabuilder import GOESMetadataCatalog, GOESMultiCloudObservation

catalog = GOESMetadataCatalog()
record = catalog.scan_file(files[0], hash_source=True)
if record is None:
    raise ValueError(catalog.validation_errors)

with GOESMultiCloudObservation.open_source(files[0]) as raw:
    inspected = catalog.inspect_dataset(
        xr.decode_cf(raw), source_sha256=record["global_attrs"]["source_sha256"]
    )
    assert inspected["data_quality"] == record["data_quality"]
```

`scan_file` checks the path, opens and closes the file, and adds the path and file size to the returned metadata. `inspect_dataset` accepts a decoded, caller-owned NetCDF dataset. It expects any supplied SHA-256 to have been measured independently. Neither call adds a successful file to the accumulated tables.

An invalid ID, missing source name, inconsistent orbital metadata or a dangling CF reference fails inspection. A declared CMI ancillary link has to include its own DQF. `scan_file` records failures and returns `None`. A batch continues with the remaining paths. Missing optional outlier counts and anomalous times remain attached to the scan as inspection issues. No primary measurement is replaced.

## Identity and tables

Match rows using `observation_id`, `dataset_name` and `source_sha256`. Add `band` to select one field's statistics. The original name is the source declaration, independent of the current file path. The default metadata scan leaves the digest missing to avoid a full byte pass. To distinguish files that share declarations, request hashing and compare the result with the trusted manifest. Identical or conflicting candidates remain available for subsequent planning.

| File | Contents |
|---|---|
| `observations.csv` | Promoted source attributes, absolute path, size in MiB, timestamp, bounds, digest and `inspection_issues` as a JSON list |
| `band_statistics.csv` | 16 rows per scan with the band number, CMI presence, reported min, max, mean, standard deviation and nullable outlier count |
| `global_data_quality.csv` | Source identity and the reported GRB and L0 error percentages |
| `validation_errors.csv` | Rejected paths, error messages and timestamps. A clean export may omit this table. |

The `observations`, `band_statistics`, `data_quality` and `validation_errors` properties return copies. The statistics are the scalars reported by the source. A non-fill statistic can fall outside its declared range. The catalog keeps that value without clipping it or substituting a newly computed statistic.

### What a catalogue row can establish

The current `has_cmi` column reports whether the variable exists. The reported means, outlier counts and GRB/L0 percentages cannot establish a valid CMI and DQF pair at a given location. The current CSVs lack a per-band DQF presence check and measured joint counts. Loading the tables or calling `get_valid_files()` does not establish prepared eligibility.

The [prepared timestep rule](../../refactor/GOES-refactor-framework.md#prepared-timesteps) is awaiting implementation. Reuse the source revision and band keys. Scope measured counts to the grid, included cells and rule used to compute them. Resolve duplicate or incomplete evidence before selection and retain excluded revisions with reasons. Never infer a zero count from a blank optional metric. Keep older CSVs readable and write any expanded schema to a separate directory.

### Times and queries

- `time` preserves the decoded observation coordinate `t`. `time_bounds_start` and `time_bounds_end` preserve its bounds.
- `time_coverage_start`, `time_coverage_end` and `date_created` come from the global attributes. Their precision can differ from that of the coordinate bounds.
- The catalog uses UTC. `get_files_for_period(start, end, orbital_slot="GOES-East")` tests the global coverage **start** inclusively. Naive query times mean UTC. `get_files_for_platform("G16")` and `get_valid_files()` return lists of paths.

## Compatibility and failure boundaries

`csv_exists(out)` checks for `observations.csv`, which is sufficient for path discovery. `csv_exists(out, all_files=True)` checks the physical presence of all four files. `files_from_csv(out)` reads only paths. `from_csv(out)` accepts an absent or empty error table and checks metric references in revision-keyed exports. These methods accept a string or Path and default to the configured catalog directory.

Legacy quality CSVs lack an observation key. They remain readable without assigning identities by row position. Rescan original files into a new directory to obtain keyed metrics. Keep the old directory for comparison.

`to_csv` writes a snapshot. `append_to_csv` writes all accumulated rows, so pass only the new batch. It checks existing headers before any append and restores the previous column order. Neither operation converts a legacy directory to the keyed layout. A crash during a multi-file write can still leave a partial snapshot. Use disposable outputs until recovery and publication have been tested.
