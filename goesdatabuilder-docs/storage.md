# Native storage and verification

A collection is a set of named generations. Each generation binds an inventory of NetCDF revisions to Zarr groups, measurements of full-disk support and decisions about which scans to expose. Local publication makes one verified generation current. Existing readers keep their original generation.

For the command line, follow [Build from YAML](../README.md#build-from-yaml). The Python examples below perform the same steps. Use one workflow per generation. Start from a fresh local POSIX directory with a single coordinator.

## One native scan

To inspect an original without building a collection, choose a local file and open it with a context manager. The packed view exposes signed codes and attributes. The decoded view has one time coordinate and a digest of the source bytes.

```python
from goesdatabuilder import discover_goes_files, open_abi_netcdf, open_native_scan, read_native_point

source = discover_goes_files("data/scans")[0]
with open_abi_netcdf(source) as raw:
    print(raw.CMI_C13.dtype, raw.CMI_C13.attrs)

with open_native_scan(source, bands=[13]) as scan:
    print(read_native_point(scan, 13, latitude=43.65, longitude=-79.38))
```

`write_native_scan(source, destination)` writes all pairs to a new standalone Zarr group at position zero. Use the original NetCDFs directly when building a collection. Individual groups have no publication pointer or orbital index.

## Build from a list

Start with an explicit list of local NetCDF paths. This example includes every nested `.nc` file under `data/scans`. Use a fresh destination and keep the originals for independent publication checks.

```python
from pathlib import Path

from goesdatabuilder import build_time_series, publish_generation

files = list(Path("data/scans").rglob("*.nc"))
root = Path("output/from-list")
candidate = root / "generations" / "first"
build_time_series(files, candidate, prepare=True)
# Review candidate / "prepared.json" before switching readers.
publish_generation(root, "first", sources=files)
```

Planning runs before writing. It hashes the inputs, checks identities and groups compatible fields by native grid and definitions. Within each group it orders **all distinct scans by decoded observation time**. An hour can contain any number of scans. List order can change on resume or publication. Each distinct absolute path labels one input, so repeated paths collapse and identical basenames in distinct directories survive. Changing a path changes that inventory. Keep any [original provider locators and known gaps](observation_catalog.md#keep-original-provider-keys) with a labelled mapping instead of a path list.

The native groups preserve even scans excluded from the prepared view. A gap has no physical slot. An unreadable file or conflicting revision requires investigation. Publishing checks the whole inventory against the source files before switching readers.

## Plan native groups

For explicit planning, set the [recipe](configs/configuration.md) to your inventory and run the remaining examples in order. You can also pass a path list or labelled mapping directly to `plan_time_series` in Python.

```python
from goesdatabuilder import load_recipe, plan_time_series

recipe = load_recipe("configs/build.yaml")
sources = recipe.inventory()
options = {"bands": recipe.build_bands, "encoding": recipe.encoding}
plan = plan_time_series(sources, **options)
for group, revisions in plan["groups"].items():
    print(group, len(revisions))
```

Two labels with identical source bytes share an address. Conflicting revisions stop planning. Each group has one native grid and compatible packed field definitions. Within it, each revision occupies one zero-based time slot. The plan maps each digest back to its group and slot. Two groups can share a grid and have different DQF vocabularies.

## Resume a native collection

```python
from goesdatabuilder import build_time_series

candidate = recipe.root / "generations" / recipe.generation
build_time_series(sources, candidate, expected=plan, prepare=True, **options)
```

The builder writes each selected CMI and its own DQF without resampling. It records the original packing, fill declarations, projection, ordered scan axes, time bounds and source identity. A completion record binds each slot to the stored arrays and its catalogue. Passing `prepare=True` also evaluates membership. The Python default, `False`, stops after native storage.

### Measure full-disk support and daylight

Joint support counts pixels with non-fill CMI and their own non-fill, declared DQF. It includes finite flagged observations. Per selected band, zero support is permitted for C01–C06 and excludes a scan for C07–C16. Daylight is a separate geometric statistic. Missing or contradictory evidence blocks preparation. For an independent [catalogue inspection](observation_catalog.md), run the following on the same inventory.

```python
from goesdatabuilder import GOESMetadataCatalog

catalog = GOESMetadataCatalog.from_inventory(sources, measure_full_disk=True)
if not catalog.validation_errors.empty:
    raise ValueError(catalog.validation_errors)
print(catalog.full_disk_selection(plan))
```

## Open a prepared collection

```python
import json

from goesdatabuilder import open_prepared_groups

decisions = json.loads((candidate / "prepared.json").read_text())["decisions"]
for digest, decision in decisions.items():
    print(digest, decision["status"], decision["reason"])

with open_prepared_groups(candidate, bands=recipe.read_bands, chunks={}) as groups:
    for group, ds in groups.items():
        print(group, ds.time.values)
```

The reader checks the candidate before yielding eligible observations. Excluded observations keep their catalogue, original slot and reason. A prepared position can therefore differ from the physical slot. Use `source_sha256` to find its address in `manifest.json`. Keep the candidate unchanged while reading it.

## Publish a local collection

```python
from goesdatabuilder import publish_generation

published = publish_generation(recipe.root, recipe.generation, sources=sources, **options)
```

Publication checks the inventory, packed codes, definitions, layout and measured support against the originals, including excluded scans. The publisher installs the verification record before atomically replacing `CURRENT.json`. Keep every published generation used by readers immutable and available.

| Location | Purpose |
|---|---|
| `CURRENT.json` | Local pointer to the current verified generation |
| `generations/<name>/manifest.json` | Plan, source revisions, group IDs and physical slots |
| `groups/<group_id>.zarr` | Native arrays and declarations within the generation |
| `catalog/<source_sha256>/` | Per-revision source declarations and measured statistics |
| `prepared.json` | Eligibility decision and reason for each revision |
| `index.bin` | Time lookup and digests for metadata and encoded objects in indexed publications |
| `verified.json` | Verification record binding the generation to its checked contents |

Paths after `manifest.json` are relative to the generation. Use `open_goes` for an [orbital time series](analysis.md). Use `open_published_groups` for compatible groups before orbital selection. The group reader also exposes the pinned generation for provenance lookups.

```python
from goesdatabuilder import open_published_groups

with open_published_groups(recipe.root, bands=[13], decode_cf=False) as (generation, groups):
    for group, ds in groups.items():
        print(generation, group, ds.CMI_C13.dtype, ds.DQF_C13.attrs["flag_meanings"])
```

For this example include C13 in the build. Omit `bands` to inspect all stored pairs. Indexed readers check encoded objects as they are requested, including during delayed computation. Earlier local publications use a full integrity check on open. A direct `xr.open_zarr` on a physical group bypasses these checks and can include excluded slots.

### Measurement precision

Use the decoded group or orbital readers for analysis. They restore the source types of CMI scale and offset before xarray decodes the signed codes. For older headers without recorded types, the reader applies float32 packing only if it reproduces the original group identifier. Untyped JSON numbers can otherwise change the precision of a direct read. For a mean, choose the support, weighting and accumulation precision explicitly.

## Copy a published generation to a Zarr store

Use `copy_generation(recipe.root, destination)` or the [named backend example](configs/configuration.md#select-a-backend). Supply a writable, listable Zarr Store or StorePath at a **fresh, empty prefix reserved for one writer** outside the local publication. The application owns the store and its credentials.

The copy checks the current indexed generation, writes and reads back every object, checks index range access and installs `verified.json` last. Budget for a complete readback. Listing cannot prevent another writer from racing the copy. Keep the prefix immutable. A later reader can supply a read-only store at that prefix to `open_goes`. Keep it open until the computation finishes. Remote readers use the prefix directly and need byte ranges for `index.bin`.

## Recovery

| Symptom | Action |
|---|---|
| Build interrupted before a slot completed | Repeat the build with the same inputs, representation and destination. The builder checks completed slots and rewrites unfinished ones. |
| A committed slot fails verification | Preserve the failed candidate and diagnose the discrepancy. Rebuild into a fresh generation if required. |
| Inventory, bands or encoding changed | Choose a new generation. Keep the previous verification record and recipe. |
| Publication reports an error after the pointer changed | Inspect `CURRENT.json` and reopen the selected generation. The rename can succeed before a directory sync fails. |
| Copy failed or its last response was lost | Check the original prefix for a valid seal. Preserve partial output for diagnosis. Use a fresh prefix for a retry. |
| A lazy read fails verification | Record the generation and affected object. Missing or changed bytes are an integrity failure. Substituting a fill value would change the observation. |
