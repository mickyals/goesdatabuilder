# Configuration

A recipe describes one local collection, the inputs to preserve and the representation to verify. [configs/build.yaml](../../configs/build.yaml) is a complete example. The command line and `load_recipe` use the same settings. The Python API also accepts these choices directly.

## Minimal recipe

Save this file as `configs/collection.yaml`. Each path starts at the directory containing the YAML file. A relative path stays relative to that directory even when the command runs elsewhere.

```yaml
root: ../output/goes
generation: first
sources: ../data/scans
```

| Key | Required or default | Meaning |
|---|---|---|
| `root` | Required | Local POSIX publication directory. Named generations live under `generations/`. |
| `generation` | Required | One name beginning with an ASCII letter or digit, followed by letters, digits, `_`, `-` or `.`. |
| `sources` | Required | Local directory, list of local file paths or mapping of labels to local files and known gaps. |
| `build_bands` | All 16 | Unique integers from 1 through 16. Each stores one CMI/DQF pair. |
| `read_bands` | All built bands | Nonempty subset opened by `recipe.open`. The example file selects `[13]`. |
| `backend` | `local` | Where to read the publication. Any other name identifies a store supplied in Python. |
| `encoding` | See below | Lossless Zarr v3 representation of the science arrays. |

Use nonempty lists for both band selections. The loader orders them by band number. Omit optional keys to use their defaults. Unknown settings, duplicate keys, blank values and implicitly typed labels are rejected. Quote labels that look like dates, numbers or booleans. Paths are local filesystem names. Use absolute paths or recipe-relative paths in place of shell variables or URLs.

## Define the population

A source directory includes **every nested `.nc` file**, even beside a catalogue or under duplicate basenames. Each relative path becomes its label. To supply specific files, use a list. Its paths are relative to the recipe and their absolute paths become the labels. Order is optional. The planner orders each compatible group by decoded observation time.

```yaml
sources:
  - ../data/scans/first.nc
  - ../data/scans/second.nc
```

To preserve [original provider keys](../observation_catalog.md#keep-original-provider-keys), use complete unsigned locators as quoted labels. Keep the values local. For known gaps, use a mapping with a unique label for each missing entry.

```yaml
sources:
  "2024-06-28T04": ../data/scans/first.nc
  "2024-06-28T05": null
  "2024-06-28T18": ../data/scans/second.nc
```

Only literal `null` declares a gap. A missing file stops the build. Labels identify inventory entries. The time coordinate comes from the observation. Identical bytes under different labels share a physical slot.

Choose `build_bands` according to the research question. Each selected C07–C16 pair must have positive joint measurement and flag support somewhere on the disk for a scan to be eligible. Selected C01–C06 may have zero support. A partial build can therefore select a different population. Changing `read_bands` leaves membership unchanged. See [how support is measured](../observation_catalog.md).

## Choose the representation

The defaults below apply to the selected science arrays. Each supplied key replaces its complete default value. Save the recipe with the study so the representation can be reproduced.

```yaml
encoding:
  chunks: [1, 452, 452]
  shards: null
  filters: []
  serializer: {name: bytes, endian: little}
  compressors: [{name: zstd, level: 0, checksum: false}]
```

| Setting | Valid choices and implications |
|---|---|
| `chunks` | Positive integer sizes in `[time, y, x]` order. Choose the spatial dimensions for the expected read windows. |
| `shards` | `null` or a shape containing whole chunks along each axis. A reader verifies the whole physical object, including a shard, before serving a range. |
| `filters` | Empty list or reversible `transpose` operations. Each `order` permutes `[0, 1, 2]`. |
| `serializer` | `bytes` with `little` or `big` endian order. |
| `compressors` | Ordered list of `zstd`, `blosc`, `gzip` or `crc32c` codec specifications. CRC32C adds a checksum. Use `[]` for uncompressed bytes. |

Both chunks and shards span **one observation**. This allows an interrupted slot to be rewritten independently. A chunk can extend past an image edge. The storage axes and packing remain recoverable after decoding the codec pipeline.

For example, the following settings store four chunks per full shard and expose C13 to the reader. This is a representation choice, without a throughput claim.

```yaml
build_bands: [1, 13, 15]
read_bands: [13]
encoding:
  chunks: [1, 452, 452]
  shards: [1, 904, 904]
  filters: [{name: transpose, order: [0, 2, 1]}]
  serializer: {name: bytes, endian: big}
  compressors: [{name: blosc, cname: zstd, clevel: 3, shuffle: bitshuffle}]
```

The planner freezes the inventory, build bands and encoding. Use a new generation if any change. [Publication](../storage.md#publish-a-local-collection) checks the actual layout, codes and declarations against the plan and originals.

## Select a backend

Construction and verification always use `root`. For a second destination, set `backend: lab` in the recipe. Supply a configured Zarr Store or StorePath under that name. Keep credentials, endpoint details and drivers with the application. A local store outside the publication illustrates the same interface.

```python
from goesdatabuilder import load_recipe
from zarr.storage import LocalStore

recipe = load_recipe("configs/collection.yaml")  # backend: lab
with LocalStore("output/replica") as destination:
    stores = {"lab": destination}
    prefix = recipe.copy(stores=stores)  # once, into a fresh empty prefix
    with recipe.open(stores=stores, orbital_slot="GOES-East") as east:
        print(east.time.values)
```

A subsequent reader only needs `recipe.open` and access to the copy. Both methods check the generation name. Retain an immutable prefix and keep the caller’s store open through computation. See [transfer requirements and recovery](../storage.md#copy-a-published-generation-to-a-zarr-store).

## Related guides

[Build and verify](../storage.md) · [Read a region](../analysis.md) · [Migrate a legacy recipe](../migration.md#migrating-a-legacy-yaml-file)
