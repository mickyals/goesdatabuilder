# Native GOES build and verification

## Build a collection

From a checkout with Python 3.12 or later, install the project with `python -m pip install '.[yaml]'` in the environment chosen for the build. Use a dedicated local POSIX filesystem and one coordinator. Keep original NetCDFs unchanged through publication. Keep any published generations used by readers.

1. Copy [configs/build.yaml](../configs/build.yaml) to the working directory as `collection.yaml`. Set paths relative to that file. Use a fresh publication root and generation. A directory means every nested `.nc`. A labelled mapping can include known gaps as literal `null`.
2. Choose the build bands. The example preserves all 16 pairs and opens C13. A partial build measures the declared pairs. Each selected C07–C16 must have positive paired support somewhere on the full disk. Darkness alone never excludes a reflective band. A new selection at read time has no effect on membership.
3. Choose a [lossless representation](../README.md#choose-bands-representation-and-backend). Save the recipe with the research records. Changing build bands, representation or inventory requires a new generation. Set `backend: local` for local retrieval.
4. Run the two commands below separately. Inspect errors before retrying. An interrupted build can resume by repeating the same build command. A completed slot with damaged evidence stops recovery. Preserve the failed destination for diagnosis.
5. Check a known time and location against the original. Record the code revision, recipe, manifest, prepared decisions, generation seal, source IDs, and measured differences with the results.

```bash
python -m goesdatabuilder build collection.yaml
python -m goesdatabuilder publish collection.yaml
```

The build writes a candidate under `root/generations/<generation>`. Its `manifest.json` maps inventory labels and revision digests to physical slots, `catalog/` holds measured support and declarations, and `prepared.json` records eligibility and reasons. Publication independently checks the stored codes and metadata against each original including exclusions. Only then does it switch `CURRENT.json`. Preparation and publication perform no interpolation.

## Inspect the Atlantic region

Use C13 in both band lists. Replace the time with one present in the collection. The Atlantic bounds here follow the original north, west, south, east convention of 30, −105, 0, 0.

```python
from goesdatabuilder import load_recipe, select_geographic

recipe = load_recipe("collection.yaml")
hour = slice("2024-07-03T00", "2024-07-03T00")
with recipe.open(orbital_slot="GOES-East", time=hour) as east:
    if east.sizes["time"] != 1:
        raise ValueError("Choose one prepared observation")
    box = select_geographic(east, latitude=(0, 30), longitude=(-105, 0))
    print(box.source_sha256.values, int(box.in_region.sum()))
    image = box[["CMI_C13", "DQF_C13"]].compute()
```

This returns native centres and masks, with the original flags. For a local target inside the Atlantic, use the [explicit interpolation example](analysis.md) with a source window of 14.9–15.1° N, 55.1–54.9° W and target (15, −55). For a large series, choose a time slice before computing the box. Keep the reader open through computation.

## Copy to a configured backend

For remote use, the receiving team supplies an authenticated Zarr Store or StorePath and reserves a fresh, empty prefix with one writer. Set `backend: lab` in a copy of the recipe and follow the [named store example](../README.md#choose-bands-representation-and-backend). The YAML name selects a Python object. Credentials and drivers stay with its owner. No storage service is contacted by the local build and publish commands.

The copy checks the local commitments, writes and reads back every object, then installs the final seal. Do not reuse a failed prefix. If the final response is lost, inspect the prefix before deciding whether it sealed. Reopen independently using read-only credentials and repeat the source checks. Keep the prefix immutable. Record operations, retries, bytes and elapsed time through readback separately. [Live S3 checks](refactor/REAL-DATA.md#configured-store-checks) remain with the receiving team.

## Compare compression and throughput on the July week

Use the checkout and the [verified July cache](refactor/REAL-DATA.md#hourly-interval-caches) on Linux. The launcher checks the pinned manifest and sizes, then each timed planner checks every file digest. The interval covers **176 consecutive hours** from 3 July 00 UTC through 10 July 07 UTC. September is a separate missing-hour control.

Check available space and inodes for **two** full outputs before launching. Each contains 811,008 science objects at the default layout, plus metadata. Allow several hours per build. Run on an otherwise quiet machine. A fresh output directory is required. The launcher creates it and leaves existing data untouched. Run from the repository root. On this workstation the existing environment and cache can be used directly.

```bash
export PY="$HOME/.cache/goesdatabuilder/m01-a002273/venv/bin/python"
export JULY_CACHE="$HOME/.cache/goesdatabuilder/m042/g16-20240703-176"
export OPENBLAS_NUM_THREADS=1 DASK_NUM_WORKERS=2
df -h "$HOME/.cache/goesdatabuilder"
df -i "$HOME/.cache/goesdatabuilder"
bash tests/profile_week.sh "$HOME/.cache/goesdatabuilder/july-comparison-01"
```

On another machine point `PY` to the project interpreter and `JULY_CACHE` to the digest directories. The two recipes provide only the encodings for this benchmark. The launcher fixes the inventory, local destination, 16 bands and generation name. With the supplied recipes, both runs use 1 × 452 × 452 chunks, no sharding, no transpose and little-endian bytes. The first uses Zstd level 0. The second uses Blosc with Zstd level 3 and bitshuffle. This compares two compressor configurations. To isolate sharding, keep the codec constant and change only `shards` in a separate pair of trials. Save the run order and note cache and system load. No filesystem cache eviction is performed.

| Output under the new directory | What to compare |
|---|---|
| `revision.txt`, `code.sha256`, YAML and manifest copies | Exact implementation, settings and inventory |
| `build/` and `blosc/` | Separate verified publications plus `settings.json`, `events.csv` and `summary.json` |
| `summary.json` | Packed bytes divided by encoded science bytes, throughput, full elapsed seconds per scan, first and last 24 commit and verification distributions and slowest rolling 24 paired intervals |
| `events.csv` | Individual phase times, resident memory, descriptors, LocalStore operations, bytes and Linux process I/O. Nested timers overlap. |
| `build.reads` and `blosc.reads` | Separate processes measuring opening, points, reductions, exact and empty intervals, the temporal boundary, Toronto and Atlantic target estimates and one full Atlantic native box |

The time target is 60 seconds per scan, with a sustained mean ceiling of 120 seconds **through publication**. Compare median and linearly interpolated p95, resources and I/O in the first and last 24. The slowest rolling day combines the 24 commit and corresponding verification intervals. Shared planning, preflight and finalisation also count in the overall mean. Geometry and retrieval times are separate. A short trial cannot pass RATE or DRIFT. Any error stops the launcher and preserves the logs and candidate. Use a fresh directory for a comparable repeat.
