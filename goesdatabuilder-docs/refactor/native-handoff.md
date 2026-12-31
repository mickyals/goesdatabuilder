# July compression and throughput protocol

See [storage and verification](../storage.md) for the local build and transfer protocol and [geographic analysis](../analysis.md#the-atlantic-region) for the Atlantic example. The receiving team owns the [live S3 checks](REAL-DATA.md#configured-store-checks).

## Compare compression and throughput on the July week

**Check the comparison first.** The [payload study](runs/2026-12-31-compression.md) screened eleven settings and repeated the two finalists on the full inventory in memory. The smaller finalist used Blosc with Zstd level 3 and **byte shuffle** (`shuffle: shuffle`). The [launcher](../../tests/profile_week.sh) reads [blosc.yaml](../../configs/blosc.yaml), which uses **bitshuffle**. Running it unchanged answers the original comparison. To evaluate the smaller finalist, first agree on the comparison, then build with that encoding and query the resulting generation. Keep the default and the original trial records intact.

### What remains to measure

- **Build and preparation.** Time source planning, initialisation, writes, readback, catalogue evidence, completion records and eligibility decisions through `prepared.json`. A completed scan here means a committed native slot, including any later exclusion.
- **Publication.** Time source replanning, checking the candidate and all its slots against the originals, constructing the index, sealing the generation and switching `CURRENT.json`. This is local publication. Upload, remote readback and analysis queries have their own timings.
- **RATE.** Divide the total wall time from the start of construction through successful publication by the number of committed scans. The 176-hour inventory contains one chosen file per hour. Download time is outside this measurement.
- **DRIFT.** Check whether work slows or resources accumulate over the run. Compare the first and last 24 committed scans and their matching verification intervals. Check the slowest rolling 24 as well. Investigate growth even when the overall mean passes. The [profiler](../../tests/profile_native.py) samples resident memory and file descriptors at stage boundaries and records local requests, bytes and I/O. Record any retries separately. It has no dedicated retry counter.

Use the checkout and the [verified July inputs](REAL-DATA.md#hourly-interval-caches) on Linux. The launcher checks the pinned manifest and sizes, then each timed planner checks every file digest. The interval covers **176 consecutive hours** from 3 July 00 UTC through 10 July 07 UTC. September is a separate missing-hour control.

Check available space and inodes for **two** full outputs before launching. Each contains 811,008 science objects at the default layout, plus metadata. Allow several hours per build. Run on an otherwise quiet machine. A fresh output directory is required. The launcher creates it and leaves existing data untouched. Run from the repository root. Set the interpreter, input directory and output parent to locations on your system.

```bash
export PY="$(command -v python)"
export JULY_CACHE=/path/to/july-inputs
export OPENBLAS_NUM_THREADS=1 DASK_NUM_WORKERS=2
df -h /path/to/output
df -i /path/to/output
bash tests/profile_week.sh /path/to/output/july-comparison-01
```

`JULY_CACHE` contains the digest directories. The two recipes provide only the encodings for this benchmark. The launcher fixes the inventory, local destination, 16 bands and generation name. With the supplied recipes, both runs use 1 × 452 × 452 chunks, no sharding, no transpose and little-endian bytes. The first uses Zstd level 0. The second uses Blosc with Zstd level 3 and bitshuffle. This compares two compressor configurations. To isolate sharding, keep the codec constant and change only `shards` in a separate pair of trials. Save the run order and note cache and system load. No filesystem cache eviction is performed.

| Output under the new directory | What to compare |
|---|---|
| `revision.txt`, `code.sha256`, YAML and manifest copies | Exact implementation, settings and inventory |
| `build/` and `blosc/` | Separate verified publications plus `settings.json`, `events.csv` and `summary.json` |
| `summary.json` | Packed bytes divided by encoded science bytes, throughput, full elapsed seconds per scan, first and last 24 commit and verification distributions and slowest rolling 24 paired intervals |
| `events.csv` | Individual phase times, resident memory, descriptors, LocalStore operations, bytes and Linux process I/O. Nested timers overlap. |
| `build.reads` and `blosc.reads` | Separate processes measuring opening, points, reductions, exact and empty intervals, the temporal boundary, Toronto and Atlantic target estimates and one full Atlantic native box |

The time target is 60 seconds per scan, with a sustained mean ceiling of 120 seconds **through publication**. Compare median and linearly interpolated p95, resources and I/O in the first and last 24. The slowest rolling day combines the 24 commit and corresponding verification intervals. Shared planning, preflight and finalisation also count in the overall mean. Geometry and retrieval times are separate. A short trial cannot pass RATE or DRIFT. Any error stops the launcher and preserves the logs and candidate. Use a fresh directory for a comparable repeat.
