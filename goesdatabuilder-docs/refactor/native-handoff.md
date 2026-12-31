# July compression and throughput protocol

See [storage and verification](../storage.md) for the local build and transfer protocol and [geographic analysis](../analysis.md#the-atlantic-region) for the Atlantic example. The receiving team owns the [live S3 checks](REAL-DATA.md#configured-store-checks).

## Compare compression and throughput on the July week

**Compare the two finalists.** The [payload study](runs/2026-12-31-compression.md) found a smaller science payload with slower median in-memory writes. The [launcher](../../tests/profile_week.sh) compares [default Zstd level 0](../../configs/build.yaml) with [Blosc Zstd level 3 and byte shuffle](../../configs/blosc-shuffle.yaml) (`shuffle: shuffle`). It checks both recipes against the [archived settings](runs/2026-12-31-july-settings.json). The separate [bitshuffle recipe](../../configs/blosc.yaml) remains available for reproducing earlier work. This comparison varies the compressor configuration as a whole.

**Why 1 × 452 × 452?** One time slot per object protects earlier scans when a writer retries an interrupted slot. An edge of 452 spans two source chunks of 226 pixels and divides 5,424 evenly. Each field uses 12 × 12 chunks. Smaller chunks reduce the bytes needed at a point. Larger chunks reduce the number of objects for a broad region. See the [June C13 measurements](runs/2026-12-31-july-review.md#why-452-pixels). Hold the layout fixed here so the compressor comparison has one varying factor.

### What remains to measure

- **Build and preparation.** Time source planning, initialisation, writes, readback, catalogue evidence, completion records and eligibility decisions through `prepared.json`. A completed scan here means a committed native slot, including any later exclusion.
- **Publication.** Time source replanning, checking the candidate and all its slots against the originals, constructing the index, sealing the generation and switching `CURRENT.json`. This is local publication. Upload, remote readback and analysis queries have their own timings.
- **RATE.** Divide the total wall time from the start of construction through successful publication by the number of committed scans. The 176-hour inventory contains one chosen file per hour. Download time is outside this measurement.
- **DRIFT.** Compare the first and last 24 committed scans and the verification intervals matched by revision. Investigate growth even when the overall mean passes. The [profiler](../../tests/profile_native.py) samples resident memory and file descriptors at stage boundaries and records successful LocalStore operations, bytes and process I/O. The retry count is unmeasured (`null`). Record any observed retries separately.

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

`JULY_CACHE` contains the digest directories. The recipes supply only the encodings. The launcher fixes the inventory, local destination, 16 bands and generation name. Both use 1 × 452 × 452 chunks, no shards, no filters and little-endian bytes. Each publication has its own reader process. Keep the worker settings and backend fixed and record competing load. There is no filesystem cache eviction. For an order check, use `bash tests/profile_week.sh --reverse /path/to/output/july-comparison-02` in a fresh destination with enough additional space. Keep each run's results separate.

| Output under the new directory | What to compare |
|---|---|
| `revision.txt`, `code.sha256`, `order.txt`, YAML, settings and manifest copies | Implementation, order, encodings and inventory |
| `build/` and `blosc-shuffle/` | Separate verified publications plus `settings.json`, `events.csv` and `summary.json` |
| `summary.json` | Packed bytes divided by encoded science bytes, throughput, elapsed seconds per scan, first and last 24 commit and verification distributions and two rolling windows |
| `events.csv` | Individual phase times, resident memory, descriptors, LocalStore operations, bytes and Linux process I/O. Nested timers overlap. |
| `build.reads` and `blosc-shuffle.reads` | Opening, points, reductions, exact and empty intervals, the temporal boundary, Toronto and Atlantic target estimates and one full Atlantic native box |
| `comparison.log` | After both reader checks, confirm the published encodings and require identical source bindings, fields, preparation rule and decisions, including exclusions |

The target is 60 seconds per scan, with a sustained mean ceiling of 120 seconds **through publication**. Use cumulative `total_s` at `published`. Subtract cumulative time at `prepared` for the publication component. The `seconds` column measures only the interval since the preceding event. Geometry and retrieval checks run separately.

Compare median and linearly interpolated p95, resources and I/O in the first and last 24. The [protocol](REAL-DATA.md#local-native-throughput) ranks contiguous days by mean commit interval (`slowest_24_commit`). The additional `slowest_24_commit_and_verify` pairs each commit with its independent verification. Both report endpoints, total seconds and seconds per scan. Shared work such as planning, preflight and finalisation counts in RATE. A short trial cannot pass RATE or DRIFT. Any error stops the launcher and preserves the logs and candidate. Use a fresh directory for a comparable repeat.
