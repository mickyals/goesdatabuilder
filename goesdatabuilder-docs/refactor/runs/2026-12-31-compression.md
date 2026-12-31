# July lossless compression comparison

Working tree on `refactor/native-goes-zarr` above `e62dff7a778464d5799b5d29d4aadbe979a55ecf`. Measure whether a lossless alternative reduces science payload bytes over the [complete July inventory](../intervals/g16-20240703-176.csv). The [full publication benchmark](../native-handoff.md) separately tests elapsed time through verification and publication.

## Protocol

The population is 176 hourly GOES-16 ABI-L2-MCMIPF originals from 3 July 2024 00 UTC through 10 July 07 UTC. Use every original, all 16 CMI and DQF pairs and every pixel of the 5,424 × 5,424 disk, including space, fill values and flagged observations. No quality filtering, interpolation, eligibility selection or temporal compression. Compare the same signed arrays at identical addresses. Source sizes, observation IDs and digests must match the pinned Toronto manifest.

Screen the 04 and 18 UTC scans on 3 July. Rank alternatives by the **sum of encoded science chunk bytes** on those two scans. Compare the smallest alternative and [the default](../../../configs/build.yaml) on all 176 scans, including the two screening observations. This measures that fixed inventory. It does not estimate out-of-sample performance. Alternate the encoding order by hour. Keep one time slot per chunk and sharding disabled.

[The experiment](../../../tests/profile_compression.py) reads each raw signed variable with automatic mask and scaling disabled. It uses the package's representation validator and Zarr v3 codec options. An in-memory store retains one field at a time. Write all chunks, including all-zero flags, count physical science keys and bytes, decode and require exact dtype and array equality before recording a result. The uncompressed numerator is the sum of original selected array byte counts. The denominator excludes Zarr metadata, catalogues, receipts, index, filesystem allocation, replication and transport. Original NetCDF file sizes include other variables and metadata.

## Reproduction

From the repository root with the [test environment](../../../tests/README.md) and July originals in digest directories, choose a fresh output directory.

```bash
export ZARR_ASYNC__CONCURRENCY=4 ZARR_THREADING__MAX_WORKERS=2
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
nice -n 8 python -B -u -m tests.profile_compression "$JULY_CACHE" /path/to/new-output --workers 2
```

The two worker processes each open one original at a time. Each row records one scan and configuration. `write_s` and `read_s` time the in-memory Zarr assignments and reads only. They overlap across workers. Concurrent regression work and normal desktop activity affect elapsed times. The measured sizes are independent of the timing comparison. This experiment creates no publication and leaves RATE and DRIFT open.

The run used Python 3.14 on Linux with an Intel Core i5-1130G7, 15 GiB of addressable RAM, NumPy 2.6.0, netCDF4 1.7.6, Zarr 3.5.0 and numcodecs 0.18.0. The script SHA-256 was `a954a430a1825d1258fbcac4055d9ddb638f75701f7c388f88395896cc0663cb`. The settings SHA-256 was `9dda2cec5be63b79ea1dc8280d0a7734f4445cc74e7f3917a768cef3bdb6b31b`. The processor was shared with correctness checks, a catalogue timing comparison and desktop applications.

## Screening results

[Settings](2026-12-31-july-settings.json) · [Screening records](2026-12-31-july-screen.csv)

Each name identifies the complete encoding. The default uses Zstd level 0, little-endian bytes, no filter and 1 × 452 × 452 chunks. `big-endian` and `transpose` each change a single setting. The two `chunks` variants change only the spatial dimensions. `blosc-bitshuffle` uses Blosc with Zstd level 3 and bitshuffle. Compare the other Blosc rows with that row to isolate shuffle, compressor, level or chunk size.

| Configuration | Science chunks | CMI bytes | DQF bytes | Total GiB | Packed / stored | Change vs default |
|---|---:|---:|---:|---:|---:|---:|
| `baseline` | 9,216 | 649,098,331 | 948,062 | 0.6054 | 4.345× | +0.00% |
| `zstd-1` | 9,216 | 712,942,046 | 958,849 | 0.6649 | 3.956× | +9.82% |
| `blosc-bitshuffle` | 9,216 | 591,082,311 | 1,000,062 | 0.5514 | 4.770× | -8.92% |
| `blosc-shuffle` | 9,216 | 580,134,362 | 1,247,644 | 0.5415 | 4.858× | -10.56% |
| `blosc-lz4` | 9,216 | 688,495,900 | 11,381,937 | 0.6518 | 4.035× | +7.67% |
| `blosc-level5` | 9,216 | 583,445,634 | 1,225,299 | 0.5445 | 4.831× | -10.06% |
| `big-endian` | 9,216 | 649,537,346 | 948,062 | 0.6058 | 4.342× | +0.07% |
| `transpose` | 9,216 | 656,525,984 | 1,084,877 | 0.6124 | 4.295× | +1.16% |
| `chunks-226` | 36,864 | 656,476,067 | 1,220,622 | 0.6125 | 4.294× | +1.18% |
| `chunks-904` | 2,304 | 656,294,227 | 903,240 | 0.6121 | 4.297× | +1.10% |
| `blosc-904` | 2,304 | 587,970,040 | 951,306 | 0.5485 | 4.796× | -9.40% |

## Full interval

[Per-scan records](2026-12-31-july-week.csv) cover 176 distinct IDs for each representation. Both screening scans reproduced the same byte totals in the second pass. Each representation round-tripped 165,692,178,432 signed codes, including every fill and flag. The packed arrays total 231.469 GiB. The corresponding original NetCDF files occupy 47.385 GiB.

| Configuration | Science chunks | CMI bytes | DQF bytes | Total GiB | Packed / stored | Change vs default |
|---|---:|---:|---:|---:|---:|---:|
| `baseline` | 811,008 | 55,368,054,266 | 79,936,143 | 51.6400 | 4.482× | +0.00% |
| `blosc-shuffle` | 811,008 | 49,612,816,264 | 106,077,306 | 46.3043 | 4.999× | -10.33% |

`blosc-shuffle` used 5.336 GiB less than the default across the interval. It used fewer bytes on 176 of 176 scans. Per-scan savings ranged from 9.52% to 10.93% with median 10.23%. The relative change in the table uses summed byte counts. It is independent of the order and elapsed time of individual operations.

### Cost of the smaller representation

The winning setting was **Blosc with Zstd level 3 and byte shuffle**, a 1 × 452 × 452 chunk shape, no shards, no array filters and little-endian bytes. The shuffle is a Blosc option. It is separate from the Zarr transpose filter. The checked-in [Blosc trial](../../../configs/blosc.yaml) uses bitshuffle. To reproduce the winning alternative in a build, replace only the `compressors` entry under `encoding` in [the default recipe](../../../configs/build.yaml) with the following and choose a new generation.

```yaml
compressors: [{name: blosc, cname: zstd, clevel: 3, shuffle: shuffle}]
```

CMI bytes fell 10.39%. DQF bytes grew 32.70%, an increase of 24.93 MiB across the week. A single encoding applies to both kinds of field. The combined lossless payload used 2.28% fewer bytes than the original NetCDF files. That comparison excludes the extra space required to publish a Zarr generation.

| Median time per full scan | Default | Blosc with byte shuffle |
|---|---:|---:|
| Write 32 fields to in-memory Zarr | 12.62 s | 16.19 s |
| Read back 32 fields | 7.09 s | 7.09 s |

The screen took 411.3 seconds. The paired 176-hour pass took 5,435.2 seconds (90.6 minutes), including opening sources, hashing, reading fields, both encodings, decoding and checking equality with two concurrent workers. The smaller representation took longer to write. Whole-store throughput depends on the filesystem, candidate preparation, verification and publication.

### Audit the results

Require one row for each expected case and configuration, 4,608 physical chunks per scan for both finalists, and the same source file size as the manifest. Both screen cases must reproduce the same counts and sizes on the second pass. Sum CMI and DQF bytes over all rows per setting before computing the ratio. Use the same positive numerator for each representation. The archived CSVs use LF line endings.

| Record | SHA-256 |
|---|---|
| `2026-12-31-july-screen.csv` | `de76dbc3a224de334800871275f657b2b8434f1cf2a0d4c9a12426654ea093ac` |
| `2026-12-31-july-week.csv` | `04066963280270f42883e6aa8ca4f1b4727ee3173a968d1331ce43f835d484fb` |

Retain the existing default. The next decision is whether to prioritise the smallest payload or faster construction on the intended storage backend. Use a matched full publication and regional read trial to evaluate that choice.
