# July benchmark review and bounded checks

31 December 2026. Working tree on `refactor/native-goes-zarr` above `ee48c61675db87c75524ac18861b01b2bf224000`. The question was how to compare the two [payload finalists](2026-12-31-compression.md) on the same observations. The [acceptance ledger](2026-12-31-representation.csv) remains at 24 passes. RATE and DRIFT are unrun. The full [July comparison](../native-handoff.md) remains with the researcher.

## Population

The researcher left future sampling open. For this trial retain the [176 Toronto revisions](../intervals/g16-20240703-176.csv). Their case IDs label UTC archive hours. The native time coordinate remains the decoded observation instant. No acquisition or publication policy changed.

The [June control](2026-12-31-aws.md) was checked again. An unsigned stream of the exact NOAA object matched every byte of the separately retained, digest-verified THREDDS file. The local hashed inspection returned one observation, 16 band rows, one quality row and no errors. At 18:04–18:06 UTC the coverage-start query returned no files and the decoded-time query returned that observation. Header inspection left full-disk eligibility unresolved.

| UTC selection | Toronto files | NOAA keys | Exact path and size matches | Toronto gap labels |
|---|---:|---:|---:|---:|
| 28 June 2024, 18 UTC | 1 | 6 | 1 | 0 |
| 3 July 00 through 10 July 07 | 176 | 1,057 | 176 | 0 |
| 4 September 00 through 11 September 07 | 166 | 980 | 166 | 10 |

The interval check compared catalogue and listing evidence only. Each cached manifest matched its pinned copy. Check the SHA-256 of each recorded catalogue XML and its dataset ID, path and HTTPServer service. For NOAA, list `https://noaa-goes16.s3.amazonaws.com/?list-type=2&prefix=ABI-L2-MCMIPF/2024/DDD/` for days 185–192 and 248–255. All responses had `IsTruncated=false` and the stated key count. Keep only hour prefixes present in the manifests. Compare each Toronto URL suffix after `GOES16/` with the complete object key including the creation suffix and compare byte sizes. Only the June control has fresh cross-provider byte verification.

- [8 July 11 UTC](https://noaa-goes16.s3.amazonaws.com/?list-type=2&prefix=ABI-L2-MCMIPF/2024/190/11/) contained seven keys. The other 175 July hours contained six each. The verified Toronto mode-4 file has observation time 11:02:43.212839040 UTC. Key counts alone cannot establish the number of eligible observations.
- All ten [September gaps](2026-12-30-intervals.md#what-a-gap-looks-like) lacked both a Toronto daily link and a NOAA key. The hourly THREDDS requests returned HTTP 404. The verified 9 September 00:35 scan retained signed Toronto C13 fill −1 with DQF 0. A missing pixel leaves the observation present.

**Controlled checks.** Two labels for the same June file and an explicit gap gave one planned slot. Inspecting the same file twice produced duplicate rows and an unresolved decision. Deliberately assigning the June file a July label was accepted by an unfrozen planner and rejected against the frozen July binding. Labels alone cannot verify a revision. For future acquisition, a separate record could link each exact provider locator to the case and measured digest. Keep any conflicting revisions for review. An incomplete transfer cannot declare an archive gap.

## Why 452 pixels

For `G16-20240628-18` (ID `3c31e389-8609-4cab-812a-97ddd1dd24d1`) CMI_C13 and DQF_C13 both use 226 × 226 source chunks. The 5,424-pixel axes admit all three trial widths without partial edges. One time slot per chunk isolates interrupted writes. The writer currently loads a whole field, so alignment by itself establishes no reduction in source reads.

The [Toronto point and Atlantic box](2026-12-30-intervals.md#toronto-and-the-atlantic) use different parts of the same disk. For each width, expand each request to complete intersecting chunks. Re-encode those signed source rectangles in memory with default Zstd level 0. Require identical dtype and codes after decoding. Count the combined CMI and DQF science payload once per chunk, excluding headers and index bytes.

| Spatial edge | Objects per 32-field scan | Toronto objects | Toronto bytes | Atlantic objects | Atlantic bytes |
|---:|---:|---:|---:|---:|---:|
| 226 | 18,432 | 2 | 70,046 | 266 | 7,908,373 |
| 452 | 4,608 | 2 | 261,639 | 80 | 9,147,629 |
| 904 | 1,152 | 2 | 985,559 | 20 | 9,250,734 |

The 452 results reproduce the earlier measured local requests and science bytes. The other widths are in-memory payload comparisons. Backend latency, concurrent reads and cache effects remain unmeasured here. The two-scan [screen](2026-12-31-compression.md#screening-results) also found slightly smaller total science bytes at 452 than at 226 or 904 with Zstd level 0. No universal optimum follows.

From the repository root with the [test environment](../../../tests/README.md) and `GOES_TEST_SOURCE` set to the verified daylight original, run this bounded check.

```python
from tests.reference import verified_source
from tests.profile_compression import measure, settings
import netCDF4
path, ref = verified_source()
variants = settings()
with netCDF4.Dataset(path) as src:
    src.set_auto_maskandscale(False)
    fields = [src[name] for name in ("CMI_C13", "DQF_C13")]
    assert all(f.chunking() == [226, 226] and f.shape == (5424, 5424) for f in fields)
    assert [int(f[638, 2545]) for f in fields] == [2861, 0]
    for name in ("chunks-226", "baseline", "chunks-904"):
        encoding = variants[name]
        _, n, _ = encoding["chunks"]
        print(name, "objects per scan", 32 * (5424 // n) ** 2)
        for region, ij in (("Toronto", ((638, 638), (2545, 2545))), ("Atlantic", ((1171, 2711), (1162, 5406)))):
            key = tuple(slice(a // n * n, (b // n + 1) * n) for a, b in ij)
            results = [measure(f[key], encoding) for f in fields]
            print(region, key, "chunks", sum(r[1] for r in results), "bytes", sum(r[0] for r in results))
```

## Bounded July trial

The full inventory passed manifest and size preflight. The timed calls were limited to `G16-20240703-00`, ID `93ca80cc-7ea1-473b-bbef-01365efd79d6`, SHA-256 `62088862ed26a3d8aab75d9084ed99ebe360d8b76e0150b6635c5f571fad2da1`. The private launcher copy changed only `--hours 176` to `--hours 1` in the argument list and used `--reverse`. The checked-in launcher still measures 176 hours. Each process used a new root on local POSIX with Python 3.14.2, Zarr 3.5.0, asynchronous concurrency 10, a 4 MiB NetCDF cache, two Dask workers and one OpenBLAS and OMP thread. No cache eviction. Desktop activity and focused tests overlapped the trial.

| Measured file | SHA-256 |
|---|---|
| `tests/profile_week.sh` | `d37076b1b232b2086038a68fefdea423c9b21c8c110ca359d48142fa6d93a906` |
| Private one-hour launcher | `ff52dfe71bc14b75c329128dfab744c3afc1773164bb33c4c189b540fcf4c9c0` |
| `tests/profile_native.py` | `c0775ef18bc533e868b3882562d7aec0c3c26277cbec5f6b088eb1a04a26ea15` |
| `tests/profile_queries.py` | `5f1369fa677e8fa22b76dc514ed7c8fa49f100ca289c69507bb5bd646f9bf2bc` |
| `configs/blosc-shuffle.yaml` | `e4cc6a65d0e2974a6ea6978629586f4fb62f78f14b01770dbe9a7670f6b3a4df` |

To repeat just the bounded calls, set `PY` and `JULY_CACHE` as in the [protocol](../native-handoff.md) and choose a fresh scratch parent. Keep the existing pilot and publications intact.

```bash
set -euo pipefail
export PROJ_NETWORK=OFF OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 DASK_NUM_WORKERS=2
out=$(mktemp -d)
args=(--manifest goesdatabuilder-docs/refactor/intervals/g16-20240703-176.csv --cache "$JULY_CACHE" --hours 1)
for name in blosc-shuffle build; do
    nice -n 8 "$PY" -B -u -m tests.profile_native "$out/$name" "${args[@]}" --recipe "configs/$name.yaml"
    nice -n 8 "$PY" -B -u -m tests.profile_queries "$out/$name" "${args[@]}"
done
"$PY" -B - "$out" <<'PY'
import sys
from pathlib import Path
from tests.profile_native import compare_pair

root = Path(sys.argv[1])
compare_pair(root / "build", root / "blosc-shuffle")
PY
```

### Results and limits

Both publications verified all 32 signed fields against the original. Each retained one eligible slot. The source bindings, fields, preparation rule and decisions agreed. Summing the 4,608 physical science objects in each generation reproduced both the [event rows](2026-12-31-july-review-events.csv) and the [earlier in-memory byte totals](2026-12-31-july-week.csv) for this revision.

| Execution order | Encoded science bytes | Through preparation (s) | Publication (s) | Total (s) | Toronto pair bytes | Atlantic box bytes |
|---|---:|---:|---:|---:|---:|---:|
| Blosc Zstd 3, byte shuffle | 266,929,603 | 49.147 | 34.581 | 83.728 | 220,162 | 7,786,363 |
| Default Zstd 0 | 298,368,899 | 55.431 | 34.898 | 90.330 | 253,515 | 8,980,802 |

Separate readers checked the Toronto C13 pair, reductions, exact and empty intervals, both interpolation examples and the full Atlantic box. Each point used two science objects, the empty interval used zero and the Atlantic box used 80. Both masks included 6,097,855 centres. One scan cannot exercise the 127/128 page boundary, establish sustained throughput or distinguish compressor timing from load and order effects.

### Regression checks

The following 15 tests passed without skips. Bash syntax, Ruff lint and formatting, whitespace checks and the two evidence checksum lists passed.

```bash
"$PY" -B -m unittest -v tests.test_profile_native tests.test_storage_options.Options tests.test_reference \
    tests.test_cli.OptionalYaml tests.test_cli.Recipe.test_explicit_labels_and_paths \
    tests.test_cli.Recipe.test_invalid_recipes_create_nothing \
    tests.test_cli.Recipe.test_directory_preserves_relative_labels_and_unexpected_names \
    tests.test_cli.Recipe.test_generation_path_checked_before_build
```

**Injected controls.** In a separate scratch checkout of the recipe inputs, substituting bitshuffle for byte shuffle stopped preflight before output creation. The [report tests](../../../tests/test_profile_native.py) reject omitted revisions, lost verification or publication events, reordered commits, changed membership and the wrong encoding. Controlled durations over 176 labels with reversed verification order put the slowest commit window first and the slowest paired window last. These checks exercise accounting only.

**Next action.** The researcher retains the complete pair of 176-hour builds, reader checks and evaluation against the [throughput protocol](../native-handoff.md). Preserve the earlier interrupted pilot and existing publications. No default switch follows from this check.
