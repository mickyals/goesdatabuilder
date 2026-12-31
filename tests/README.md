# Testing GOESDataBuilder

From a checkout with Python 3.12 or later, install the YAML and development extras. Tests use local inputs. They leave the originals and published fixtures unchanged.

```bash
python -m pip install -e '.[dev,yaml]'
python -m unittest discover -v
python -m ruff check goesdatabuilder tests notebooks/tutorial_maps.py notebooks/01_native_goes.ipynb
python -m ruff format --check goesdatabuilder tests notebooks/tutorial_maps.py
```

The suite never downloads files. With no fixture paths set, discovery runs the offline checks and skips tests that need local data. A skipped test does not verify a build against the originals.

## Check a specific example

| Example | Test | Inputs |
|---|---|---|
| [Hourly and four-hourly sampling](../goesdatabuilder-docs/analysis.md#sample-by-utc-hour) | `python -m unittest -v tests.test_sampling.September.test_hourly_and_four_hourly` | Included September inventory. Checks 166 recorded timestamps against 176 expected hours without reading images. |
| [June source pixel](../notebooks/01_native_goes.ipynb) | `python -m unittest -v tests.test_reference` | Set `GOES_TEST_SOURCE` to check the C13 measurement, flag and pixel address in the Toronto original. |
| [Geographic and native temperatures](../goesdatabuilder-docs/migration.md#why-a-value-can-change) | `python -m unittest -v tests.test_historical_zarr.GeographicBaseline.test_geographic` | Set `GOES_TEST_SOURCE` and `GOES_TEST_LEGACY` to check the historical cell. Use the June source check above for the native pixel. |
| [Atlantic window](../README.md#read-a-time-series) | `python -m tests.verify_regions` | Set `GOES_TEST_DATA` and `GOES_TEST_ROOT` for the [six-source publication](#six-source-publication). The check projects every source centre independently and compares the mask, C13 values and flags. |

## Local fixtures

| Environment variable | Supply |
|---|---|
| `GOES_TEST_DATA` | Directory with the six original filenames from the [source manifest](fixtures/goes16-point-checks.csv), either flat or each under its SHA-256 directory. |
| `GOES_TEST_SOURCE` | Path to the original `G16-20240628-18` NetCDF file. |
| `GOES_TEST_ROOT` | Local root of a verified six-source indexed publication using the default representation. |
| `GOES_TEST_SEPTEMBER` | Optional local publication for the [September gap trial](verify_interval.py), 8 September 21 UTC through 9 September 20 UTC. |
| `GOES_TEST_SEPTEMBER_DATA` | Corresponding original cache with each file under its SHA-256 directory. |
| `GOES_TEST_LEGACY` | Optional [historical 3 × 3 Toronto geographic store](test_historical_zarr.py) for the same June scan, with the `GOES-East` group and bands 13 and 15. |

Use the URL column of the manifest to obtain the original University of Toronto files. Preserve their names. The fixture loader verifies manifest integrity, sizes and file digests.

Run `python -m unittest -v tests.test_sampling` with both September variables set to include the 14-scan publication. The extra test checks the schedule before reading imagery and compares the selected Atlantic C13 pair with the digest-verified 08:05 original.

## Six-source publication

Set `GOES_TEST_DATA` and choose a **new** `GOES_TEST_ROOT` on a local POSIX filesystem. With these variables exported, run the following in Python. Reuse an existing verified fixture by setting the root directly and skipping construction.

```python
import os
from pathlib import Path

from goesdatabuilder import build_time_series, plan_time_series, publish_generation
from tests.reference import verified_inventory

files = verified_inventory()
sources = {row["case_id"]: path for path, row in files.items()}
plan = plan_time_series(sources)
assert plan["inventory"] == {row["case_id"]: row["file_sha256"] for row in files.values()}

root = Path(os.environ["GOES_TEST_ROOT"])
if root.exists():
    raise FileExistsError(root)
build_time_series(sources, root / "generations" / "first", expected=plan, prepare=True)
publish_generation(root, "first", sources=sources)
```

Run discovery again with the relevant variables exported. Full-disk tests require space for disposable stores. Store transfer checks also hold an encoded six-source copy in memory and use a Zarr installation with fsspec support. Run the groups separately on smaller machines. The [regional check](verify_regions.py) independently projects the full disk and verifies the Toronto and Atlantic selections.

```bash
python -m unittest -v tests.test_publication_index tests.test_queries tests.test_interpolation
python -m tests.verify_regions
python -m unittest -v tests.test_store_publication
```


## September gap fixture

The [inventory](fixtures/intervals/g16-20240904-176.csv) pins the expected hours, digests and source links. Place each original under `$GOES_TEST_SEPTEMBER_DATA/<file_sha256>/<filename>`. To build a new 24-hour control, choose a fresh path for `GOES_TEST_SEPTEMBER` and run the following from the repository root.

```bash
python -m tests.verify_interval tests/fixtures/intervals/g16-20240904-176.csv \
    "$GOES_TEST_SEPTEMBER_DATA" --gap-trial "$GOES_TEST_SEPTEMBER"
```
