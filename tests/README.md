# Testing GOESDataBuilder

From a checkout with Python 3.12 or later, install the YAML and development extras. Tests use local inputs. They leave the originals and published fixtures unchanged.

```bash
python -m pip install -e '.[dev,yaml]'
python -m unittest discover -v
python -m ruff check goesdatabuilder tests notebooks/tutorial_maps.py notebooks/01_native_goes.ipynb
python -m ruff format --check goesdatabuilder tests notebooks/tutorial_maps.py
```

Without the optional originals, discovery runs offline controls and reports skipped tests. Record skips separately. Scientific acceptance requires the [University of Toronto originals and independent checks](../goesdatabuilder-docs/refactor/REAL-DATA.md). The test suite never downloads source files.

## Local fixtures

| Environment variable | Supply |
|---|---|
| `GOES_TEST_DATA` | Directory with the six original filenames from the [source manifest](../goesdatabuilder-docs/refactor/goes16-point-checks.csv), either flat or each under its SHA-256 directory. |
| `GOES_TEST_SOURCE` | Path to the original `G16-20240628-18` NetCDF file. |
| `GOES_TEST_ROOT` | Local root of a verified six-source indexed publication using the default representation. |
| `GOES_TEST_SEPTEMBER` | Optional local publication for the [September gap trial](../goesdatabuilder-docs/refactor/runs/2026-12-30-intervals.md#offline-checks), 8 September 21 UTC through 9 September 20 UTC. |
| `GOES_TEST_SEPTEMBER_DATA` | Corresponding original cache with each file under its SHA-256 directory. |
| `GOES_TEST_LEGACY` | Optional 3 × 3 Toronto geographic control from the [historical build procedure](../goesdatabuilder-docs/refactor/runs/2026-12-30-consolidation.md#commands). |

Use the URL column of the manifest to obtain files. Preserve their names. The fixture loader verifies manifest integrity, sizes and file digests. Historical experiment logs retain the variable names used at the recorded revision.

Run `python -m unittest -v tests.test_sampling` for the September inventory. With both September variables set, the second test reopens the 14-scan trial, checks scheduling without imagery reads and compares the selected Atlantic C13 pair with the digest-verified 08:05 original. It leaves the publication unchanged.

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

For research records, see the [mathematical framework](../goesdatabuilder-docs/refactor/GOES-refactor-framework.md), [run history](../goesdatabuilder-docs/refactor/PLAN.md), [July compression comparison](../goesdatabuilder-docs/refactor/runs/2026-12-31-compression.md) and [full publication throughput protocol](../goesdatabuilder-docs/refactor/native-handoff.md). Performance runs use their own inventories and destinations.
