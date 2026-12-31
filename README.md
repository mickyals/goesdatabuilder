# GOESDataBuilder

Build a time series from GOES Advanced Baseline Imager (ABI) full-disk NetCDF files and read it with xarray. GOESDataBuilder keeps the satellite’s original grid, packed measurements, quality flags and observation times in Zarr. You can follow a pixel back to its source file or estimate a value at a geographic target.

**[Getting started with GOESDataBuilder](notebooks/01_native_goes.ipynb)** walks through three GOES-16 scans. It includes source links, a check against the original Toronto pixel, and maps of Toronto, the Atlantic and the full disk. Run the notebook with [tutorial_maps.py](notebooks/tutorial_maps.py) beside it.

## How it works

```text
ABI-L2-MCMIPF NetCDF files
    ├── inspect     → catalogue of observations, bands and quality
    └── build       → native Zarr groups and a decision for each scan
        └── publish → verified generation
            └── open_goes → xarray time series on the satellite grid
                ├── select_geographic → original centres and flags
                └── interpolate       → estimates on a requested local grid
```

Each selected Cloud and Moisture Imagery (CMI) band travels with its own Data Quality Flag (DQF). A flag can survive a missing measurement. Missing hours remain absent. Interpolation is an explicit analysis step.

## Installation

From a checkout, use Python 3.12 or later. Building and publishing require a local POSIX filesystem. Install the YAML extra for the command line.

```bash
python -m pip install '.[yaml]'
python -m goesdatabuilder --help
```

For the Python API alone, install with `python -m pip install .`. For the tutorial, also install `jupyterlab` and launch `python -m jupyter lab notebooks/01_native_goes.ipynb`.

## Build a collection

Pass a [list of local files](goesdatabuilder-docs/storage.md#build-from-a-list) in Python or use the YAML workflow below. Each distinct scan retains its observation time, including multiple scans in the same hour. Use [labelled inputs](goesdatabuilder-docs/observation_catalog.md#keep-original-provider-keys) for original provider keys and known gaps. Choose [hourly or four-hourly samples](goesdatabuilder-docs/analysis.md#sample-by-utc-hour) when reading.

### Build from YAML

Place the original NetCDF files in `data/scans/` or set `sources` in [configs/build.yaml](configs/build.yaml). Paths are relative to the recipe. The example builds all 16 band pairs under `output/goes/` and opens band 13. Choose the [bands, layout and codecs](goesdatabuilder-docs/configs/configuration.md) before starting.

```bash
python -m goesdatabuilder build configs/build.yaml
```

Review `output/goes/generations/first/prepared.json` for eligibility and exclusions. Keep the originals available. Publication verifies the stored observations against those files before switching the local reader to the new generation.

```bash
python -m goesdatabuilder publish configs/build.yaml
```

## Read a time series

This example uses GOES-East on 28 June 2024. Choose a slot, date and location covered by your files. Band 13 measures infrared brightness temperature in kelvin.

```python
from goesdatabuilder import load_recipe, select_geographic

recipe = load_recipe("configs/build.yaml")
day = slice("2024-06-28", "2024-06-28")
with recipe.open(orbital_slot="GOES-East", time=day) as east:
    print(east.time.values)
    point = select_geographic(east, latitude=43.65, longitude=-79.38)
    if point.attrs["selection_status"] == "selected":
        print(point[["CMI_C13", "DQF_C13"]].compute())
```

The coordinates identify the selected native centre. Compare them with `query_latitude` and `query_longitude`. Compute lazy selections while the dataset is open.

## Documentation

| I want to… | Guide |
|---|---|
| Inspect files, export a catalogue or measure support | [Observation catalogue](goesdatabuilder-docs/observation_catalog.md) |
| Choose an inventory, bands, compression or backend | [Configuration](goesdatabuilder-docs/configs/configuration.md) |
| Build in Python, resume, publish or copy to a Zarr store | [Storage and verification](goesdatabuilder-docs/storage.md) |
| Select points and regions, interpret flags or interpolate | [Geographic analysis](goesdatabuilder-docs/analysis.md) |
| Make a map or look up a band combination | [Plotting](goesdatabuilder-docs/plotting.md) and [composites](goesdatabuilder-docs/composites.md) |
| Move an older pipeline or read a geographic cube | [Migration and API map](goesdatabuilder-docs/migration.md) |
| Check the implementation against original observations | [Testing](tests/README.md) |

## Publication and credits

Mickell Als, Misha Schwartz, Yu-An Chen, Benjamin Lee, Oscar Yasunaga and Steve Easterbrook (2026). [*GOES-ABI Data Cube: Unifying Eight Years of Geostationary Satellite Observations*](https://github.com/freddy0218/ClimateInformatics2026/blob/main/Extended_Abstract/ID98_GOES-ABI%20Data%20Cube-%20Unifying%20Eight%20Years%20of%20Geostationary%20Satellite%20Observations.pdf). Climate Informatics 2026, extended abstract. [DOI 10.5281/zenodo.18991032](https://doi.org/10.5281/zenodo.18991032).

The published workflow resampled observations onto a latitude–longitude grid before storage. This version preserves the native grid and lets the analyst choose when to resample. Record the software revision, recipe and source identities alongside results produced with this version.

The organisation of these guides builds on [Misha Schwartz’s documentation work](https://github.com/mickyals/goesdatabuilder/pull/11). GOESDataBuilder is distributed under the [MIT licence](LICENSE).
