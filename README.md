# GOESDataBuilder

Build a Zarr time series from GOES Advanced Baseline Imager (ABI) full-disk NetCDF files. Keep the original grid, packed measurements, quality flags and observation times. Use xarray to read a region, follow a pixel through time or interpolate onto a grid you choose.

**[Try the notebook](notebooks/01_native_goes.ipynb)** to build a collection from three GOES-16 scans, check a Toronto pixel against the original and plot the Atlantic. It includes download links for the three files. Keep [tutorial_maps.py](notebooks/tutorial_maps.py) beside the notebook.

**Upgrading from the geographic pipeline?** Start with the [migration guide](goesdatabuilder-docs/migration.md). The Python API, YAML format and stored grid have changed. Keep your existing store and build the native collection in a new directory.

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

Each Cloud and Moisture Imagery (CMI) band has its own Data Quality Flag (DQF). A pixel can have a flag even when its measurement is missing. A missing scan leaves a gap in time.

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

Place the original NetCDF files in `data/scans/` or set `sources` in [configs/build.yaml](configs/build.yaml). Paths are relative to the recipe. The example stores all 16 band pairs under `output/goes/` and opens band 13. Choose the [bands, layout and codecs](goesdatabuilder-docs/configs/configuration.md) before starting.

```bash
python -m goesdatabuilder build configs/build.yaml
```

Check `output/goes/generations/first/prepared.json` for the decision on each scan and the reason for any exclusion. Keep the originals available. Publication checks the stored observations against them before making this collection current for new readers.

```bash
python -m goesdatabuilder publish configs/build.yaml
```

## Read a time series

Select the Atlantic box for the 18 UTC hour on 28 June 2024. The tutorial has one scan in that hour. If your files contain several, this example reads all of them. Choose a time and orbital slot covered by your files.

```python
from goesdatabuilder import load_recipe, select_geographic

recipe = load_recipe("configs/build.yaml")
hour = slice("2024-06-28T18", "2024-06-28T18")
with recipe.open(orbital_slot="GOES-East", time=hour) as east:
    atlantic = select_geographic(east, latitude=(0, 30), longitude=(-105, 0))
    image = atlantic[["CMI_C13", "DQF_C13"]].compute()
    print(image.time.values, image.sizes)
```

`CMI_C13` gives infrared brightness temperature in kelvin. `DQF_C13` holds the corresponding quality flags. The `in_region` mask identifies pixel centres inside the box. Compute lazy selections while the dataset is open. See [geographic analysis](goesdatabuilder-docs/analysis.md) for a single pixel, a regional mean and interpolation.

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
