# Geographic analysis with xarray

Open a [published collection](storage.md#publish-a-local-collection) to examine measurements on their native grid. Use a band and UTC time interval covered by the collection. The examples follow the [tutorial](../notebooks/01_native_goes.ipynb) on 28 June 2024 and use the local root from [configs/build.yaml](../configs/build.yaml).

## Select a native region through time

```python
from goesdatabuilder import load_recipe, open_goes, select_geographic

root = load_recipe("configs/build.yaml").root
day = slice("2024-06-28", "2024-06-28")
with open_goes(root, orbital_slot="GOES-East", time=day, bands=[13]) as east:
    print(east.time.values)
    toronto = select_geographic(east, latitude=43.65, longitude=-79.38)
    if toronto.attrs["selection_status"] == "selected":
        print(toronto[["CMI_C13", "DQF_C13"]].compute())

    box = select_geographic(east, latitude=(42, 50), longitude=(-85, -74))
    print(box.CMI_C13.dims, box.in_region.sum().item())
    mean = box.CMI_C13.mean(("row", "column"), dtype="float64", keep_attrs=True).compute()
```

`open_goes` returns lazy fields on `(time, y, x)`. Supply an inclusive time slice without a step. A partial ISO end date includes the whole final day or hour. Indexed readers resolve the range before constructing the arrays. The GOES-East time series uses G16 before 7 April 2025 15:10 UTC and G19 from that instant. Each time retains its own platform and revision. Use [group readers](storage.md#publish-a-local-collection) to inspect incompatible grids or groups before orbital selection.

| Request | Result |
|---|---|
| Two scalars in degrees | Nearest native centre along each scan axis. Read `selection_status` before accessing measurements. A tie, invisible point or centre outside coverage has no value. |
| Pairs of inclusive bounds | `latitude=(south, north)` and `longitude=(west, east)` yield a native rectangle with two-dimensional coordinates and an `in_region` mask. A west bound greater than east crosses the antimeridian. An empty box has status `empty_box`. |
| Full disk | Use `east` directly. The `x` and `y` coordinates are scan angles in radians. |

Row and column labels retain their zero-based positions in the original file. Within a box, `.isel(row=0, column=0)` selects its first array element. Use `.sel(row=638, column=2545)` for the original Toronto address in the example. The mean above gives each finite in-region CMI equal weight. An area mean needs a separate choice of weights.

### The Atlantic region

For the Atlantic bounds of 0–30° N and 105° W–0°, select one observation before loading the region. The mask excludes native centres outside the requested bounds.

```python
hour = slice("2024-06-28T18", "2024-06-28T18")
with open_goes(root, orbital_slot="GOES-East", time=hour, bands=[13]) as east:
    if east.sizes["time"] != 1:
        raise ValueError("Choose an hour with one eligible scan")
    atlantic = select_geographic(east, latitude=(0, 30), longitude=(-105, 0))
    print(atlantic.source_sha256.values, atlantic.in_region.sum().item())
    image = atlantic[["CMI_C13", "DQF_C13"]].compute()
```

### Missingness and quality

An absent hour has no time row. Consult the inventory and preparation decisions to distinguish a declared gap, an omitted file and an exclusion. A missing CMI at a selected centre may still have a DQF. A finite value can carry a nonzero flag. Inspect the original category definitions by group before applying a scientific quality filter.

```python
group = image.group_id.item()
definition = image.attrs["quality_definitions"][group]["DQF_C13"]
print(definition)
print((image.CMI_C13.isnull() & image.DQF_C13.notnull() & image.in_region).sum().item())
```

## Sample by UTC hour

Keep all scans in the native collection. For an Atlantic time series, first decide which actual timestamps to read. This example takes the earliest observation in each UTC hour and samples 00, 04, 08, 12, 16 and 20 UTC. Remove the stride to keep every hour. The requested day fixes the endpoints even when the first or last hour is empty.

```python
import pandas as pd

hours = pd.date_range("2024-06-28", periods=24, freq="h")
with open_goes(root, orbital_slot="GOES-East", time=day, bands=[13]) as east:
    if not east.indexes["time"].is_unique:
        raise ValueError("Choose revisions for tied observation times first")
    # An empty query has no timestamps to resample.
    hourly = east.time.resample(time="1h").first() if east.sizes["time"] else east.time
    schedule = hourly.reindex(time=hours).isel(time=slice(None, None, 4))
    print(schedule.rename("observation_time"))
    selected = east.sel(time=schedule.dropna("time").values)
    if selected.sizes["time"]:
        box = select_geographic(selected, latitude=(0, 30), longitude=(-105, 0))
        print(box.observation_id.values, box.source_sha256.values, box.time_bounds.values)
        mean = box.CMI_C13.mean(("row", "column"), dtype="float64").compute()
        # Insert empty positions only in the reduced result.
        series = mean.assign_coords(hour=mean.time.dt.floor("h")).swap_dims({"time": "hour"})
        text_fill = {k: "" for k, v in series.coords.items() if v.dtype.kind in "TUS"}
        regular = series.reindex(hour=schedule.time.values, fill_value=text_fill)
        regular = regular.assign_coords(scan_present=regular.time.notnull())
        print(regular)
```

The schedule holds an actual scan time or `NaT` at each nominal position. Select complete scans before computing a statistic. Taking the first nonmissing value separately in each pixel or field can combine measurements and flags from different scans. Here the only aggregation is the spatial mean of finite C13 values in one region per scan. A missing measurement can have a valid quality flag. Check the inventory and eligibility decisions to explain an empty time.

| Xarray operation | Meaning on the September control |
|---|---|
| `ds.isel(time=slice(None, None, 4))` | Every fourth stored observation. The interval varies across gaps. |
| `ds.time.resample(time="4h").first()` | First available time in each four-hour window. The 04–08 UTC window on 9 September selects 06:25. |
| Hourly schedule followed by a stride of four from midnight | First observation in each selected hour. The 04 UTC position stays empty. |

The [tutorial](../notebooks/01_native_goes.ipynb) compares all 176 expected September hours with the 166 recorded timestamps. Both 04 and 16 UTC on 9 September remain empty among the 44 four-hourly positions. Exact matching against the top of each hour would miss every original timestamp.

## Interpolate a bounded native window

Choose a target and a surrounding geographic window. Keep the time dimension even for one observation.

```python
from goesdatabuilder import delaunay_weights, interpolate, open_goes, select_geographic

hour = slice("2024-06-28T18", "2024-06-28T18")
with open_goes(root, orbital_slot="GOES-East", time=hour, bands=[13]) as east:
    window = select_geographic(east, latitude=(43.60, 43.70), longitude=(-79.45, -79.30))
    weights = delaunay_weights(window, latitude=[43.65], longitude=[-79.38])
    result = interpolate(window, 13, weights).compute()

print(result[["measurement", "quality", "unanimous_dqf", "status"]])
print(result[["source_row", "source_column", "weight", "active", "source_cmi", "source_dqf"]])
```

For the tutorial’s 18 UTC scan, C13 at the nearest Toronto source centre is **265.437958 K**. The target estimate is **264.448186 K**. All active flags agree on 0. To compare against the original, repeat the window and interpolation inside `with open_native_scan(path, bands=[13]) as scan:` after importing `open_native_scan` from `goesdatabuilder`. The original reader verifies the local file identity and presents one observation. No preparation or orbit selection takes place. Keep the time dimension when selecting a single observation.

### How to interpret a result

The method `bounded-latlon-delaunay-v1` triangulates included native centres in latitude and longitude, in degrees. Supply a **local** source window away from the antimeridian, with a margin around the target. The target axes form a Cartesian product. The source labels retain their zero-based file positions. Geometry depends on the original grid, ordered coordinates, bounds and inclusion mask. Changing the window can change the triangulation. Reuse checked weights across times and fields on the same window. Regenerate them for another domain or target.

The policy `complete-declared-unfiltered-v1` uses the original CMI decoding and float64 geometry and accumulation. A coordinate match is a direct hit. Barycentric residuals with magnitude at most 1e-12 are set to zero before normalising the geometric weights. Reconstructed target coordinates must agree within 1e-10 degrees. Every active vertex must have a finite measurement and a declared flag. This includes a finite CMI with DQF 2. Missing support never triggers redistribution or replacement.

| Field | Meaning |
|---|---|
| `measurement` | Estimate in source units, missing unless support is complete |
| `status` | `direct`, `interpolated`, `incomplete`, `outside_hull` or `off_disk` |
| `direct_hit`, `inside_hull`, `visible` | Geometry independent of valid measurements. A direct hit can be incomplete. |
| `quality` | `unanimous`, `mixed`, `unresolved` for missing or unknown flags, or `absent` without active vertices |
| `unanimous_dqf` | Original category only when all active flags agree. A missing direct measurement can still have a known flag. |
| `active`, `eligible` | Positive weight at a visible target, then complete paired evidence for each active vertex |
| `source_cmi`, `source_dqf` | Active values and original flags in vertex order. Inactive positions are missing. |
| `group_id`, `source_sha256`, `time_bounds` | Per-time provenance. Resolve flag definitions with `result.attrs["quality_definitions"][group_id]`. |

For example, at 51.93° N, 92.965° W in the daylight C01 control, the three active flags are 0, 0 and 2. The estimate is about 0.98316624, quality is mixed and there is no unanimous instrument code. A mean of codes can invent a category. See the [real-data tests](../tests/test_interpolation.py).

The result is a derived xarray dataset in memory. The original arrays and time gaps remain unchanged. The [Atlantic test](../tests/verify_regions.py) checks a large native region. The interpolation control inside it uses a small window around 15° N, 55° W. A planar triangulation of the entire Atlantic region is outside this method's tested scope.


## Choose a map view

The [notebook](../notebooks/01_native_goes.ipynb) compares native pixels, bilinear interpolation, four nearest neighbours with equal or inverse-distance weights, and bounded Delaunay. Bilinear and nearest-neighbour examples live in the [tutorial helper](../notebooks/tutorial_maps.py). The large previews thin the input for display and use local windows for triangulation.

Choose `native` to draw in scan-angle order or `rectilinear` to draw on longitude and latitude axes. The same estimates can be displayed either way. Near the limb, consecutive native centres span larger distances on Earth. A regular geographic display can stretch those pixels. Changing the display adds no observations and leaves the computed values untouched. See also the [plotting guide](plotting.md).
