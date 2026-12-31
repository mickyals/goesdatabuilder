# Interpolate a bounded native window

Use `select_geographic` to examine original pixels. Use `delaunay_weights` and `interpolate` when a quantity at a specific geographic target is the research question. The following example uses the [six-scan publication](../README.md#publish-a-local-collection).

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

For the daylight scan, C13 at the nearest Toronto source centre is **265.437958 K**. The target estimate is **264.448186 K**. All active flags agree on 0. To compare against the original, repeat the window and interpolation inside `with open_native_scan(path, bands=[13]) as scan:` after importing `open_native_scan` from `goesdatabuilder`. The original reader verifies the local file identity and presents one observation. No preparation or orbit selection takes place. Keep the time dimension when selecting a single observation.

## How to interpret a result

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
