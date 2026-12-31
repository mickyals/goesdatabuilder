# Inspect interpolation contributors

A native geographic selection answers which existing centres fall in a region. An interpolated estimate answers a different question at a chosen target. Use a window with enough surrounding centres. Its boundary determines which triangles are available.

The following bounded example uses the six-scan [published root](../README.md#publish-a-local-collection). It explicitly requests one target at Toronto, then calculates a continuous C13 estimate using all three vertices. The example propagates missing inputs. It leaves the three DQF codes separate so the researcher can inspect them.

```python
import numpy as np

from goesdatabuilder import open_goes, select_geographic
from goesdatabuilder.interpolation import delaunay_weights

with open_goes(root, orbital_slot="GOES-East") as east:
    day = east.sel(time="2024-06-28")[["CMI_C13", "DQF_C13"]]
    window = select_geographic(day, latitude=(43.60, 43.70), longitude=(-79.45, -79.30))
    target = delaunay_weights(window, latitude=np.array([43.65]), longitude=np.array([-79.38]))
    if not target.inside_hull.all().item():
        raise ValueError("At least one target lacks a surrounding triangle")

    pixels = window.sel(row=target.source_row, column=target.source_column)
    temperature = (pixels.CMI_C13 * target.weight).sum("vertex", skipna=False).compute()
    flags = pixels.DQF_C13.compute()
    print(temperature, flags)
```

## Representation invariants

- The input axes are original source labels. The geographic coordinates and inclusion mask share the order `(row, column)`.
- Each interior target has three source addresses. The weights sum to one and reconstruct the target coordinates. Dimensions `target_latitude` and `target_longitude` remain distinct from the source centres. Targets outside the hull have missing addresses and weights.
- Use weights with the exact grid and window that produced them. This operation builds no cache and reads no image fields. Equal shapes alone say nothing about alignment.
- Triangulation uses planar latitude and longitude in degrees. Use a local window away from the antimeridian. Enlarging a window can change its triangulation. This example makes no claim of equivalence to a full-disk triangulation or to the historical encoded product.

A weighted mean of quality codes can produce a category none of the contributors had. See the [mixed-flag control](refactor/GOES-refactor-framework.md#4-a-quality-flag-is-a-category). A published interpolated product still requires scientific decisions on support, missing inputs, direct hits and categorical quality.
