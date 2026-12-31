"""Time and check two C13/DQF requests on the same indexed daylight scan."""

import os
from time import perf_counter

import netCDF4
import numpy as np
from pyproj import Proj

from goesdatabuilder import open_goes, select_geographic
from tests.reference import DAYLIGHT, verified_inventory
from tests.test_publication_index import imagery
from tests.test_queries import PAIR, POINT, index_reads, reads

ATL_BOX = [30, -105, 0, 0]  # north, west, south, east


def object_count(view, box):
    """Count distinct physical C13/DQF objects touched by the native rectangle."""
    count = 2
    for dim, labels in (("y", box.row), ("x", box.column)):
        stride = view.CMI_C13.chunksizes[dim][0]
        count *= int(labels[-1]) // stride - int(labels[0]) // stride + 1
    return count


def check_atlantic(source, result):
    """Inverse-project every native centre independently of the selector's search bounds."""
    north, west, south, east = ATL_BOX
    p = source["goes_imager_projection"]
    projection = Proj(
        proj="geos",
        h=p.perspective_point_height,
        a=p.semi_major_axis,
        b=p.semi_minor_axis,
        lon_0=p.longitude_of_projection_origin,
        sweep=p.sweep_angle_axis,
    )
    x, y = (np.asarray(source[k][:], dtype=np.float64) * p.perspective_point_height for k in ("x", "y"))
    mask = np.empty((len(y), len(x)), dtype=bool)
    for rows in np.array_split(np.arange(len(y)), 48):
        lon, lat = projection(*np.meshgrid(x, y[rows]), inverse=True)
        mask[rows] = (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    i = np.flatnonzero(mask.any(axis=1))
    j = np.flatnonzero(mask.any(axis=0))
    rows, cols = slice(i[0], i[-1] + 1), slice(j[0], j[-1] + 1)
    np.testing.assert_array_equal(result.row, np.arange(rows.start, rows.stop))
    np.testing.assert_array_equal(result.column, np.arange(cols.start, cols.stop))
    np.testing.assert_array_equal(result.in_region, mask[rows, cols])
    print("Atlantic rectangle and included centres", rows, cols, mask.sum())
    for name in PAIR:
        field = source[name]
        field.set_auto_maskandscale(False)
        raw = field[rows, cols]
        valid = mask[rows, cols] & (raw != field._FillValue)
        actual = result[name].values[0]
        np.testing.assert_array_equal(np.isnan(actual), ~valid)
        codes = raw[valid].view(f"u{raw.itemsize}")
        if name == "CMI_C13":
            expected = codes.astype(np.float32) * field.scale_factor + field.add_offset
            assert np.all(np.abs(actual[valid] - expected) <= np.spacing(expected))
        else:
            np.testing.assert_array_equal(actual[valid], codes)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("The offline comparisons require assertions enabled")
    path, ref = next((p, r) for p, r in verified_inventory().items() if r["case_id"] == DAYLIGHT)
    north, west, south, east = ATL_BOX
    atlantic = {"latitude": (south, north), "longitude": (west, east)}
    hour = slice("2024-06-28T18", "2024-06-28T18")
    start = perf_counter()
    with (
        reads() as opened,
        open_goes(os.environ["GOES_TEST_ROOT"], orbital_slot="GOES-East", bands=[13], time=hour) as ds,
    ):
        print("Open seconds", perf_counter() - start)
        assert ds.source_sha256.values.item() == ref["file_sha256"] and not imagery(opened)
        print(
            "Region, selection seconds, compute seconds, science chunks, encoded science bytes, index reads, index bytes"
        )
        for repeat in range(3):
            for region, query in (("Toronto", POINT), ("Atlantic", atlantic)):
                with reads() as requests, index_reads() as pages:
                    start = perf_counter()
                    subset = select_geographic(ds[PAIR], **query)
                    selected = perf_counter()
                    assert not imagery(requests)
                    result = subset.compute()
                    end = perf_counter()
                chunks = imagery(requests)
                assert len(set(chunks)) == (2 if region == "Toronto" else object_count(ds, subset))
                size = sum(p.stat().st_size for p in chunks)
                print(region, selected - start, end - selected, len(chunks), size, len(pages), sum(pages))
                if region == "Toronto":
                    assert result.DQF_C13.item() == int(ref["DQF_C13_raw"])
                    expected = np.float32(ref["CMI_C13_K"])
                    assert abs(result.CMI_C13.item() - expected) <= np.spacing(expected)
                elif repeat == 0:
                    with netCDF4.Dataset(path) as source:
                        check_atlantic(source, result)
                del result, subset
