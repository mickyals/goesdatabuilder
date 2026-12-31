"""Read an independently generated geographic product from the historical checkout."""

import os
import unittest
from pathlib import Path

import numpy as np
import xarray as xr

from goesdatabuilder import write_native_scan
from tests.reference import verified_source

REGION = "GOES-East"
LAT = np.array([43.64, 43.65, 43.66])
LON = np.array([-79.39, -79.38, -79.37])


@unittest.skipUnless(
    os.getenv("GOES_TEST_SOURCE") and os.getenv("GOES_TEST_LEGACY"),
    "Requires the pinned geographic baseline and source",
)
class GeographicBaseline(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.source, cls.reference = verified_source()
        cls.dest = Path(os.environ["GOES_TEST_LEGACY"])
        if not (cls.dest / REGION / "zarr.json").is_file():
            raise ValueError("Expected the historical regional store from e803ccf")

    def test_separate_destination(self):
        with self.assertRaises(FileExistsError):
            write_native_scan(self.source, self.dest)
        with self.assertRaisesRegex(ValueError, "outside existing"):
            write_native_scan(self.source, self.dest / "nested")

    def test_geographic(self):
        with xr.open_zarr(self.dest, group=REGION, consolidated=False, chunks=None) as ds:
            np.testing.assert_equal(ds.lat.values, LAT)
            np.testing.assert_equal(ds.lon.values, LON)
            self.assertEqual(ds.platform_id.item(), "G16")
            self.assertEqual(dict(ds.sizes), {"time": 1, "lat": 3, "lon": 3})
            self.assertEqual(
                set(ds.data_vars), {"CMI_C13", "CMI_C15", "DQF_C13", "DQF_C15", "platform_id", "scan_mode"}
            )
            self.assertEqual(ds.CMI_C13.dims, ("time", "lat", "lon"))
            self.assertEqual(ds.CMI_C13.attrs["units"], "K")
            self.assertEqual(list(ds.DQF_C13.attrs["flag_values"]), list(range(7)))
            self.assertEqual(
                ds.time.values[0].astype("datetime64[us]"), np.datetime64(self.reference["observation_utc"][:-1])
            )
            point = ds.sel(lat=43.65, lon=-79.38).isel(time=0)
            # Independent reference from the pre-change, regional a002273 run.
            self.assertEqual(point.CMI_C13.item(), 264.4740295410156)
            self.assertEqual(point.CMI_C15.item(), 259.98492431640625)
            self.assertEqual(point.DQF_C13.item(), 0)
            self.assertEqual(point.DQF_C15.item(), 0)
