"""Ordinary xarray sampling on the pinned September inventory and its gap publication."""

import hashlib
import os
import unittest
from pathlib import Path

import netCDF4
import numpy as np
import pandas as pd
import xarray as xr

from goesdatabuilder import open_goes, select_geographic
from tests.reference import FIXTURES, records
from tests.test_publication_index import imagery
from tests.test_queries import POINT, reads
from tests.verify_interval import inventory
from tests.verify_regions import ATL_BOX, check_atlantic


class September(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        path = FIXTURES / "intervals/g16-20240904-176.csv"
        hashes = dict(line.split()[::-1] for line in (path.parent / "SHA256SUMS").read_text().splitlines())
        if hashlib.sha256(path.read_bytes()).hexdigest() != hashes[path.name]:
            raise ValueError("Changed September inventory")
        cls.rows = records(path)
        cls.hours = pd.date_range("2024-09-04", periods=176, freq="h")
        np.testing.assert_array_equal(
            cls.hours, pd.to_datetime([r["hour_utc"] for r in cls.rows], utc=True).tz_localize(None)
        )

    def test_hourly_and_four_hourly(self):
        # Compare to independently labelled archive hours, including empty positions.
        times = pd.to_datetime([r["observation_utc"] or None for r in self.rows], utc=True).tz_localize(None)
        native = xr.Dataset(coords={"time": times.dropna()})
        self.assertEqual(native.sizes["time"], 166)
        self.assertEqual(native.isel(time=slice(None, None, 4)).sizes["time"], 42)
        hourly = native.time.resample(time="1h").first().reindex(time=self.hours)
        np.testing.assert_array_equal(hourly.values, times.values)
        self.assertEqual(hourly.isnull().sum().item(), 10)
        four = hourly.isel(time=slice(None, None, 4))
        self.assertEqual(four.size, 44)
        self.assertEqual(list(four.time[four.isnull()].dt.strftime("%m-%d %H").values), ["09-09 04", "09-09 16"])
        # A four-hour window starting at 04 UTC contains the 06:25 scan.
        window = native.time.resample(time="4h").first()
        self.assertEqual(window.sel(time="2024-09-09T04:00:00").values, times[126].to_datetime64())

    @unittest.skipUnless(
        os.getenv("GOES_TEST_SEPTEMBER") and os.getenv("GOES_TEST_SEPTEMBER_DATA"),
        "Requires the September gap publication and original cache",
    )
    def test_gap_publication(self):
        rows = self.rows[117:141]
        paths = inventory(rows, Path(os.environ["GOES_TEST_SEPTEMBER_DATA"]))
        present = [r for r in rows if r["status"] == "present"]
        with open_goes(os.environ["GOES_TEST_SEPTEMBER"], orbital_slot="GOES-East", bands=[13]) as ds:
            with reads() as requests:
                self.assertEqual(ds.source_sha256.values.tolist(), [r["file_sha256"] for r in present])
                self.assertEqual(ds.observation_id.values.tolist(), [r["observation_id"] for r in present])
                hours = self.hours[117:141]
                hourly = ds.time.resample(time="1h").first().reindex(time=hours)
                times = pd.to_datetime([r["observation_utc"] or None for r in rows], utc=True).tz_localize(None)
                np.testing.assert_array_equal(hourly.values, times.values)
                four = hourly.sel(time=slice("2024-09-09T00", "2024-09-09T15")).isel(time=slice(None, None, 4))
                selected = ds.sel(time=four.dropna("time").values)
                expected = [self.rows[i] for i in (120, 128, 132)]
                self.assertEqual(selected.observation_id.values.tolist(), [r["observation_id"] for r in expected])
                self.assertEqual(selected.source_sha256.values.tolist(), [r["file_sha256"] for r in expected])
                for i, row in enumerate(expected):
                    bounds = pd.to_datetime([row["time_start_utc"], row["time_end_utc"]], utc=True).tz_localize(None)
                    np.testing.assert_array_equal(selected.time_bounds.values[i], bounds.values)
                self.assertFalse(imagery(requests))

            # Reindex only after reading the selected point. A missing pixel can still carry a flag.
            point = select_geographic(selected, **POINT).compute()
            regular = point.assign_coords(hour=point.time.dt.floor("h")).swap_dims({"time": "hour"})
            regular = regular.reindex(
                hour=four.time.values, fill_value={k: "" for k, v in point.coords.items() if v.dtype.kind in "TUS"}
            )
            self.assertTrue(np.isnan(regular.CMI_C13.values[:2]).all())
            self.assertEqual(regular.DQF_C13.values[0], 0)
            self.assertTrue(np.isnan(regular.DQF_C13.values[1]))
            np.testing.assert_array_equal(regular.time.values, four.values)

            # Verify a complete Atlantic box against the independently read 08:05 original.
            row = expected[1]
            path = paths[row["case_id"]]
            with path.open("rb") as stream:
                self.assertEqual(hashlib.file_digest(stream, "sha256").hexdigest(), row["file_sha256"])
            north, west, south, east = ATL_BOX
            box = select_geographic(selected, latitude=(south, north), longitude=(west, east))
            image = box.isel(time=[1]).compute()
            with netCDF4.Dataset(path) as source:
                self.assertEqual(source.id, image.observation_id.item())
                check_atlantic(source, image)
