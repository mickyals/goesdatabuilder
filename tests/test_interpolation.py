"""Compare interpolation on the Toronto archive originals and independently reopened Zarr."""

import os
import unittest

import netCDF4
import numpy as np
import xarray as xr

from goesdatabuilder import delaunay_weights, interpolate, open_goes, open_native_scan, select_geographic
from goesdatabuilder.interpolation import _quality
from tests.reference import DAYLIGHT, verified_inventory
from tests.test_queries import BOX

MIXED = dict(latitude=(51.895, 51.94), longitude=(-92.985, -92.925))
LIMB = dict(latitude=(47.42, 47.48), longitude=(-1.70, -1.18))
ATLANTIC = dict(latitude=(14.9, 15.1), longitude=(-55.1, -54.9))
HOUR = slice("2024-06-28T18", "2024-06-28T18")


def target(window, lat, lon):
    return delaunay_weights(window, latitude=[lat], longitude=[lon])


def derive(view, band, box, lat, lon):
    window = select_geographic(view, **box)
    return interpolate(window, band, target(window, lat, lon)).compute()


@unittest.skipUnless(
    os.getenv("GOES_TEST_DATA") and os.getenv("GOES_TEST_ROOT"), "Requires the six originals and indexed publication"
)
class Derived(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        inventory = verified_inventory()
        cls.paths = {row["case_id"]: path for path, row in inventory.items()}
        cls.path = cls.paths[DAYLIGHT]
        cls.digest = inventory[cls.path]["file_sha256"]
        cls.root = os.environ["GOES_TEST_ROOT"]
        cls.day = open_goes(cls.root, orbital_slot="GOES-East", time=HOUR, bands=[1, 13, 15])
        cls.addClassCleanup(cls.day.close)

    def test_controlled_flags(self):
        # These weights were chosen for the historical classifier counterexample.
        with netCDF4.Dataset(self.path) as raw:
            raw.set_auto_maskandscale(False)
            for third, expected in [((401, 2151), [0, 0, 2]), ((402, 2152), [0, 0, 0])]:
                flags = [int(raw["DQF_C01"][ij]) for ij in ((402, 2151), (401, 2152), third)]
                self.assertEqual(flags, expected)
                weights = xr.DataArray([0.25, 0.25, 0.50], dims="vertex")
                codes = xr.DataArray(flags, dims="vertex")
                unanimous, state = _quality(codes, weights > 0, codes.isin(raw["DQF_C01"].flag_values))
                if 2 in expected:
                    self.assertEqual(float(weights @ codes), 1)  # historical arithmetic, never an instrument decision
                    self.assertEqual(state.item(), "mixed")
                    self.assertTrue(unanimous.isnull())
                else:
                    self.assertEqual(state.item(), "unanimous")
                    self.assertEqual(unanimous.item(), 0)

    def test_actual_triangles(self):
        with netCDF4.Dataset(self.path) as raw:
            raw.set_auto_maskandscale(False)
            field, flag = raw["CMI_C01"], raw["DQF_C01"]
            for lat, lon, third, quality, answer in [
                (51.93, -92.965, (401, 2151), "mixed", 0.9831662386422476),
                (51.91, -92.94, (402, 2152), "unanimous", 0.8772791208050681),
            ]:
                result = derive(self.day, 1, MIXED, lat, lon)
                self.assertEqual(result.quality.item(), quality)
                self.assertEqual(result.status.item(), "interpolated")
                self.assertEqual(result.measurement.dtype, np.float64)
                self.assertAlmostEqual(result.measurement.item(), answer, places=10)
                points = list(
                    zip(
                        result.source_row.values.astype(int).ravel(),
                        result.source_column.values.astype(int).ravel(),
                        strict=True,
                    )
                )
                self.assertEqual(set(points), {(402, 2151), (401, 2152), third})
                flags = [int(flag[ij]) for ij in points]
                decoded = (
                    np.array([field[ij] for ij in points]).view("u2").astype("float32") * field.scale_factor
                    + field.add_offset
                )
                np.testing.assert_array_equal(result.source_cmi.values.ravel(), decoded)
                np.testing.assert_array_equal(result.source_dqf.values.ravel(), flags)
                self.assertAlmostEqual(result.measurement.item(), result.weight.values.ravel() @ decoded, places=13)
                self.assertEqual(result.unanimous_dqf.isnull().item(), quality == "mixed")

    def test_strict_support(self):
        window = select_geographic(self.day, **LIMB).compute()
        for row, col, code in [(680, 4500, 0), (681, 4502, 3)]:
            centre = window.sel(row=row, column=col)
            weights = target(window, centre.latitude.item(), centre.longitude.item())
            result = interpolate(window, 15, weights)
            self.assertTrue(result.direct_hit.item())
            self.assertEqual(result.active.sum().item(), 1)
            self.assertEqual(result.unanimous_dqf.item(), code)
            np.testing.assert_equal(result.measurement.item(), centre.CMI_C15.item())
            self.assertEqual(result.status.item(), "incomplete" if code else "direct")
        # The edge between the two observed centres has a zero-weight missing vertex.
        ys, xs = (window[k].values[window.in_region.values] for k in ("latitude", "longitude"))
        edge = interpolate(window, 15, target(window, (ys[0] + ys[2]) / 2, (xs[0] + xs[2]) / 2))
        self.assertEqual(edge.active.sum().item(), 2)
        self.assertEqual(edge.unanimous_dqf.item(), 0)
        self.assertAlmostEqual(edge.measurement.item(), (241.87454223632812 + 232.46392822265625) / 2, places=8)
        # A nearby point with a genuinely positive missing weight is not a direct hit.
        near = interpolate(
            window, 15, target(window, ys[0] + 0.0001 * (ys[1] - ys[0]), xs[0] + 0.0001 * (xs[1] - xs[0]))
        )
        self.assertFalse(near.direct_hit.item())
        self.assertEqual(near.status.item(), "incomplete")
        incomplete = interpolate(window, 15, target(window, 47.45, -1.45))
        self.assertEqual(incomplete.status.item(), "incomplete")
        self.assertTrue(incomplete.measurement.isnull().item())
        wide = dict(latitude=(47.36, 47.53), longitude=(-1.9, -1.1))
        wider = derive(self.day, 15, wide, 47.45, -1.45)
        self.assertAlmostEqual(wider.measurement.item(), 237.652959855, places=7)
        self.assertNotEqual(wider.attrs["source_domain"], incomplete.attrs["source_domain"])
        for lat, lon, status in [(47.0, -1.45, "outside_hull"), (0, 150, "off_disk")]:
            absent = interpolate(window, 15, target(window, lat, lon))
            self.assertEqual(absent.status.item(), status)
            self.assertEqual(absent.quality.item(), "absent")
            self.assertTrue(absent.measurement.isnull().item())
            self.assertFalse(absent.active.any().item())
        # Inject faults into one in-memory flag only. The actual DQF 2 is declared.
        window = select_geographic(self.day, **MIXED).compute()
        weights = target(window, 51.93, -92.965)
        for fault in (99, np.nan):
            window.DQF_C01.loc[dict(row=401, column=2151)] = fault
            invalid = interpolate(window, 1, weights)
            self.assertEqual(invalid.quality.item(), "unresolved")
            self.assertEqual(invalid.status.item(), "incomplete")
            self.assertTrue(invalid.measurement.isnull().item())

    def test_geometry_reuse(self):
        window = select_geographic(self.day, **BOX)
        weights = target(window, 43.65, -79.38)
        with open_native_scan(self.paths["G16-20170228-00"], bands=[13]) as old:
            self.assertEqual(old.CMI_C13.shape, self.day.CMI_C13.shape)
            other = select_geographic(old, **BOX)
            self.assertNotEqual(window.attrs["grid_id"], other.attrs["grid_id"])
            with self.assertRaisesRegex(ValueError, "Weights"):
                interpolate(other, 13, weights.copy(deep=True))
            self.assertAlmostEqual(derive(old, 13, BOX, 43.65, -79.38).measurement.item(), 272.91487579056667, places=8)
        self.assertAlmostEqual(
            interpolate(window, 13, weights).measurement.compute().item(), 264.4481858533411, places=8
        )
        for name in ("weight", "source_column", "target_latitude", "method"):
            edited = weights.copy(deep=True)
            if name == "method":
                edited.attrs[name] = "other"
            elif name == "target_latitude":
                edited = edited.assign_coords(target_latitude=[43.66])
            else:
                edited[name].values.flat[0] += 1
            with self.assertRaisesRegex(ValueError, "Weights"):
                interpolate(window, 13, edited)
        small = select_geographic(self.day, **(MIXED | dict(longitude=(-92.97, -92.925))))
        original = target(select_geographic(self.day, **MIXED), 51.93, -92.965)
        with self.assertRaisesRegex(ValueError, "Weights"):
            interpolate(small, 1, original)
        self.assertFalse(target(small, 51.93, -92.965).inside_hull.item())

    def test_same_revision_both_formats(self):
        with open_native_scan(self.path, bands=[1, 13, 15]) as original:
            for band, box, lat, lon in [
                (1, MIXED, 51.93, -92.965),
                (1, MIXED, 51.91, -92.94),
                (15, LIMB, 47.45, -1.45),
                (13, BOX, 43.65, -79.38),
                (13, ATLANTIC, 15, -55),
            ]:
                expected = derive(original, band, box, lat, lon)
                actual = derive(self.day, band, box, lat, lon)
                self.assertEqual(actual.source_sha256.item(), self.digest)
                self.assertIn("generation", actual.attrs)
                del actual.attrs["generation"]
                xr.testing.assert_identical(expected, actual)
                if box == ATLANTIC:
                    self.assertEqual(actual.status.item(), "interpolated")
                    self.assertEqual(actual.measurement.attrs["units"], "K")

    def test_time_specific_declarations(self):
        with open_goes(self.root, orbital_slot="GOES-East", bands=[13]) as view:
            window = select_geographic(view, **BOX)
            result = interpolate(window, 13, target(window, 43.65, -79.38)).compute()
            self.assertEqual(len(result.attrs["quality_definitions"]), 2)
            self.assertEqual(result.measurement.dims, ("time", "target_latitude", "target_longitude"))
            np.testing.assert_array_equal(result.time, view.time)
            np.testing.assert_array_equal(result.group_id, view.group_id)
            self.assertTrue((result.quality == "unanimous").all().item())
