"""Bounded analysis checks on the archived Toronto centres and field declarations."""

import unittest
from unittest.mock import patch

import matplotlib.pyplot as plt
import numpy as np
import xarray as xr

from goesdatabuilder.composites import bands_for
from goesdatabuilder.interpolation import delaunay_weights
from goesdatabuilder.plotting import _make_dqf_cmap, build_triangulation, plot_rgb
from tests.reference import DAYLIGHT, EVIDENCE, records, verify_records


class Analysis(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        verify_records()
        rows = [r for r in records(EVIDENCE / "native-windows.csv") if r["case_id"] == DAYLIGHT]
        dims = ("row", "column")

        def grid(key):
            return np.array([float(row[key]) for row in rows]).reshape(5, 7)

        cls.window = xr.Dataset(
            data_vars={"packed_c13": (dims, grid("CMI_C13_raw"))},
            coords={
                "row": grid("row_0")[:, 0].astype(int),
                "column": grid("column_0")[0].astype(int),
                "latitude": (dims, grid("centre_lat_deg")),
                "longitude": (dims, grid("centre_lon_deg")),
                "in_region": (dims, grid("in_box").astype(bool)),
            },
            attrs={"grid_id": "archived Toronto controls"},
        )

    def test_target_coordinates_and_addresses(self):
        # Same source and target shape. The target is a different geography.
        window = self.window
        lat, lon = np.linspace(43.64, 43.66, 5), np.linspace(-79.39, -79.37, 7)
        target = delaunay_weights(window, latitude=lat, longitude=lon)
        self.assertEqual(target.weight.dims, ("target_latitude", "target_longitude", "vertex"))
        self.assertTrue(target.inside_hull.all().item())
        np.testing.assert_allclose(target.weight.sum("vertex"), 1, atol=1e-12, rtol=0)
        contributors = window.sel(row=target.source_row, column=target.source_column)
        self.assertTrue(contributors.in_region.all().item())
        for axis, expected in zip(("latitude", "longitude"), np.meshgrid(lat, lon, indexing="ij"), strict=True):
            actual = (contributors[axis] * target.weight).sum("vertex")
            np.testing.assert_allclose(actual, expected, atol=1e-10, rtol=0)
        outside = delaunay_weights(window, latitude=[0], longitude=[0])
        self.assertFalse(outside.inside_hull.item())
        for name in ("source_row", "source_column", "weight"):
            self.assertTrue(outside[name].isnull().all().item())
        with self.assertRaisesRegex(ValueError, "native geographic window"):
            delaunay_weights(window.transpose("column", "row"), latitude=lat, longitude=lon)

    def test_plotting_uses_source_definitions(self):
        declarations = [r for r in records(EVIDENCE / "field-definitions.csv") if r["field"] == "DQF_C13"]
        for declaration in declarations:
            codes = np.fromstring(declaration["flag_values"], sep=" ", dtype=int)
            attrs = dict(flag_values=codes, flag_meanings=declaration["flag_meanings"])
            _, _, patches = _make_dqf_cmap(codes, attrs)
            self.assertEqual(
                [p.get_label() for p in patches],
                [f"{n}: {m}" for n, m in zip(codes, attrs["flag_meanings"].split(), strict=True)],
            )
            with self.assertRaisesRegex(ValueError, "Undeclared"):
                _make_dqf_cmap(np.array([99]), attrs)
        with self.assertRaisesRegex(ValueError, "flag_values"):
            _make_dqf_cmap(np.array([0]), {})

    def test_plotting_keeps_vertex_alignment(self):
        x, y = self.window.longitude.values.ravel(), self.window.latitude.values.ravel()
        tri, mask = build_triangulation(x, y, n_points=12, bounds=(-79.45, -79.30, 43.6, 43.7))
        np.testing.assert_array_equal(x[mask], tri.x)
        np.testing.assert_array_equal(y[mask], tri.y)
        self.assertEqual(bands_for("ash"), [11, 13, 14, 15])

    def test_rgb_keeps_native_row_order(self):
        # A greyscale rendering of the archived window, with the northern row first.
        raw = self.window.packed_c13.values
        rgb = np.repeat(((raw - raw.min()) / np.ptp(raw))[..., None], 3, axis=2)
        lon, lat = self.window.longitude.values, self.window.latitude.values
        with patch("goesdatabuilder.plotting._add_map_features"):
            fig, ax = plot_rgb(lon, lat, rgb, "Toronto")
        self.addCleanup(plt.close, fig)
        fig.canvas.draw()
        self.assertEqual(len(ax.collections), 1)
        mesh = ax.collections[0]
        np.testing.assert_array_equal(mesh.get_array(), rgb)
        corners = mesh.get_coordinates()
        centres = (corners[:-1, :-1] + corners[1:, :-1] + corners[:-1, 1:] + corners[1:, 1:]) / 4
        np.testing.assert_allclose(centres, np.stack((lon, lat), axis=-1), rtol=0, atol=1e-4)
