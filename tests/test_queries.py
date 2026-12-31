"""Check geographic queries against six original scans and a local publication."""

import hashlib
import json
import os
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import netCDF4
import numpy as np
import xarray as xr
import zarr.storage._local as local

from goesdatabuilder import geographic_selection, open_goes, open_published_groups, read_native_point, select_geographic
from goesdatabuilder.abi_netcdf import NATIVE_FIELDS
from goesdatabuilder.zarr_store import publication_index
from goesdatabuilder.zarr_store.open_time_series import _orbital_view
from tests.reference import DAYLIGHT, EVIDENCE, records, verified_inventory

POINT = {"latitude": 43.65, "longitude": -79.38}
BOX = {"latitude": (43.60, 43.70), "longitude": (-79.45, -79.30)}
PAIR = ["CMI_C13", "DQF_C13"]


@contextmanager
def index_reads():
    """Count all requested page bytes, including repeated lookups."""
    pages = []
    read = publication_index._read

    def count(path, ref):
        pages.append(ref[1])
        return read(path, ref)

    with patch.object(publication_index, "_read", count):
        yield pages


@contextmanager
def reads():
    """Trace both LocalStore single and batched requests at the filesystem read boundary."""
    requests = []
    get = local._get

    def traced(path, prototype, byte_range):
        result = get(path, prototype, byte_range)
        requests.append((path, byte_range, len(result)))
        return result

    with patch.object(local, "_get", traced):
        yield requests


@unittest.skipUnless(
    os.getenv("GOES_TEST_ROOT") and os.getenv("GOES_TEST_DATA"), "Requires a local publication and six originals"
)
class Queries(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        sources = verified_inventory()
        cls.by_slot = {}
        for path, ref in sources.items():
            with netCDF4.Dataset(path) as src:
                cls.by_slot.setdefault(src.orbital_slot, []).append((path, ref))
        cls.views = {}
        digest = hashlib.file_digest

        def account(stream, *args, **kwargs):
            hashed.append(os.fstat(stream.fileno()).st_size)
            return digest(stream, *args, **kwargs)

        for slot in cls.by_slot:
            hashed = []
            with reads() as opened, index_reads() as pages, patch.object(hashlib, "file_digest", account):
                view = open_goes(os.environ["GOES_TEST_ROOT"], orbital_slot=slot)
            cls.addClassCleanup(view.close)
            print(slot, "whole-file hashes/bytes", len(hashed), sum(hashed))
            print(slot, "index pages/bytes at open", len(pages), sum(pages))
            print(slot, "Zarr open requests/bytes", len(opened), sum(n for _, _, n in opened))
            cls.views[slot] = view
        cls.east = cls.views["GOES-East"]
        cls.test_slot = cls.views["GOES-Test"]
        cls.day = cls.east.sel(time=slice("2024-06-28", "2024-06-28"))
        cls.generation = Path(cls.east.attrs["generation"])
        cls.plan = json.loads((cls.generation / "manifest.json").read_text())["plan"]

    def test_series_and_reads(self):
        for slot, view in self.views.items():
            self.assertEqual(view.attrs["orbital_slot"], slot)
            self.assertEqual(len(view.data_vars), 32)
            self.assertEqual(view.CMI_C13.attrs["units"], "K")
            self.assertNotIn("scale_factor", view.CMI_C13.encoding)
            self.assertEqual(view.CMI_C13.dims, ("time", "y", "x"))
            # Use independent addresses and group bindings to predict every
            # science object. Neither query should touch the other 30 fields.
            expected = []
            for _, ref in self.by_slot[slot]:
                slot_info = self.plan["slots"][ref["file_sha256"]]
                for field in PAIR:
                    chunks = self.generation / "groups" / (slot_info["group"] + ".zarr") / field / "c"
                    expected.append(
                        chunks
                        / str(slot_info["slot"])
                        / str(int(ref["row_0"]) // 452)
                        / str(int(ref["column_0"]) // 452)
                    )
            for name, query in (("point", POINT), ("box", BOX)):
                with (
                    reads() as requests,
                    index_reads() as pages,
                    patch.object(
                        geographic_selection, "_projection", wraps=geographic_selection._projection
                    ) as navigations,
                ):
                    subset = select_geographic(view, **query)
                    self.assertEqual(navigations.call_count, 1)
                    self.assertIsNotNone(subset.CMI_C13.chunks)
                    selected = subset[PAIR].load()
                actual = [p for p, _, _ in requests if p.parts[-5] in NATIVE_FIELDS]
                print(slot, name, "index pages/bytes", len(pages), sum(pages))
                self.assertCountEqual(actual, expected)
                for path, interval, n in requests:
                    self.assertIsNone(interval)
                    self.assertEqual(n, path.stat().st_size)
                print(
                    slot,
                    name,
                    "requests/unique/bytes/science requests/science bytes/decoded pair bytes",
                    len(requests),
                    len(set(p for p, _, _ in requests)),
                    sum(n for _, _, n in requests),
                    len(actual),
                    sum(p.stat().st_size for p in actual),
                    sum(selected[k].nbytes for k in PAIR),
                )
                self.assertEqual(
                    selected.source_sha256.values.tolist(), [r["file_sha256"] for _, r in self.by_slot[slot]]
                )
                for idx, (path, ref) in enumerate(self.by_slot[slot]):
                    sample = selected.isel(time=idx)
                    self.assertEqual(sample.group_id.item(), self.plan["slots"][ref["file_sha256"]]["group"])
                    self.assertEqual(sample.observation_id.item(), ref["observation_id"])
                    self.assertEqual(sample.dataset_name.item(), path.name)
                    with xr.open_dataset(path, engine="netcdf4") as source:
                        self.assertEqual(sample.time.values, source.t.values)
                        self.assertEqual(sample.platform_id.item(), source.attrs["platform_ID"])
                        np.testing.assert_array_equal(
                            subset.time_bounds.isel(time=idx).values, source.time_bounds.values
                        )
                        if name == "point":
                            self.check_point(sample, ref, source)
                        else:
                            self.check_box(sample, ref, source)

    def check_point(self, sample, ref, source):
        i, j = int(ref["row_0"]), int(ref["column_0"])
        self.assertEqual((sample.row.item(), sample.column.item()), (i, j))
        self.assertEqual(round(sample.latitude.item(), 8), float(ref["centre_lat_deg"]))
        self.assertEqual(round(sample.longitude.item(), 8), float(ref["centre_lon_deg"]))
        self.assertEqual(sample.DQF_C13.item(), int(ref["DQF_C13_raw"]))
        temp = np.float32(ref["CMI_C13_K"])
        self.assertEqual(sample.CMI_C13.item(), float(temp))
        if ref["case_id"] == "G16-20170228-00":
            self.assertEqual(sample.DQF_C13.item(), source.DQF_C13[638, 2545].item())
            self.assertNotEqual(sample.CMI_C13.item(), source.CMI_C13[638, 2545].item())

    def check_box(self, sample, ref, source):
        window = [r for r in records(EVIDENCE / "native-windows.csv") if r["case_id"] == ref["case_id"]]
        hits = [r for r in window if r["in_box"] == "1"]
        ys, xs = ([int(r[key]) for r in hits] for key in ("row_0", "column_0"))
        i, j = min(ys), min(xs)
        np.testing.assert_array_equal(sample.row, np.arange(i, max(ys) + 1))
        np.testing.assert_array_equal(sample.column, np.arange(j, max(xs) + 1))
        self.assertEqual(sample.CMI_C13.dims, ("row", "column"))
        self.assertNotIn("x", sample.coords)
        self.assertNotIn("y", sample.coords)
        mask = np.zeros(sample.CMI_C13.shape, bool)
        mask[np.asarray(ys) - i, np.asarray(xs) - j] = True
        np.testing.assert_array_equal(sample.in_region, mask)
        for field in PAIR:
            raw = source[field][i : max(ys) + 1, j : max(xs) + 1].values
            result = sample[field].values
            np.testing.assert_array_equal(np.isnan(result), ~mask | np.isnan(raw))
            np.testing.assert_array_equal(result[mask], raw[mask])
        # STAT-01. Match the entire support and decode before accumulating.
        check = next(r for r in records(EVIDENCE / "source-checks.csv") if r["case_id"] == ref["case_id"])
        self.assertEqual(sample.CMI_C13.dtype, np.float32)
        self.assertEqual(sample.CMI_C13.count().item(), int(check["in_box_count"]))
        self.assertTrue((sample.DQF_C13.values[mask] == 0).all())
        mean = sample.CMI_C13.mean(dtype="float64", keep_attrs=True)
        self.assertEqual(mean.attrs["units"], "K")
        self.assertAlmostEqual(mean.item(), float(check["box_C13_equal_pixel_mean_K"]), delta=1e-6)
        point = sample.CMI_C13.sel(row=int(ref["row_0"]), column=int(ref["column_0"]))
        departure = float(check["point_C13_K"]) - float(check["box_C13_equal_pixel_mean_K"])
        self.assertAlmostEqual((point - mean).item(), departure, delta=1e-6)
        for r in window:
            y, x = int(r["row_0"]) - i, int(r["column_0"]) - j
            if 0 <= y < mask.shape[0] and 0 <= x < mask.shape[1]:
                self.assertEqual(round(sample.latitude.values[y, x], 8), float(r["centre_lat_deg"]))
                self.assertEqual(round(sample.longitude.values[y, x], 8), float(r["centre_lon_deg"]))

    def test_volume_and_gaps(self):
        box = select_geographic(self.day, latitude=(42, 50), longitude=(-85, -74))
        self.assertEqual(box.CMI_C13.shape, (3, 255, 429))
        self.assertEqual(box.in_region.sum().item(), 100266)
        self.assertFalse(box.in_region[0, 0].item())
        self.assertEqual((box.row[0].item(), box.column[0].item()), (443, 2322))
        self.assertTrue(box.CMI_C13[:, 0, 0].isnull().all().compute().item())
        point = select_geographic(self.day, **POINT)
        for field in PAIR:
            np.testing.assert_array_equal(box[field].sel(row=638, column=2545).values, point[field].values)
        for query in [POINT, BOX]:
            xr.testing.assert_identical(
                select_geographic(self.day[PAIR], **query), select_geographic(self.day, **query)[PAIR]
            )
        for start, end, count in [("18:04", "18:06", 1), ("05:00", "17:59", 0)]:
            part = self.day.sel(time=slice("2024-06-28T" + start, "2024-06-28T" + end))
            self.assertEqual(select_geographic(part, **BOX).CMI_C13.shape, (count, 3, 5))
        self.assertEqual(self.day.time.values[1], np.datetime64("2024-06-28T18:05:06.934811008"))

    def test_domain(self):
        for lat, lon, status in [(0, 105, "beyond_limb"), (0.6, 6.23636363636, "outside_coverage")]:
            view = select_geographic(self.day, latitude=lat, longitude=lon)
            self.assertEqual(view.attrs["selection_status"], status)
            self.assertNotIn("row", view)
            self.assertNotIn("CMI_C13", view)
        # Find a genuine floating-point tie by projecting midpoints of
        # adjacent real y centres back to Earth and forward again.
        import pyproj

        p = self.day.goes_imager_projection.attrs
        h = p["perspective_point_height"]
        # Proj normalizes these axes to GRS80, shifting a midpoint by
        # sub-micrometres. Keep both literal radii from the original header.
        proj = pyproj.Transformer.from_pipeline(
            f"+proj=geos +lon_0=-75 +h={h} +sweep=x +a={p['semi_major_axis']} +b={p['semi_minor_axis']}"
        )
        y = self.day.y.values.astype(float) * h
        middle = (y[1:] + y[:-1]) / 2
        lon, lat = proj.transform(np.zeros_like(middle), middle, direction="INVERSE")
        _, returned = proj.transform(lon, lat)
        pos = np.flatnonzero(middle == returned)[0]
        tie = select_geographic(self.day, latitude=lat[pos], longitude=lon[pos])
        self.assertEqual(tie.attrs["selection_status"], "ambiguous_tie")
        empty = select_geographic(self.day, latitude=(43.65, 43.65), longitude=(-79.38, -79.38))
        self.assertEqual(empty.attrs["selection_status"], "empty_box")
        self.assertEqual(empty.CMI_C13.shape, (3, 0, 0))
        scan = self.day.isel(time=1)
        for i, j, band, flag in [(681, 4502, 15, 3), (401, 2151, 1, 2)]:
            lon, lat = proj.transform(scan.x[j].item() * h, scan.y[i].item() * h, direction="INVERSE")
            actual = select_geographic(scan, latitude=lat, longitude=lon)
            self.assertEqual((actual.row.item(), actual.column.item()), (i, j))
            self.assertEqual(actual[f"DQF_C{band:02d}"].values.item(), flag)
            self.assertEqual(np.isnan(actual[f"CMI_C{band:02d}"].values.item()), band == 15)
            self.assertEqual(
                read_native_point(scan, band, latitude=lat, longitude=lon)["status"],
                "missing" if band == 15 else "observed",
            )
            self.assertTrue(np.isfinite(actual.CMI_C13.values.item()))

    def test_paired_difference(self):
        # PAIR-01. Missing C15 at the second column must not erase its C13 or DQF.
        ref = next(r for _, r in self.by_slot["GOES-East"] if r["case_id"] == DAYLIGHT)
        scan = self.day.isel(time=self.day.source_sha256.values.tolist().index(ref["file_sha256"]))
        fields = [*PAIR, "CMI_C15", "DQF_C15"]
        pair = scan[fields].isel(y=681, x=[4501, 4502]).compute()
        controls = [r for r in records(EVIDENCE / "control-pixels.csv") if r["check"].startswith("paired_")]
        for band in ("13", "15"):
            rows = [r for r in controls if r["channel"] == band]
            self.assertEqual([int(r["column_0"]) for r in rows], [4501, 4502])
            values = [float(r["decoded_CMI"] or "nan") for r in rows]
            np.testing.assert_array_equal(pair[f"CMI_C{band}"], values)
            np.testing.assert_array_equal(pair[f"DQF_C{band}"], [int(r["native_signed_DQF"]) for r in rows])
        difference = pair.CMI_C13 - pair.CMI_C15
        self.assertEqual(difference.count().item(), 1)
        self.assertEqual(difference.mean().item(), 5.65289306640625)
        self.assertEqual((pair.CMI_C13.mean() - pair.CMI_C15.mean()).item(), 4.4545440673828125)
        point = scan[fields].isel(y=638, x=2545).compute()
        self.assertEqual((point.DQF_C13.item(), point.DQF_C15.item()), (0, 0))
        self.assertEqual((point.CMI_C13 - point.CMI_C15).item(), 5.21868896484375)

    def test_explicit_target(self):
        from goesdatabuilder.interpolation import delaunay_weights

        window = select_geographic(self.day[PAIR], **BOX)
        with reads() as requested:
            target = delaunay_weights(window, latitude=[43.65], longitude=[-79.38])
            contributors = window.sel(row=target.source_row, column=target.source_column)
        self.assertEqual(requested, [])
        for axis, expected in POINT.items():
            result = (contributors[axis] * target.weight).sum("vertex")
            self.assertAlmostEqual(result.item(), expected, places=10)
        estimate = (contributors.CMI_C13 * target.weight).sum("vertex", skipna=False).compute()
        self.assertEqual(estimate.shape, (3, 1, 1))
        np.testing.assert_equal(estimate.time.values, self.day.time.values)
        self.assertEqual(contributors.DQF_C13.sizes["vertex"], 3)
        self.assertTrue(np.all(contributors.DQF_C13.compute().values == 0))

    def test_group_order_and_definitions(self):
        with open_published_groups(os.environ["GOES_TEST_ROOT"], chunks={}) as (_, published):
            groups = {key: published[key] for key in reversed(self.plan["groups"])}
            reverse = _orbital_view(groups, "GOES-East")
            xr.testing.assert_identical(
                select_geographic(reverse, **POINT)[PAIR].assign_attrs(generation=self.east.attrs["generation"]),
                select_geographic(self.east, **POINT)[PAIR],
            )
            self.assertNotIn("flag_values", self.east.DQF_C13.attrs)
            self.assertNotIn("flag_meanings", self.east.DQF_C13.attrs)
            self.assertNotIn("group_id", self.east.attrs)
            for key, path_ref in zip(self.east.group_id.values, self.by_slot["GOES-East"], strict=True):
                with netCDF4.Dataset(path_ref[0]) as source:
                    for name in NATIVE_FIELDS:
                        if name.startswith("DQF"):
                            np.testing.assert_equal(
                                groups[key][name].attrs["flag_values"], source[name].flag_values.tolist()
                            )
                            self.assertEqual(groups[key][name].attrs["flag_meanings"], source[name].flag_meanings)
                        else:
                            self.assertEqual(
                                groups[key][name].encoding["scale_factor"], float(source[name].scale_factor)
                            )
            # A changed unit or reusing a key for a shifted grid must fail before data access.
            key = self.east.group_id.values[0]
            with patch.dict(groups[key].CMI_C13.attrs, units="degC"), self.assertRaisesRegex(ValueError, "quantity"):
                _orbital_view(groups, "GOES-East")
            groups[key] = groups[key].assign_coords(x=groups[key].x[::-1])
            with self.assertRaisesRegex(ValueError, "geometry"):
                _orbital_view(groups, "GOES-East")

    def test_handover_control(self):
        # Change only in-memory header labels and time. No assertion about G19 pixels.
        key = self.east.group_id.values[-1]
        path = self.generation / "groups" / f"{key}.zarr"
        with xr.open_zarr(path, consolidated=False, chunks={}) as group:
            headers = [json.loads(v) for v in group.source_attributes.values]
            for h, sat in zip(headers, ("G16", "G19", "G16", "G19"), strict=True):
                h["global"]["platform_ID"] = sat
            at = np.datetime64("2025-04-07T15:10:00", "ns")
            before = at - np.timedelta64(1, "ns")
            trial = group.assign_coords(time=[before, before, at, at])
            trial["source_attributes"] = ("time", [json.dumps(h) for h in headers])
            view = _orbital_view({key: trial}, "GOES-East")
            self.assertEqual(view.platform_id.values.tolist(), ["G16", "G19"])
            self.assertEqual(view.source_sha256.values.tolist(), group.source_sha256.values[[0, 3]].tolist())
            gap = _orbital_view({key: trial.isel(time=[1, 2])}, "GOES-East")
            self.assertEqual(gap.sizes["time"], 0)
            with self.assertRaises(LookupError):
                _orbital_view({key: trial}, "GOES-West")
            # A known platform and switch time cannot establish a missing orbital slot.
            del headers[0]["global"]["orbital_slot"]
            trial["source_attributes"] = ("time", [json.dumps(h) for h in headers])
            with self.assertRaisesRegex(ValueError, "orbital slot"):
                _orbital_view({key: trial}, "GOES-East")

    def test_invalid_selections(self):
        for lat, lon in [((44, 43), (-80, -76)), (43, (-80, -76)), (91, 0), ((43, 50), (-181, 0))]:
            with self.assertRaises(ValueError):
                select_geographic(self.east, latitude=lat, longitude=lon)
        with self.assertRaisesRegex(ValueError, "full native"):
            select_geographic(self.east.isel(x=slice(5, None)), **POINT)

    def test_limb_window(self):
        # The eastern edge is invisible. The last Earth column still has
        # centres in the box, including the one nearest 0 N, 6 E.
        with reads() as requests:
            result = select_geographic(self.east[PAIR], latitude=(-0.25, 0.25), longitude=(5.7, 7))
            self.assertTrue(result.in_region.sel(row=2711, column=5423).item())
            self.assertEqual(result.attrs["selection_status"], "selected")
            self.assertEqual(requests, [])

    def test_one_time_one_pair(self):
        with reads() as requests:
            sample = select_geographic(self.day.isel(time=1)[PAIR], **POINT).load()
        science = [p for p, _, _ in requests if p.parts[-5] in NATIVE_FIELDS]
        self.assertCountEqual([p.parts[-5] for p in science], PAIR)
        self.assertEqual({p.parts[-3:] for p in science}, {("1", "1", "5")})
        self.assertEqual(round(sample.CMI_C13.item(), 3), 265.438)
