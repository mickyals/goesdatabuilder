"""One selected observation, with explicit negative controls on disposable outputs."""

import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import numpy as np
import xarray as xr
import zarr

from goesdatabuilder import GOESMetadataCatalog, GOESMultiCloudObservation, build_native, read_native_point
from goesdatabuilder.store.datasets.native import _validate_source
from goesdatabuilder.store.zarrstore import ZarrStoreBuilder
from tests.reference import DOCS, records, verified_source


@unittest.skipUnless(os.environ.get("M01_SOURCE"), "Blocked: provide the verified daylight NetCDF via M01_SOURCE")
class NativeScan(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.source, cls.row = verified_source()

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dest = Path(tmp.name) / "native.zarr"

    @contextmanager
    def single_open(self):
        opened, closed = [], []
        open_dataset = xr.open_dataset

        def track(path, **kwargs):
            opened.append(path)
            ds = open_dataset(path, **kwargs)
            close = ds._close

            def record_close():
                close()
                closed.append(path)

            ds.set_close(record_close)
            return ds

        with (
            patch.object(xr, "open_dataset", track),
            patch.object(xr, "open_mfdataset", side_effect=AssertionError("opened inventory")),
            patch.object(np, "meshgrid", side_effect=AssertionError("built a dense grid")),
            patch("scipy.spatial.Delaunay", side_effect=AssertionError("built geographic weights")),
            patch.dict(sys.modules, {"goesdatabuilder.regrid.geostationary": None}),
        ):
            yield
        self.assertEqual(opened, [self.source])
        self.assertEqual(closed, opened)

    def test_round_trip(self):
        inventory = records(DOCS / "goes16-point-checks.csv")
        self.assertEqual(len(inventory), 6)
        with self.single_open():
            selection = next(r for r in inventory if r["observation_id"] == self.row["observation_id"])
            paths = [self.source.with_name(Path(r["url"]).name) for r in inventory]
            scans = GOESMultiCloudObservation(paths, validate=False)
            selected = self.source.with_name(Path(selection["url"]).name)
            (local,) = scans[scans.nc_files.index(selected)].nc_files
            path = build_native(
                local,
                self.dest,
                expected_observation_id=selection["observation_id"],
                expected_sha256=selection["file_sha256"],
            )
        self.assertEqual(path, self.dest)
        subprocess.run([sys.executable, "-m", "tests.verify_native", str(path)], check=True)

        # Controlled column permutation in one stored block, after the full comparison.
        field = zarr.open_array(path / "CMI_C13", mode="r+")
        index = (0, slice(452, 904), slice(2545, 2547))
        field[index] = field[index][:, ::-1]
        with (
            xr.open_zarr(path, decode_cf=False, consolidated=False, chunks=None) as stored,
            GOESMultiCloudObservation.open_source(self.source) as raw,
        ):
            with self.assertRaisesRegex(AssertionError, "CMI_C13"):
                np.testing.assert_array_equal(
                    stored.CMI_C13[index].values, raw.CMI_C13[index[1:]].values, err_msg="CMI_C13"
                )

    def test_interrupted_native_write(self):
        write = ZarrStoreBuilder.write_array

        def stop(store, *args, **kwargs):
            write(store, *args, **kwargs)
            raise InterruptedError("stopped after a real stripe")

        with (
            self.single_open(),
            patch.object(ZarrStoreBuilder, "write_array", stop),
            self.assertRaisesRegex(InterruptedError, "real stripe"),
        ):
            build_native(self.source, self.dest)
        self.assertEqual(list(self.dest.parent.iterdir()), [])

    def test_reject_conflicts(self):
        other = next(r for r in records(DOCS / "goes16-point-checks.csv") if r["case_id"] != self.row["case_id"])
        with self.assertRaisesRegex(ValueError, "SHA-256"):
            build_native(self.source, self.dest, expected_sha256=other["file_sha256"])
        with self.single_open(), self.assertRaisesRegex(ValueError, "observation ID"):
            build_native(self.source, self.dest, expected_observation_id=other["observation_id"])
        with self.assertRaisesRegex(TypeError, "target_grid"):
            build_native(self.source, self.dest, target_grid={})
        self.assertFalse(self.dest.exists())

    def test_inspection(self):
        catalog = GOESMetadataCatalog()
        scanned = catalog.scan_file(self.source)
        with GOESMultiCloudObservation.open_source(self.source) as raw:
            ds = xr.decode_cf(raw)
            inspection = catalog.inspect_dataset(ds)
            for key in ("issues", "data_quality", "band_statistics"):
                self.assertEqual(scanned[key], inspection[key])
            self.assertEqual(inspection["issues"], [])
            self.assertEqual(inspection["global_attrs"]["observation_id"], self.row["observation_id"])
            self.assertEqual(read_native_point(ds, 13, latitude=0, longitude=105)["status"], "beyond_limb")
            crop = ds.isel(x=slice(2542, 2549), y=slice(636, 641))
            with self.assertRaisesRegex(ValueError, "full native"):
                read_native_point(crop, 13, latitude=43.65, longitude=-79.38)
            # Mutate only the open in-memory view of this verified scan.
            ds["outlier_pixel_count_C15"] = xr.full_like(ds.outlier_pixel_count_C15, np.nan, dtype=float)
            ds.attrs["time_coverage_end"] = ds.attrs["time_coverage_start"]
            issue = catalog.inspect_dataset(ds)
            self.assertEqual(len(issue["band_statistics"]), 16)
            self.assertIsNone(issue["band_statistics"][14]["outlier_count"])
            self.assertIn("Missing outlier count for C15", issue["issues"])
            self.assertIn("Missing or non-increasing scan bounds", issue["issues"])
            self.assertIn("Missing observation time or time outside scan bounds", issue["issues"])
            raw.CMI_C13.attrs["ancillary_variables"] = "missing_quality"
            with self.assertRaisesRegex(ValueError, "dangling"):
                _validate_source(raw, ds)

    def test_load_then_close(self):
        # Exercise the lifetime of a lazily opened, bounded real view.
        with xr.open_dataset(self.source, chunks={}) as ds:
            window = ds[["CMI_C13"]].isel(y=slice(636, 641), x=slice(2542, 2549))
            closed = []
            window.set_close(lambda: closed.append(True))
            with patch.object(GOESMultiCloudObservation, "_open_dataset", return_value=window) as opened:
                with GOESMultiCloudObservation([self.source], validate=False) as scan:
                    self.assertIs(scan.load(), scan)
                    self.assertEqual(window.CMI_C13[2, 3].item(), np.float32(self.row["CMI_C13_K"]))
                scan.close()
            opened.assert_called_once()
            self.assertEqual(closed, [True])

    def test_unopened_close(self):
        with patch.object(xr, "open_mfdataset", side_effect=AssertionError("unexpected open")):
            scan = GOESMultiCloudObservation([self.source], validate=False)
            scan.close()
            scan.close()
