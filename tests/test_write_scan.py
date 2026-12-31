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

from goesdatabuilder import (
    GOESMetadataCatalog,
    discover_goes_files,
    inspect_decoded_scan,
    open_abi_netcdf,
    read_native_point,
    write_native_scan,
)
from goesdatabuilder.abi_netcdf import _validate_source
from goesdatabuilder.zarr_store.write_scan import _write_field
from tests.reference import FIXTURES, records, verified_source


@unittest.skipUnless(
    os.environ.get("GOES_TEST_SOURCE"), "Blocked: provide the verified daylight NetCDF via GOES_TEST_SOURCE"
)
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
        ):
            yield
        self.assertEqual(opened, [self.source])
        self.assertEqual(closed, opened)

    def test_round_trip(self):
        inventory = records(FIXTURES / "goes16-point-checks.csv")
        self.assertEqual(len(inventory), 6)
        with self.single_open():
            selection = next(r for r in inventory if r["observation_id"] == self.row["observation_id"])
            paths = [self.source.with_name(Path(r["url"]).name) for r in inventory]
            scans = discover_goes_files(paths)
            selected = self.source.with_name(Path(selection["url"]).name)
            local = scans[scans.index(selected)]
            path = write_native_scan(
                local,
                self.dest,
                expected_observation_id=selection["observation_id"],
                expected_sha256=selection["file_sha256"],
            )
        self.assertEqual(path, self.dest)
        subprocess.run([sys.executable, "-m", "tests.verify_scan", str(path)], check=True)

        # Controlled column permutation in one stored block, after the full comparison.
        field = zarr.open_array(path / "CMI_C13", mode="r+")
        index = (0, slice(452, 904), slice(2545, 2547))
        field[index] = field[index][:, ::-1]
        with (
            xr.open_zarr(path, decode_cf=False, consolidated=False, chunks=None) as stored,
            open_abi_netcdf(self.source) as raw,
        ):
            with self.assertRaisesRegex(AssertionError, "CMI_C13"):
                np.testing.assert_array_equal(
                    stored.CMI_C13[index].values, raw.CMI_C13[index[1:]].values, err_msg="CMI_C13"
                )

    def test_packed_field_invariants(self):
        with open_abi_netcdf(self.source) as raw, zarr.storage.MemoryStore() as store:
            field = raw.CMI_C13
            group = zarr.open_group(store, mode="w", zarr_format=3)
            array = group.create_array(
                field.name,
                shape=(1, *field.shape),
                chunks=(1, 452, 452),
                dtype=field.dtype,
                dimension_names=("time", "y", "x"),
            )
            # Same name and dimensions, but signed byte flags cannot stand in for packed CMI.
            wrong_type = raw.DQF_C13.rename(field.name)
            with patch.object(zarr.Array, "__setitem__", side_effect=AssertionError("attempted a write")):
                for bad, slot in ((field.T, 0), (field.isel(y=slice(1)), 0), (wrong_type, 0), (field, -1), (field, 1)):
                    with self.assertRaisesRegex(ValueError, "Incompatible packed field"):
                        _write_field(group, bad, slot)
            self.assertEqual(array.nchunks_initialized, 0)

    def test_explicit_inputs(self):
        with patch.dict(
            os.environ,
            GOES_FILE_DIR="missing",
            GOES_WEIGHTS_DIR="missing",
            GOES_OUTPUT_DIR="missing",
            GOES_STORE_DIR="missing",
        ):
            with self.assertRaises(TypeError):
                GOESMetadataCatalog(regridding={"target": {"resolution": "invalid"}})
            catalog = GOESMetadataCatalog()
            self.assertEqual(
                catalog.scan_file(self.source)["global_attrs"]["observation_id"], self.row["observation_id"]
            )
            self.assertEqual(discover_goes_files(self.source), [self.source])
            with self.assertRaises(TypeError):
                catalog.to_csv()
        with open_abi_netcdf(self.source) as raw:
            decoded = xr.decode_cf(raw)
            del decoded.attrs["orbital_slot"]
            record = inspect_decoded_scan(decoded)
            self.assertIn("Missing orbital slot", record["issues"])
            self.assertNotIn("orbital_slot", record["global_attrs"])
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                inspect_decoded_scan(decoded, source_sha256="invalid")

    def test_interrupted_native_write(self):
        write = zarr.Array.__setitem__

        def stop(array, index, value):
            write(array, index, value)
            if array.name == "/CMI_C01":
                self.assertEqual(value.shape, (452, 5424))
                raise InterruptedError("stopped after a real stripe")

        with (
            self.single_open(),
            patch.object(zarr.Array, "__setitem__", stop),
            self.assertRaisesRegex(InterruptedError, "real stripe"),
        ):
            write_native_scan(self.source, self.dest)
        self.assertEqual(list(self.dest.parent.iterdir()), [])

    def test_reject_conflicts(self):
        other = next(r for r in records(FIXTURES / "goes16-point-checks.csv") if r["case_id"] != self.row["case_id"])
        with self.assertRaisesRegex(ValueError, "SHA-256"):
            write_native_scan(self.source, self.dest, expected_sha256=other["file_sha256"])
        with self.single_open(), self.assertRaisesRegex(ValueError, "observation ID"):
            write_native_scan(self.source, self.dest, expected_observation_id=other["observation_id"])
        with self.assertRaisesRegex(TypeError, "target_grid"):
            write_native_scan(self.source, self.dest, target_grid={})
        self.assertFalse(self.dest.exists())

    def test_inspection(self):
        catalog = GOESMetadataCatalog()
        scanned = catalog.scan_file(self.source)
        with open_abi_netcdf(self.source) as raw:
            ds = xr.decode_cf(raw)
            inspection = inspect_decoded_scan(ds)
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
            issue = inspect_decoded_scan(ds)
            self.assertEqual(len(issue["band_statistics"]), 16)
            self.assertIsNone(issue["band_statistics"][14]["outlier_count"])
            self.assertIn("Missing outlier count for C15", issue["issues"])
            self.assertIn("Missing or non-increasing scan bounds", issue["issues"])
            self.assertIn("Missing observation time or time outside scan bounds", issue["issues"])
            raw.CMI_C13.attrs["ancillary_variables"] = "missing_quality"
            with self.assertRaisesRegex(ValueError, "dangling"):
                _validate_source(raw, ds)

    def test_load_then_close(self):
        with self.single_open(), open_abi_netcdf(self.source) as raw:
            window = raw.CMI_C13.isel(y=slice(636, 641), x=slice(2542, 2549)).load()
        self.assertEqual(window[2, 3].item(), int(self.row["CMI_C13_raw"]))

    def test_discovery_is_metadata_free(self):
        with (
            patch.object(xr, "open_dataset", side_effect=AssertionError("unexpected read")),
            patch.object(xr, "open_mfdataset", side_effect=AssertionError("unexpected inventory read")),
        ):
            self.assertEqual(discover_goes_files(self.source), [self.source])
            self.assertEqual(discover_goes_files(self.source.parent), [self.source])
            paths = self.dest.parent / "input.txt"
            paths.write_text(str(self.source) + "\n")
            self.assertEqual(discover_goes_files(paths), [self.source])
