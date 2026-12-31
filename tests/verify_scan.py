"""Reopen in a new process. Compare NetCDF codes before invoking any selector."""

import sys
import unittest
from pathlib import Path

import netCDF4
import numpy as np
import xarray as xr

from tests.reference import verified_source


class StoredScanChecks(unittest.TestCase):
    def check_storage(self, path):
        source, row = verified_source()
        with (
            netCDF4.Dataset(source) as original,
            xr.open_zarr(path, decode_cf=False, consolidated=False, chunks=None) as packed,
            xr.open_zarr(path, consolidated=False, chunks=None) as ordinary,
        ):
            original.set_auto_maskandscale(False)
            self.assertEqual(original.id, row["observation_id"])
            self.assertEqual(original.dataset_name, source.name)
            self.assertEqual(packed.attrs["source_sha256"], row["file_sha256"])
            self.assertEqual(packed.attrs["id"], row["observation_id"])
            self.assertEqual(packed.attrs["inspection_issues"], [])
            for name in original.ncattrs():
                self.assertEqual(packed.attrs[name], original.getncattr(name))
            self.assertEqual(ordinary.sizes["time"], 1)
            self.assertEqual(
                ordinary.time.values[0].astype("datetime64[us]"), np.datetime64(row["observation_utc"][:-1])
            )
            start, end = ordinary.time_bounds.values[0]
            self.assertLess(start, ordinary.time.values[0])
            self.assertLess(ordinary.time.values[0], end)
            self.assertEqual(ordinary.time.attrs["bounds"], "time_bounds")
            for axis in ("x", "y"):
                self.assertEqual(ordinary[axis].attrs["units"], "rad")
                self.assertEqual(ordinary[axis].dtype, np.dtype("float32"))
                var = original[axis]
                np.testing.assert_array_equal(ordinary[axis].values, var[:] * var.scale_factor + var.add_offset)
            for name, var in original.variables.items():
                target = {"x": "packed_x", "y": "packed_y", "t": "time"}.get(name, name)
                actual = packed[target]
                self.assertEqual(actual.dtype, var.dtype, name)
                for attr in var.ncattrs():
                    expected = var.getncattr(attr)
                    if attr == "coordinates":
                        expected = " ".join("time" if w == "t" else w for w in expected.split())
                    if attr == "cell_methods":
                        expected = expected.replace("t: ", "time: ", 1)
                    np.testing.assert_equal(actual.attrs[attr], expected, err_msg=f"{target}.{attr}")
                for attr in ("bounds", "coordinates", "grid_mapping", "ancillary_variables"):
                    for link in actual.attrs.get(attr, "").split():
                        self.assertIn(link, packed.variables, f"{target}.{attr}")
                if name.startswith(("CMI_C", "DQF_C")):
                    self.assertEqual(actual.dims, ("time", "y", "x"))
                    self.assertEqual(actual.shape, (1, *var.shape))
                else:
                    data = actual.isel(time=0) if "time" in actual.dims else actual
                    np.testing.assert_equal(data.values, var[...], err_msg=target)
            self.check_fields(original, packed, ordinary)
            i, j = int(row["row_0"]), int(row["column_0"])
            self.assertEqual(packed.CMI_C13[0, i, j].item(), int(row["CMI_C13_raw"]))
            self.assertEqual(packed.DQF_C13[0, i, j].item(), 0)
            self.assertEqual(packed.CMI_C01[0, 401, 2151].item(), 3239)
            self.assertEqual(packed.DQF_C01[0, 401, 2151].item(), 2)
            self.assertGreater(ordinary.CMI_C01[0, 401, 2151].item(), 1)
            self.assertTrue(np.isnan(ordinary.CMI_C15[0, 681, 4502].item()))
            self.assertEqual(ordinary.DQF_C15[0, 681, 4502].item(), 3)

        # Repeat via public lookups only after checking the stored native addresses.
        from goesdatabuilder import read_native_point

        with xr.open_dataset(source, engine="netcdf4") as nc, xr.open_zarr(path, consolidated=False) as stored:
            for ds in (nc, stored):
                point = read_native_point(
                    ds, 13, latitude=float(row["query_lat_deg"]), longitude=float(row["query_lon_deg"])
                )
                self.assertEqual(point["observation_id"], row["observation_id"])
                self.assertEqual((point["row"], point["column"]), (i, j))
                self.assertEqual(point["time"], nc.t.values[()])
                self.assertEqual(round(point["centre_latitude"], 8), float(row["centre_lat_deg"]))
                self.assertEqual(round(point["centre_longitude"], 8), float(row["centre_lon_deg"]))
                self.assertEqual((point["quality"], point["units"], point["status"]), (0, "K", "observed"))
                ref = np.float32(row["CMI_C13_K"])
                self.assertLessEqual(abs(point["value"] - float(ref)), float(np.spacing(ref)))
                print("Native point", point, flush=True)

    def check_fields(self, source, packed, ordinary):
        fields = [name for name in source.variables if name.startswith(("CMI_C", "DQF_C"))]
        self.assertEqual(len(fields), 32)
        maximum = 0
        total = 0
        for name in fields:
            var = source[name]
            for start in range(0, var.shape[0], 452):
                rows = slice(start, start + 452)
                raw = var[rows, :]
                np.testing.assert_array_equal(packed[name][0, rows, :].values, raw, err_msg=f"{name} row {start}")
                total += raw.size
                decoded = ordinary[name][0, rows, :].values
                valid = raw != var._FillValue
                np.testing.assert_array_equal(np.isnan(decoded), ~valid, err_msg=name)
                self.assertEqual(var._Unsigned, "true")
                codes = raw[valid].view(f"u{raw.itemsize}")
                if name.startswith("DQF"):
                    np.testing.assert_array_equal(decoded[valid], codes, err_msg=name)
                else:
                    expected = codes.astype(np.float32) * var.scale_factor + var.add_offset
                    error = np.abs(decoded[valid] - expected) / np.abs(np.spacing(expected))
                    worst = error.max(initial=0)
                    self.assertLessEqual(worst, 1, f"{name} row {start}")
                    maximum = max(maximum, worst)
        print(
            f"Verified {total} signed codes, masks and decoded fields. Maximum error {maximum} source ULP", flush=True
        )


if __name__ == "__main__":
    StoredScanChecks().check_storage(Path(sys.argv[1]))
