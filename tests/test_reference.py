"""Source control for POINT independent of the public selector."""

import os
import unittest

import netCDF4
import numpy as np

from tests.reference import DAYLIGHT, EVIDENCE, records, verified_source


@unittest.skipUnless(
    os.environ.get("GOES_TEST_SOURCE"), "Blocked: provide the verified daylight NetCDF via GOES_TEST_SOURCE"
)
class SourceControl(unittest.TestCase):
    def test_wrong_address_same_quality(self):
        source, row = verified_source()
        control = next(r for r in records(EVIDENCE / "control-pixels.csv") if r["check"] == "transposed")
        self.assertEqual(control["case_id"], DAYLIGHT)
        i, j = int(row["row_0"]), int(row["column_0"])
        with netCDF4.Dataset(source) as ds:
            self.assertEqual(ds.id, row["observation_id"])
            ds.set_auto_maskandscale(False)
            cmi, dqf = ds["CMI_C13"], ds["DQF_C13"]
            self.assertEqual(dqf[i, j], dqf[j, i])
            self.assertEqual(int(dqf[i, j]), int(row["DQF_C13_raw"]))
            self.assertEqual(int(cmi[i, j]), int(row["CMI_C13_raw"]))
            self.assertEqual(int(cmi[j, i]), int(control["native_signed_CMI"]))
            with self.assertRaisesRegex(AssertionError, "wrong C13 code"):
                self.assertEqual(int(cmi[j, i]), int(row["CMI_C13_raw"]), "wrong C13 code")
            ds.set_auto_maskandscale(True)
            self.assertEqual(cmi[i, j], np.float32(row["CMI_C13_K"]))
            self.assertEqual(cmi[j, i], np.float32(control["decoded_CMI"]))


class SignedControls(unittest.TestCase):
    def test_2017_zero_and_fill(self):
        import xarray as xr

        from tests.reference import FIXTURES, verify_records

        verify_records()
        case = "G16-20170228-00"
        point = next(r for r in records(FIXTURES / "goes16-point-checks.csv") if r["case_id"] == case)
        audit = next(r for r in records(EVIDENCE / "netcdf-audit.csv") if r["case_id"] == case)
        fill = next(
            r for r in records(EVIDENCE / "control-pixels.csv") if r["case_id"] == case and r["check"] == "fill"
        )
        self.assertEqual((point["row_0"], point["column_0"]), ("641", "3094"))
        self.assertEqual((fill["row_0"], fill["column_0"], fill["channel"]), ("0", "0", "01"))
        definitions = {
            r["field"]: r
            for r in records(EVIDENCE / "field-definitions.csv")
            if r["storage_group"] == audit["storage_group"]
        }
        for kind, expected in (("CMI", 0), ("DQF", 2)):
            field = f"{kind}_C01"
            definition = definitions[field]
            dtype = np.dtype(definition["signed_storage"])
            raw = np.array([point[f"{field}_raw"], fill[f"native_signed_{kind}"]], dtype=dtype)
            np.testing.assert_array_equal(raw, [expected, -1])
            attrs = {"_FillValue": dtype.type(definition["signed_fill"]), "_Unsigned": definition["unsigned_attribute"]}
            self.assertEqual(attrs["_Unsigned"], "true")
            if kind == "CMI":
                attrs.update({key: np.float32(definition[key]) for key in ("scale_factor", "add_offset")})
            else:
                self.assertEqual(raw.view("u1")[1], 255)
                self.assertNotIn("255", definition["flag_values"].split())
            decoded = xr.decode_cf(xr.Dataset({field: ("sample", raw, attrs)}))
            np.testing.assert_equal(decoded[field].values, [expected, np.nan])
