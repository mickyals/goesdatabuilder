"""Full-disk catalogue evidence from the six pinned NetCDF files."""

import os
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import netCDF4
import pandas as pd
import xarray as xr

from goesdatabuilder import (
    GOESMetadataCatalog,
    inspect_packed_scan,
    open_abi_netcdf,
    plan_time_series,
    read_native_point,
)
from goesdatabuilder.observation_catalog import _band_support
from tests.reference import DOCS, records, verified_inventory

RUNS = DOCS / "runs"
COUNTS = ["joint_observed_count", "cmi_missing_count", "dqf_missing_count", "dqf_undeclared_count"]


@unittest.skipUnless(os.environ.get("GOES_TEST_DATA"), "Blocked: provide all six verified originals via GOES_TEST_DATA")
class FullDisk(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sources = verified_inventory()
        cls.paths = list(cls.sources)
        cls.plan = plan_time_series({r["case_id"]: p for p, r in reversed(cls.sources.items())})

    def test_selected_revision(self):
        with xr.open_dataset(self.paths[2], chunks={}) as first, xr.open_dataset(self.paths[3], chunks={}) as second:
            scans = xr.concat(
                [
                    ds[["CMI_C13", "DQF_C13", "goes_imager_projection", "x_image_bounds", "y_image_bounds"]]
                    .rename(t="time")
                    .assign(observation_id=ds.attrs["id"], dataset_name=ds.attrs["dataset_name"])
                    for ds in (first, second)
                ],
                dim="time",
                coords="minimal",
                compat="equals",
                join="exact",
            )
            selected = scans.isel(time=1)
            expected = self.sources[self.paths[3]]
            selected.attrs["source_sha256"] = self.sources[self.paths[2]]["file_sha256"]
            point = read_native_point(selected, 13, latitude=43.65, longitude=-79.38)
            self.assertEqual(point["time"], selected.time.values[()])
            self.assertEqual(point["observation_id"], expected["observation_id"])
            self.assertEqual(point["dataset_name"], self.paths[3].name)
            self.assertIsNone(point["source_sha256"])
            self.assertAlmostEqual(point["value"], float(expected["CMI_C13_K"]), places=5)
            with self.assertRaisesRegex(ValueError, "Incomplete selected"):
                read_native_point(selected.drop_vars("dataset_name"), 13, latitude=43.65, longitude=-79.38)

    def test_metadata_only_is_unresolved(self):
        with (
            patch("goesdatabuilder.observation_catalog._band_support", side_effect=AssertionError),
            patch("goesdatabuilder.observation_catalog.daylight_counts", side_effect=AssertionError),
        ):
            catalog = GOESMetadataCatalog().scan_files(self.paths[:1], hash_sources=True)
        self.assertEqual(len(catalog), 1)
        self.assertNotIn("joint_observed_count", catalog.band_statistics)
        self.assertNotIn("daylight_fraction", catalog.observations)
        self.assertEqual(catalog.full_disk_selection(self.plan).status.tolist(), ["unresolved"] * 6)

    def test_packed_controls(self):
        with open_abi_netcdf(self.paths[0]) as raw:
            # Real zero reflectance with DQF 2 counts as a recorded pair.
            pixel = raw.isel(y=[641], x=[3094])
            self.assertEqual(_band_support(pixel.CMI_C01, pixel.DQF_C01)["joint_observed_count"], 1)
        with open_abi_netcdf(self.paths[3]) as raw:
            pixels = raw.isel(y=[681], x=slice(4501, 4503))
            for i, n in enumerate((16, 15)):
                cell = pixels.isel(x=[i])
                self.assertEqual(
                    sum(
                        _band_support(cell[f"CMI_C{band:02d}"], cell[f"DQF_C{band:02d}"])["joint_observed_count"]
                        for band in range(1, 17)
                    ),
                    n,
                )
            self.assertEqual(
                _band_support(pixels.CMI_C15, pixels.DQF_C15), dict(zip(COUNTS, [1, 1, 0, 0], strict=True))
            )
            # Inject an undeclared category at 4501. DQF 3 at 4502 still has no CMI.
            flags = pixels.DQF_C15.load().copy(deep=True)
            flags.values[0, 0] = 99
            self.assertEqual(_band_support(pixels.CMI_C15, flags), dict(zip(COUNTS, [0, 1, 0, 1], strict=True)))
            raw.band_id_C01.load().values[...] = 2
            with self.assertRaisesRegex(ValueError, "band ID"):
                inspect_packed_scan(raw, source_sha256=self.sources[self.paths[3]]["file_sha256"])
            raw.band_id_C01.values[...] = 1
            raw.CMI_C01.attrs["ancillary_variables"] = "DQF_C01 DQF_C02"
            with self.assertRaisesRegex(ValueError, "own quality"):
                inspect_packed_scan(
                    raw, source_sha256=self.sources[self.paths[3]]["file_sha256"], measure_full_disk=True
                )

    def test_reflective_fill_copy(self):
        """Inject a whole-disk loss in a private copy. This is no evidence about natural darkness."""
        original = self.paths[2]
        with tempfile.TemporaryDirectory() as scratch:
            copy = Path(scratch) / original.name
            shutil.copyfile(original, copy)
            with netCDF4.Dataset(copy, "r+") as ds:
                ds.set_auto_maskandscale(False)
                for band in range(1, 7):
                    for name in ("CMI", "DQF"):
                        field = ds[f"{name}_C{band:02d}"]
                        field[:] = field._FillValue
            plan = plan_time_series({"injected": copy})
            self.assertNotIn(plan["inventory"]["injected"], self.plan["slots"])
            catalog = GOESMetadataCatalog().scan_files([copy], measure_full_disk=True)
            self.assertEqual(len(catalog), 1, catalog.validation_errors)
            catalog.to_csv(scratch)
            loaded = GOESMetadataCatalog.from_csv(scratch)
            stats = loaded.band_statistics.query("band <= 6")
            self.assertEqual(stats.joint_observed_count.tolist(), [0] * 6)
            self.assertEqual(stats.cmi_missing_count.tolist(), [5424**2] * 6)
            self.assertEqual(stats.dqf_missing_count.tolist(), [5424**2] * 6)
            self.assertEqual(loaded.full_disk_selection(plan).status.tolist(), ["eligible"])
            self.assertEqual(loaded.full_disk_selection(self.plan).status.tolist(), ["unresolved"] * 6)

    def test_full_disk(self):
        catalog = GOESMetadataCatalog().scan_files(self.paths, measure_full_disk=True, workers=2)
        self.assertEqual(len(catalog), 6, catalog.validation_errors)
        with tempfile.TemporaryDirectory() as scratch:
            catalog.to_csv(Path(scratch))
            loaded = GOESMetadataCatalog.from_csv(Path(scratch))
            # A failed rescan cannot silently leave the old passing tables attached.
            failed = GOESMetadataCatalog().scan_files([Path(scratch) / self.paths[0].name], measure_full_disk=True)
            with self.assertRaisesRegex(ValueError, "stale"):
                failed.to_csv(scratch)
            self.assertFalse((Path(scratch) / "validation_errors.csv").exists())
            decisions = catalog.full_disk_selection(self.plan)
            pd.testing.assert_frame_equal(decisions, loaded.full_disk_selection(self.plan))
            self.assertEqual(decisions.status.tolist(), ["eligible"] * 6, decisions.to_string())
            self.assertEqual(decisions.source_sha256.tolist(), [row["file_sha256"] for row in self.sources.values()])
            self.check_measurements(catalog)
            self.check_measurements(loaded)
            self.check_changed_tables(loaded, Path(scratch))

    def check_measurements(self, catalog):
        stats = catalog.band_statistics.set_index(["source_sha256", "band"]).sort_index()
        expected = records(RUNS / "2026-12-30-full-disk-counts.csv")
        self.assertEqual(len(expected), len(stats))
        self.assertEqual(len(stats), 96)
        for row in expected:
            digest = self.plan["inventory"][row["case_id"]]
            actual = stats.loc[(digest, int(row["band"]))]
            self.assertEqual([actual[k] for k in COUNTS], [int(row[k]) for k in COUNTS])
        observations = catalog.observations.set_index("source_sha256")
        controls = records(RUNS / "2026-12-30-illumination.csv")
        self.assertEqual(len(controls), 6)
        for row in controls:
            obs = observations.loc[self.plan["inventory"][row["case_id"]]]
            self.assertEqual(obs.daylight_method, "usno-geometric-midpoint-v1")
            self.assertEqual((obs.grid_height, obs.grid_width), (5424, 5424))
            self.assertEqual(obs.earth_pixel_count, int(row["earth_pixel_count"]))
            self.assertAlmostEqual(obs.daylight_fraction, obs.daylight_pixel_count / obs.earth_pixel_count, places=14)
            self.assertAlmostEqual(obs.daylight_fraction, float(row["daylight_fraction"]), delta=0.0002)

    def check_changed_tables(self, catalog, root):
        # These are injected CSV faults. No reference has an unsupported entire band.
        def check(table, frame, status, reason=""):
            with self.subTest(table=table, status=status, reason=reason):
                catalog.to_csv(root)
                frame.to_csv(root / table, index=False)
                decision = GOESMetadataCatalog.from_csv(root).full_disk_selection(self.plan)
                self.assertEqual(decision.status.tolist(), [status] + ["eligible"] * 5, decision.to_string())
                self.assertIn(reason, decision.reason.iloc[0])

        name = "band_statistics.csv"
        bands = catalog.band_statistics
        check(name, bands.iloc[::-1], "eligible")
        check(name, bands.drop(0), "unresolved", "C01")
        check(name, pd.concat([bands, bands.iloc[:1]]), "unresolved", "C01")
        for key, value in (
            ("joint_observed_count", pd.NA),
            ("joint_observed_count", 5424**2),
            ("has_cmi", False),
            ("has_dqf", False),
            ("grid_id", "other"),
            ("support_rule", "crop"),
        ):
            changed = bands.copy()
            changed.loc[0, key] = value
            check(name, changed, "unresolved", "C01")
        # Zero observed pairs across all reflective bands, then also C07.
        changed = bands.copy()
        changed.loc[:5, ["joint_observed_count", "cmi_missing_count"]] = [0, 5424**2]
        check(name, changed, "eligible")
        changed.loc[6, ["joint_observed_count", "cmi_missing_count"]] = [0, 5424**2]
        check(name, changed, "excluded", "C07")
        obs = catalog.observations
        check("observations.csv", obs.drop(columns=["daylight_fraction"]), "eligible")
        check("observations.csv", pd.concat([obs, obs.iloc[:1]]), "unresolved")
        obs.loc[0, "time"] = obs.loc[1, "time"]
        check("observations.csv", obs, "unresolved", "time")
        check("global_data_quality.csv", catalog.data_quality.drop(0), "unresolved", "quality")
