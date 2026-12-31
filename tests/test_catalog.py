"""Compare the two inspection paths against the original files."""

import os
import shutil
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

import netCDF4
import numpy as np
import pandas as pd
import xarray as xr

from goesdatabuilder import GOESMetadataCatalog as Catalog
from goesdatabuilder import discover_goes_files, inspect_decoded_scan, open_abi_netcdf
from tests.reference import verified_inventory

KEY = ["observation_id", "dataset_name", "source_sha256"]


class CatalogWorkers(unittest.TestCase):
    def test_explicit_gap_and_failed_copy_are_distinct(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inputs = {"NA": None, "001": root / "missing.nc"}
            catalog = Catalog.from_inventory(inputs)
            self.assertEqual(catalog.sources.status.tolist(), ["gap", "error"])
            self.assertEqual(catalog.validation_errors.file_path.tolist(), [str(inputs["001"])])
            self.assertTrue(catalog.observations.empty)
            catalog.to_csv(root)
            restored = Catalog.from_csv(root)
            pd.testing.assert_frame_equal(catalog.sources, restored.sources)
            bad = restored.sources
            bad.loc[1, "status"] = "gap"
            bad.to_csv(root / "sources.csv", index=False)
            with self.assertRaisesRegex(ValueError, "source evidence"):
                Catalog.from_csv(root)

    def test_validate_workers_before_scanning(self):
        for count in (0, -1, True, 1.5, "2"):
            with self.subTest(count=count), self.assertRaisesRegex(ValueError, "workers"):
                Catalog().scan_files([], workers=count)


@unittest.skipUnless(os.environ.get("GOES_TEST_DATA"), "Blocked: provide all six verified originals via GOES_TEST_DATA")
class CatalogRoundTrip(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.inventory = verified_inventory()
        cls.paths = list(cls.inventory)

    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)

    def test_parallel_inspection(self):
        for path in self.paths:
            (self.root / path.name).symlink_to(path.absolute())
        for name in ("invalid.nc", "bad.nc"):
            (self.root / name).touch()
        paths = sorted(self.root.glob("*.nc"))
        serial = Catalog().scan_files(iter(paths), hash_sources=True)
        parallel = Catalog().scan_directory(self.root, hash_sources=True, workers=2)
        for attr in ("observations", "band_statistics", "data_quality"):
            pd.testing.assert_frame_equal(getattr(serial, attr), getattr(parallel, attr))
        fields = ["file_path", "error_message"]
        pd.testing.assert_frame_equal(serial.validation_errors[fields], parallel.validation_errors[fields])
        self.assertEqual(parallel.summary()["invalid_files"], 2)
        self.assertEqual(len(parallel), 6)

    def test_discover_clean_export(self):
        catalog = Catalog().scan_files(self.paths)
        catalog.to_csv(self.root)
        self.assertFalse((self.root / "validation_errors.csv").exists())
        self.assertTrue(Catalog.csv_exists(self.root))
        self.assertEqual(discover_goes_files(self.root), self.paths)
        self.assertEqual(Catalog.files_from_csv(str(self.root)), list(map(str, self.paths)))
        self.assertEqual(Catalog.from_csv(str(self.root)).get_files_for_period(), list(map(str, self.paths)))
        (self.root / "validation_errors.csv").touch()
        self.assertTrue(Catalog.from_csv(self.root).validation_errors.empty)
        self.assertTrue(Catalog.csv_exists(self.root, all_files=True))
        (self.root / "band_statistics.csv").unlink()
        self.assertFalse(Catalog.csv_exists(self.root, all_files=True))
        self.assertEqual(discover_goes_files(self.root), self.paths)

    def test_corrupt_reference(self):
        # Change one CF link in a private copy without touching the input.
        bad = self.root / self.paths[0].name
        shutil.copyfile(self.paths[0], bad)
        with netCDF4.Dataset(bad, mode="r+") as ds:
            ds["CMI_C13"].ancillary_variables = "missing_quality"
        standalone = Catalog()
        self.assertIsNone(standalone.scan_file(bad))
        self.assertEqual(standalone.validation_errors.file_path.tolist(), [str(bad)])
        self.assertEqual(standalone.summary()["invalid_files"], 1)
        catalog = Catalog().scan_files([self.paths[1], bad, *self.paths[2:]])
        self.assertEqual(catalog.get_valid_files(), list(map(str, self.paths[1:])))
        self.assertEqual(len(catalog.band_statistics), 80)
        self.assertEqual(len(catalog.data_quality), 5)
        catalog.to_csv(self.root)
        loaded = Catalog.from_csv(self.root)
        self.assertEqual(loaded.validation_errors.file_path.tolist(), [str(bad)])
        self.assertIn("missing_quality", loaded.validation_errors.error_message.iloc[0])
        self.assertEqual(discover_goes_files(self.root), self.paths[1:])
        with xr.open_dataset(self.paths[0]) as ds:
            ds.CMI_C13.attrs["ancillary_variables"] = "DQF_C15"
            with self.assertRaisesRegex(ValueError, "DQF_C13"):
                inspect_decoded_scan(ds)
        Catalog().scan_files(self.paths[:1]).to_csv(self.root)
        self.assertTrue(Catalog.from_csv(self.root).validation_errors.empty)

    def test_six_revisions(self):
        catalog = Catalog().scan_files(reversed(self.paths), hash_sources=True)
        self.assertEqual(catalog.summary()["valid_files"], 6)
        self.assertEqual(len(catalog.band_statistics), 96)
        copy = catalog.observations
        copy.loc[:, "observation_id"] = "different"
        self.assertNotIn("different", catalog.observations.observation_id.tolist())
        self.assertEqual(len(catalog.data_quality), 6)
        catalog.to_csv(self.root)
        loaded = Catalog.from_csv(self.root)
        for table in ("observations", "band_statistics", "data_quality"):
            keys = KEY + (["band"] if table == "band_statistics" else [])
            before = getattr(catalog, table).set_index(keys).sort_index()
            after = getattr(loaded, table).set_index(keys).sort_index()
            self.assertTrue(before.index.is_unique and after.index.is_unique)
            pd.testing.assert_frame_equal(before, after, check_exact=True)
        self.assertEqual(discover_goes_files(self.root), self.paths)
        self.assertEqual(discover_goes_files(self.root, sort=False), self.paths[::-1])
        self.assertEqual(
            loaded.get_files_for_period(datetime(2024, 6, 28, 18), datetime(2024, 6, 28, 19)), [str(self.paths[3])]
        )
        obs = loaded.observations.set_index(KEY)
        quality = loaded.data_quality.set_index(KEY)
        stats = loaded.band_statistics.set_index([*KEY, "band"]).sort_index()
        for source, row in self.inventory.items():
            key = (row["observation_id"], source.name, row["file_sha256"])
            with self.subTest(case=row["case_id"]), open_abi_netcdf(source) as raw:
                decoded = xr.decode_cf(raw)
                inspected = inspect_decoded_scan(decoded, source_sha256=row["file_sha256"])
                scanned = catalog.scan_file(source, hash_source=True)
                for field in ("file_path", "file_size_mb"):
                    scanned["global_attrs"].pop(field)
                self.assertEqual(inspected, scanned)
                self.assertEqual(inspected["issues"], [])
                self.assertEqual(obs.loc[key, "time"].round("us"), pd.Timestamp(row["observation_utc"]))
                for name, value in zip(
                    ("time", "time_bounds_start", "time_bounds_end"),
                    (decoded.t.values[()], *decoded.time_bounds.values),
                    strict=True,
                ):
                    self.assertEqual(obs.loc[key, name], pd.Timestamp(value, tz="UTC"))
                for name in ("time_coverage_start", "time_coverage_end", "date_created"):
                    self.assertEqual(obs.loc[key, name], pd.Timestamp(raw.attrs[name]))
                self.assertEqual(obs.loc[key, "file_path"], str(source))
                self.assertEqual(obs.loc[key, "instrument_id"], "FM1")
                self.assertEqual(obs.loc[key, "scene_id"], "Full Disk")
                self.assertEqual(
                    float(raw.goes_imager_projection.attrs["longitude_of_projection_origin"]),
                    float(row["projection_origin_lon_deg"]),
                )
                self.assertEqual(raw.sizes["x"], 5424)
                self.assertEqual(raw.sizes["y"], 5424)
            with netCDF4.Dataset(source) as ds:
                # These source scalars are unpacked. netCDF4 auto-masks some real
                # extrema and standard deviations outside the declared range.
                ds.set_auto_maskandscale(False)
                self.assertEqual((ds.id, ds.dataset_name), key[:2])
                for prefix in ("GRB", "L0"):
                    self.assertEqual(
                        quality.loc[key, f"{prefix.lower()}_errors_percent"],
                        ds[f"percent_uncorrectable_{prefix}_errors"][...].item(),
                    )
                for band in range(1, 17):
                    record = stats.loc[(*key, band)]
                    suffix = f"C{band:02d}"
                    self.assertEqual(record.has_cmi, f"CMI_{suffix}" in ds.variables)
                    self.assertEqual(record.outlier_count, ds[f"outlier_pixel_count_{suffix}"][...].item())
                    kind, label = (
                        ("reflectance_factor", "reflectance")
                        if band <= 6
                        else ("brightness_temperature", "brightness_temp")
                    )
                    for metric in ("min", "max", "mean", "std_dev"):
                        var = ds[f"{metric}_{kind}_{suffix}"]
                        self.assertNotIn("scale_factor", var.ncattrs())
                        self.assertNotIn("add_offset", var.ncattrs())
                        self.assertNotEqual(var[...].item(), var._FillValue)
                        self.assertEqual(record[f"{metric}_{label}"], var[...].item())

    def test_optional_count_and_conflicting_revision(self):
        original = self.paths[3]
        copy = self.root / original.name
        shutil.copyfile(original, copy)
        with netCDF4.Dataset(copy, mode="r+") as ds:
            ds["outlier_pixel_count_C15"][...] = np.ma.masked
            ds["percent_uncorrectable_GRB_errors"][...] = np.float32(0.25)
        catalog = Catalog().scan_files([copy, original], hash_sources=True)
        catalog.to_csv(self.root)
        loaded = Catalog.from_csv(self.root)
        self.assertEqual(loaded.observations.observation_id.nunique(), 1)
        self.assertEqual(loaded.observations.source_sha256.nunique(), 2)
        self.assertEqual(len(loaded.band_statistics), 32)
        modified = loaded.observations.set_index("file_path").loc[str(copy)]
        self.assertIn("Missing outlier count for C15", modified.inspection_issues)
        counts = loaded.band_statistics.query("band == 15").set_index("source_sha256").outlier_count
        self.assertTrue(pd.isna(counts[modified.source_sha256]))
        quality = loaded.data_quality.set_index("source_sha256").grb_errors_percent
        self.assertEqual(quality[modified.source_sha256], 0.25)
        self.assertEqual(quality[self.inventory[original]["file_sha256"]], 0)
        # Conflicting revisions must survive inventory inspection for review.
        candidates = Catalog.from_inventory({"changed": copy, "pinned": original})
        self.assertEqual(candidates.sources.source_sha256.nunique(), 2)
        self.assertEqual(len(candidates.band_statistics), 32)

    def test_legacy_and_preflight(self):
        first = Catalog().scan_files(self.paths[:1])
        more = Catalog().scan_files(self.paths[1:2])
        first.to_csv(self.root)
        more.append_to_csv(str(self.root))
        self.assertEqual(Catalog.from_csv(self.root).get_valid_files(), list(map(str, self.paths[:2])))

        # Force a mismatch in the last metric table. Earlier files must stay byte-identical.
        path = self.root / "global_data_quality.csv"
        first.data_quality.drop(columns=KEY).to_csv(path, index=False)
        before = {p: p.read_bytes() for p in self.root.iterdir()}
        for write in (more.append_to_csv, more.to_csv):
            with self.assertRaisesRegex(ValueError, "legacy"):
                write(self.root)
            self.assertEqual(before, {p: p.read_bytes() for p in self.root.iterdir()})
        with self.assertRaisesRegex(ValueError, "revision"):
            Catalog.from_csv(self.root)

        # Read the original layout, in which no key was recorded for quality.
        first.observations.drop(
            columns=["source_sha256", "time_bounds_start", "time_bounds_end", "inspection_issues"]
        ).to_csv(self.root / "observations.csv", index=False)
        first.band_statistics.drop(columns=["source_sha256", "dataset_name"]).to_csv(
            self.root / "band_statistics.csv", index=False
        )
        legacy = Catalog.from_csv(self.root)
        self.assertEqual(legacy.get_valid_files(), [str(self.paths[0])])
        self.assertNotIn("observation_id", legacy.data_quality)
        with self.assertRaisesRegex(ValueError, "legacy"):
            legacy.scan_files(self.paths[1:2])

    def test_unknown_metric_revision(self):
        first = Catalog().scan_files(self.paths[:1])
        first.to_csv(self.root)
        other = Catalog().scan_files(self.paths[1:2])
        other.data_quality.to_csv(self.root / "global_data_quality.csv", index=False)
        with self.assertRaisesRegex(ValueError, "unknown source revision"):
            Catalog.from_csv(self.root)
