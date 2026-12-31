"""Check native group planning and round-trip the two older scans in disposable stores."""

import json
import os
import shutil
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import netCDF4
import numpy as np
import xarray as xr

from goesdatabuilder import (
    GOESMetadataCatalog,
    build_time_series,
    inspect_packed_scan,
    open_abi_netcdf,
    open_goes,
    plan_time_series,
    publish_generation,
    read_native_point,
    write_native_scan,
)
from goesdatabuilder.abi_netcdf import _validate_source
from goesdatabuilder.zarr_store.build_time_series import _check_plan, _check_written_chunks, _compatibility
from tests.reference import EVIDENCE, records, verified_inventory


class PendingChunkKeys(unittest.TestCase):
    def test_invalid_sources_before_io(self):
        for inputs in ("one.nc", [None], ["one.nc", ""], ["s3://bucket/key"], {" ": None}, {1: "one.nc"}, []):
            with self.subTest(inputs=inputs), self.assertRaises(ValueError):
                plan_time_series(inputs)

    def test_interrupted_replacement(self):
        with tempfile.TemporaryDirectory() as work:
            dest = Path(work) / "candidate"
            keys = dest / "groups/grid.zarr/CMI_C01/c/0"
            row = keys / "0"
            row.mkdir(parents=True)
            fragment = row / ("0." + "a" * 32 + ".partial")
            fragment.write_bytes(b"unfinished")
            with self.assertRaisesRegex(ValueError, "Missing chunk"):
                _check_written_chunks(keys, 1, 1)
            (row / "0").write_bytes(b"rewritten")
            unknown = row / "other.partial"
            unknown.touch()
            with self.assertRaisesRegex(ValueError, "Unexpected object"):
                _check_written_chunks(keys, 1, 1)
            self.assertTrue(fragment.exists() and unknown.exists())
            unknown.unlink()
            _check_written_chunks(keys, 1, 1)
            self.assertEqual(list(row.iterdir()), [row / "0"])
            (saved,) = Path(work).glob(".interrupted-*")
            self.assertEqual((saved / fragment.relative_to(dest)).read_bytes(), b"unfinished")


@unittest.skipUnless(os.environ.get("GOES_TEST_DATA"), "Blocked: provide all six verified originals via GOES_TEST_DATA")
class TimeSeriesPlan(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sources = verified_inventory()
        cls.inventory = {row["case_id"]: path for path, row in cls.sources.items()}

    def test_compatibility(self):
        reference = {r["case_id"]: r for r in records(EVIDENCE / "netcdf-audit.csv")}
        flags = {
            (r["storage_group"], r["field"]): r
            for r in records(EVIDENCE / "field-definitions.csv")
            if r["field"].startswith("DQF_C")
        }
        measured = {}
        for case, path in self.inventory.items():
            with open_abi_netcdf(path) as raw:
                measured[case] = _compatibility(raw, xr.decode_cf(raw))
                if case.startswith("G16-2017"):
                    self.assertEqual(raw.CMI_C01[641, 3094].item(), 0)
                    self.assertEqual(raw.DQF_C01[641, 3094].item(), 2)
                for band in range(1, 17):
                    name = f"DQF_C{band:02d}"
                    actual = raw[name].attrs
                    expected = flags[reference[case]["storage_group"], name]
                    np.testing.assert_array_equal(
                        actual["flag_values"], np.fromstring(expected["flag_values"], sep=" ")
                    )
                    self.assertEqual(actual["flag_meanings"], expected["flag_meanings"])
        for a in measured:
            for b in measured:
                for i, key in enumerate(("grid_group", "storage_group")):
                    self.assertEqual(
                        measured[a][i] == measured[b][i], reference[a][key] == reference[b][key], (a, b, key)
                    )

    def test_stable_slots(self):
        inventory = dict(self.inventory, duplicate=self.inventory["G16-20240628-18"], absent=None)
        plan = plan_time_series(inventory)
        frozen = json.loads(json.dumps(plan, sort_keys=True))
        self.assertEqual(plan, plan_time_series(dict(reversed(inventory.items())), expected=frozen))
        self.assertIsNone(plan["inventory"]["absent"])
        self.assertEqual(plan["inventory"]["duplicate"], plan["inventory"]["G16-20240628-18"])
        self.assertEqual(set(plan["slots"]), {r["file_sha256"] for r in self.sources.values()})
        inverse = {}
        for path, r in self.sources.items():
            digest = plan["inventory"][r["case_id"]]
            slot = plan["slots"][digest]
            self.assertEqual(digest, r["file_sha256"])
            self.assertEqual(slot["observation_id"], r["observation_id"])
            self.assertEqual(slot["dataset_name"], path.name)
            self.assertEqual(slot["undeclared_extent_units"], ["x", "y"] if r["case_id"].startswith("G16-201") else [])
            self.assertNotIn((slot["group"], slot["slot"]), inverse)
            inverse[slot["group"], slot["slot"]] = digest
            self.assertEqual(plan["groups"][slot["group"]][slot["slot"]], digest)
        _check_plan(plan)
        # Change one address at a time. A reversed group is still wrong even
        # when every inverse entry has been changed to agree with it.
        members = next(items for items in plan["groups"].values() if len(items) == 4)
        slot = plan["slots"][members[1]]
        with patch.dict(slot, slot=0), self.assertRaisesRegex(ValueError, "inverse"):
            _check_plan(plan)
        with (
            patch.dict(slot, grid=plan["slots"][plan["inventory"]["G16-20170228-00"]]["grid"]),
            self.assertRaisesRegex(ValueError, "grid"),
        ):
            _check_plan(plan)
        with patch.dict(plan["inventory"], absent="0" * 64), self.assertRaisesRegex(ValueError, "inventory"):
            _check_plan(plan)
        reordered = json.loads(json.dumps(plan))
        reversed_group = reordered["groups"][slot["group"]]
        reversed_group.reverse()
        for index, key in enumerate(reversed_group):
            reordered["slots"][key]["slot"] = index
        with self.assertRaisesRegex(ValueError, "order"):
            _check_plan(reordered)
        self.assertEqual(plan, frozen)
        self.assertEqual(len({s["grid"] for s in plan["slots"].values()}), 2)
        self.assertEqual(len({s["group"] for s in plan["slots"].values()}), 3)
        audit = {r["case_id"]: r["storage_group"] for r in records(EVIDENCE / "netcdf-audit.csv")}
        expected = {}
        for row in sorted(self.sources.values(), key=lambda r: r["observation_utc"]):
            expected.setdefault(audit[row["case_id"]], []).append(row["file_sha256"])
        self.assertCountEqual(plan["groups"].values(), expected.values())

    def test_two_instants_in_one_hour(self):
        # Controlled planner input only. Reverse the sort implied by the two
        # filenames and place both decoded instants in the same hour.
        early, late = (self.inventory[f"G16-20240628-{hour}"] for hour in ("18", "19"))
        shifts = {early.name: timedelta(minutes=20), late.name: timedelta(minutes=-50)}

        def shifted(*args, **kwargs):
            decoded, record = inspect_packed_scan(*args, **kwargs)
            attrs = record["global_attrs"]
            for key in ("time", "time_bounds_start", "time_bounds_end", "time_coverage_start", "time_coverage_end"):
                attrs[key] += shifts[attrs["dataset_name"]]
            return decoded, record

        with patch("goesdatabuilder.zarr_store.build_time_series.inspect_packed_scan", shifted):
            plan = plan_time_series([early, late])
        ordered = [self.sources[p]["file_sha256"] for p in (late, early)]
        self.assertEqual(list(plan["groups"].values()), [ordered])
        self.assertEqual([plan["slots"][key]["time"][11:16] for key in ordered], ["18:15", "18:25"])

    def test_path_list_build_resume_and_publication(self):
        early, late = (self.inventory[f"G16-20240628-{hour}"] for hour in ("18", "19"))
        files = [str(late), early, early]
        plan = plan_time_series(files, bands=[13])
        expected = [self.sources[p]["file_sha256"] for p in (early, late)]
        self.assertEqual(list(plan["groups"].values()), [expected])
        self.assertEqual(plan["inventory"], {str(p.absolute()): self.sources[p]["file_sha256"] for p in (early, late)})
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "generations" / "pair"
            build_time_series(files, dest, bands=[13], expected=plan)
            with patch("goesdatabuilder.zarr_store.build_time_series._write_slot", side_effect=AssertionError):
                build_time_series([early, late], dest, bands=[13], expected=plan, prepare=True)
            with self.assertRaisesRegex(ValueError, "frozen plan"):
                publish_generation(tmp, "pair", sources=[early], bands=[13])
            self.assertFalse((Path(tmp) / "CURRENT.json").exists())
            publish_generation(tmp, "pair", sources=[early, late], bands=[13])
            with open_goes(tmp, orbital_slot="GOES-East") as ds:
                self.assertEqual(ds.source_sha256.values.tolist(), expected)
                self.assertEqual(
                    ds.observation_id.values.tolist(), [self.sources[p]["observation_id"] for p in (early, late)]
                )
                self.assertTrue(ds.indexes["time"].is_monotonic_increasing)
                for i, path in enumerate((early, late)):
                    ref = self.sources[path]
                    self.assertEqual(ds.CMI_C13[i, 638, 2545].values.item(), float(ref["CMI_C13_K"]))
                    self.assertEqual(ds.DQF_C13[i, 638, 2545].values.item(), int(ref["DQF_C13_raw"]))

    def test_provider_aliases_and_known_gap(self):
        source = self.inventory["G16-20240628-18"]
        row = self.sources[source]
        s3 = f"s3://noaa-goes16/ABI-L2-MCMIPF/2024/180/18/{source.name}"
        with tempfile.TemporaryDirectory() as tmp:
            # Two locators for the same verified bytes, plus a separate alias path.
            alias = Path(tmp) / source.name
            alias.symlink_to(source.absolute())
            sources = {s3: alias, row["url"]: source, "local": source, "G16-20240908-23": None}
            catalog = GOESMetadataCatalog.from_inventory(sources)
            catalog.to_csv(tmp)
            loaded = GOESMetadataCatalog.from_csv(tmp)
            self.assertEqual(loaded.sources.to_dict("records"), catalog.sources.to_dict("records"))
            self.assertEqual(loaded.sources.label.tolist(), list(sources))
            self.assertEqual(loaded.sources.status.tolist(), ["inspected"] * 3 + ["gap"])
            self.assertEqual((len(loaded), len(loaded.band_statistics), len(loaded.data_quality)), (1, 16, 1))
            plan = plan_time_series(sources)
            self.assertEqual(plan["inventory"], {k: p and row["file_sha256"] for k, p in sources.items()})
            self.assertEqual(loaded.sources.source_sha256.tolist(), [row["file_sha256"]] * 3 + [""])
            self.assertEqual(list(plan["slots"]), [row["file_sha256"]])
            changed = {**sources, s3 + ".other": sources[s3]}
            del changed[s3]
            with self.assertRaisesRegex(ValueError, "frozen plan"):
                plan_time_series(changed, expected=plan)

    @unittest.skipUnless(os.name == "posix", "Local collection writes require POSIX")
    def test_resume_preflight(self):
        import fcntl

        from goesdatabuilder.zarr_store import build_time_series as series_writer

        source = self.inventory["G16-20240628-18"]
        inventory = {"daylight": source, "gap": None}
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "candidate"
            unrelated = Path(tmp) / "existing"
            unrelated.mkdir()
            with self.assertRaisesRegex(ValueError, "manifest"):
                build_time_series(inventory, unrelated)
            self.assertEqual(list(unrelated.iterdir()), [])
            with patch.object(series_writer, "_write_slot", side_effect=InterruptedError("after layout")):
                with self.assertRaisesRegex(InterruptedError, "after layout"):
                    build_time_series(inventory, dest)
            self.assertEqual(list((dest / "complete").iterdir()), [])
            manifest = (dest / "manifest.json").read_bytes()
            plan = json.loads(manifest)["plan"]
            group = dest / "groups" / (next(iter(plan["groups"])) + ".zarr")
            self.assertIsNone(plan["inventory"]["gap"])
            with patch.object(series_writer, "_write_slot", side_effect=AssertionError("started writing")):
                # One changed source with the same embedded ID and filename.
                copy = Path(tmp) / source.name
                shutil.copyfile(source, copy)
                with netCDF4.Dataset(copy, "r+") as ds:
                    ds["percent_uncorrectable_GRB_errors"][...] = np.float32(0.25)
                with self.assertRaisesRegex(ValueError, "frozen plan"):
                    build_time_series(dict(inventory, daylight=copy), dest)
                lock = os.open(dest, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    with self.assertRaises(BlockingIOError):
                        build_time_series(inventory, dest)
                finally:
                    os.close(lock)
                (group / "time" / "zarr.json").write_bytes(b"corrupt metadata")
                with self.assertRaisesRegex(ValueError, "layout"):
                    build_time_series(inventory, dest)
            self.assertEqual((dest / "manifest.json").read_bytes(), manifest)
            self.assertEqual(list((dest / "complete").iterdir()), [])

    def test_changed_evidence(self):
        source = self.inventory["G16-20240628-18"]
        with tempfile.TemporaryDirectory() as tmp:
            copy = Path(tmp) / source.name
            shutil.copyfile(source, copy)
            original = plan_time_series({"daylight": source})
            self.assertEqual(original, plan_time_series({"daylight": copy}, expected=original))
            with netCDF4.Dataset(copy, mode="r+") as ds:
                ds["percent_uncorrectable_GRB_errors"][...] = np.float32(0.25)
            with self.assertRaisesRegex(ValueError, "frozen plan"):
                plan_time_series({"daylight": copy}, expected=original)
            with self.assertRaisesRegex(ValueError, "Conflicting source revisions"):
                plan_time_series({"original": source, "changed": copy})

    def test_definition_and_grid_changes(self):
        with open_abi_netcdf(self.inventory["G16-20240628-18"]) as raw:
            ds = xr.decode_cf(raw)
            grid, group = _compatibility(raw, ds)
            raw.DQF_C01.attrs["percent_good_pixel_qf"] = np.float32(0.5)
            self.assertEqual(_compatibility(raw, ds), (grid, group))
            scale = raw.CMI_C13.attrs["scale_factor"]
            raw.CMI_C13.attrs["scale_factor"] = np.float64(scale)
            self.assertNotEqual(_compatibility(raw, ds)[1], group)
            raw.CMI_C13.attrs["scale_factor"] = scale
            raw.DQF_C01.attrs["flag_meanings"] = raw.DQF_C01.attrs["flag_meanings"].replace("good_pixel_qf", "changed")
            new_grid, new_group = _compatibility(raw, ds)
            self.assertEqual(new_grid, grid)
            self.assertNotEqual(new_group, group)
            shifted = ds.assign_coords(x=ds.x + np.float32(0.000056))
            shifted.x.attrs = ds.x.attrs
            self.assertNotEqual(_compatibility(raw, shifted)[0], grid)
            ds.x_image_bounds.attrs["units"] = "degrees"
            with self.assertRaisesRegex(ValueError, "radians"):
                _validate_source(raw, ds)

    def test_older_extent_without_units_still_requires_full_axis(self):
        with open_abi_netcdf(self.inventory["G16-20170228-00"]) as raw:
            ds = xr.decode_cf(raw)
            self.assertNotIn("units", ds.x_image_bounds.attrs)
            _validate_source(raw, ds)
            with self.assertRaisesRegex(ValueError, "full native x"):
                _validate_source(raw, ds.isel(x=slice(1, None)))
            # Preserve shape, endpoints and monotonicity while moving one centre.
            values = ds.x.values.copy()
            values[100] += np.float32(0.00001)
            shifted = ds.assign_coords(x=ds.x.copy(data=values))
            with self.assertRaisesRegex(ValueError, "full native x"):
                _validate_source(raw, shifted)
            ds.x.attrs.pop("units")
            with self.assertRaisesRegex(ValueError, "radians"):
                _validate_source(raw, ds)

    def test_older_native_scans(self):
        for case in ("G16-20170228-00", "G16-20180629-18"):
            source = self.inventory[case]
            row = self.sources[source]
            with self.subTest(case=case), tempfile.TemporaryDirectory() as tmp:
                dest = write_native_scan(
                    source,
                    Path(tmp) / "scan.zarr",
                    expected_sha256=row["file_sha256"],
                    expected_observation_id=row["observation_id"],
                )
                with (
                    netCDF4.Dataset(source) as original,
                    xr.open_zarr(dest, decode_cf=False, consolidated=False, chunks=None) as packed,
                    xr.open_zarr(dest, consolidated=False, chunks=None) as decoded,
                ):
                    original.set_auto_maskandscale(False)
                    self.assertEqual(packed.attrs["instrument_type"], original.instrument_type)
                    for axis in ("x", "y"):
                        extent = f"{axis}_image_bounds"
                        self.assertNotIn("units", original[extent].ncattrs())
                        self.assertNotIn("units", packed[extent].attrs)
                        np.testing.assert_array_equal(packed[extent].values, original[extent][:])
                        var = original[axis]
                        np.testing.assert_array_equal(decoded[axis].values, var[:] * var.scale_factor + var.add_offset)
                    i, j = int(row["row_0"]), int(row["column_0"])
                    for name in ("CMI_C01", "DQF_C01", "CMI_C13", "DQF_C13"):
                        self.assertEqual(packed[name][0, i, j].item(), int(row[name + "_raw"]))
                    point = read_native_point(
                        decoded, 1, latitude=float(row["query_lat_deg"]), longitude=float(row["query_lon_deg"])
                    )
                    self.assertEqual((point["row"], point["column"]), (i, j))
                    self.assertEqual(point["status"], "observed")
                    self.assertEqual(point["quality"], int(row["DQF_C01_raw"]))
                    if case == "G16-20170228-00":
                        self.assertEqual(point["value"], 0)
                        self.assertTrue(np.isnan(decoded.CMI_C01[0, 0, 0].item()))
