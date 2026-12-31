"""One real native candidate, aliases, controlled catalogue faults and replay."""

import hashlib
import json
import os
import shutil
import tempfile
import unittest
from collections import Counter
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd
import xarray as xr
from xarray.backends.netCDF4_ import NetCDF4ArrayWrapper
from zarr.core.sync import sync
from zarr.storage import MemoryStore

from goesdatabuilder import (
    GOESMetadataCatalog,
    build_time_series,
    copy_generation,
    open_abi_netcdf,
    open_goes,
    open_prepared_groups,
    open_published_groups,
    publish_generation,
)
from goesdatabuilder.zarr_store import build_time_series as series_writer
from goesdatabuilder.zarr_store.open_time_series import _decode_group
from tests.reference import DAYLIGHT, verified_source
from tests.verify_prepared import expected_membership, reference_counts


@contextmanager
def restored(path):
    """Restore the private trial file after each deliberate fault."""
    saved = path.read_bytes()
    try:
        yield
    finally:
        path.write_bytes(saved)


@unittest.skipUnless(
    os.name == "posix" and os.environ.get("M01_SOURCE"), "Requires the pinned daylight source on POSIX"
)
class Prepared(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        source, row = verified_source()
        cls.digest = row["file_sha256"]
        cls.source = source
        cls.row = row
        scratch = tempfile.TemporaryDirectory()
        cls.addClassCleanup(scratch.cleanup)
        cls.publication = Path(scratch.name)
        cls.root = cls.publication / "generations" / "candidate"
        alias = source.parent / ".." / source.parent.name / source.name
        cls.inventory = {DAYLIGHT: source, "alias": alias, "gap": None}
        build_time_series(cls.inventory, cls.root)
        cls.index = cls.root / "prepared.json"
        assert not cls.index.exists()
        with unittest.TestCase().assertRaisesRegex(ValueError, "No prepared membership"):
            with open_prepared_groups(cls.root):
                raise AssertionError("unprepared collection opened")
        cls.plan = json.loads((cls.root / "manifest.json").read_text())["plan"]
        cls.group = cls.plan["slots"][cls.digest]["group"]
        with patch.object(series_writer, "_write_slot", side_effect=AssertionError("rewrote native data")):
            build_time_series(dict(reversed(cls.inventory.items())), cls.root, prepare=True, expected=cls.plan)

    def test_view_and_aliases(self):
        self.assertFalse((self.root / "index.bin").exists())
        self.assertEqual(self.plan["inventory"], {DAYLIGHT: self.digest, "alias": self.digest, "gap": None})
        self.assertEqual(self.plan["groups"], {self.group: [self.digest]})
        self.assertEqual(
            json.loads(self.index.read_text())["decisions"], {self.digest: {"status": "eligible", "reason": ""}}
        )
        with patch.object(series_writer, "open_abi_netcdf", side_effect=AssertionError("reopened original")):
            with open_prepared_groups(self.root, chunks={}) as groups:
                ds = groups[self.group]
                self.assertIsNotNone(ds.CMI_C13.chunks)
                self.assertEqual(ds.CMI_C13.dtype, np.float32)
                self.assertEqual(ds.CMI_C13[0, 638, 2545].compute().item(), float(self.row["CMI_C13_K"]))
                self.assertEqual(ds.source_sha256.values.tolist(), [self.digest])
                self.assertEqual(ds.CMI_C13.shape, (1, 5424, 5424))
                self.assertEqual(ds.DQF_C15[0, 681, 4502].values.item(), 3)
                self.assertTrue(pd.isna(ds.CMI_C15[0, 681, 4502].values.item()))

    def test_typed_packing_and_legacy_identity(self):
        # The same numeric scale and offset can originate in float32 or float64.
        with open_abi_netcdf(self.source) as source, open_prepared_groups(self.root, decode_cf=False) as groups:
            raw = groups[self.group]
            self.assertEqual(raw.CMI_C13.dtype, np.int16)
            keys = ("scale_factor", "add_offset")
            types = raw.attrs["packing_dtypes"]
            self.assertEqual(len(types), 16)
            for name, declarations in types.items():
                self.assertEqual(declarations, {k: source[name].attrs[k].dtype.str for k in keys})
            for k in keys:
                source.CMI_C13.attrs[k] = np.float64(source.CMI_C13.attrs[k])
            original = xr.decode_cf(source)
            _, different = series_writer._compatibility(source, original)
            expected = original.CMI_C13[638, 2545].item()
            self.assertNotEqual(different, self.group)
            self.assertNotEqual(expected, float(self.row["CMI_C13_K"]))
            with patch.dict(types["CMI_C13"], dict.fromkeys(keys, "<f8")):
                typed = _decode_group(raw)
                self.assertEqual(typed.CMI_C13.dtype, np.float64)
                self.assertEqual(typed.CMI_C14.dtype, np.float32)
                self.assertEqual(typed.CMI_C13[0, 638, 2545].item(), expected)
            with patch.dict(types["CMI_C13"], {"scale_factor": "<i2"}):
                with self.assertRaisesRegex(ValueError, "Packing type"):
                    _decode_group(raw)
            del raw.attrs["packing_dtypes"]
            self.assertEqual(_decode_group(raw).CMI_C13.dtype, np.float32)
            raw.attrs["group_id"] = different
            fallback = _decode_group(raw)
            self.assertEqual(fallback.CMI_C13.dtype, np.float64)
            self.assertEqual(fallback.CMI_C13[0, 638, 2545].item(), expected)

    def test_single_header_read(self):
        reads = Counter()
        original = NetCDF4ArrayWrapper._getitem

        def record(wrapper, key):
            reads[wrapper.variable_name] += 1
            return original(wrapper, key)

        headers = {}
        with (
            patch.object(NetCDF4ArrayWrapper, "_getitem", record),
            patch.object(hashlib, "file_digest", wraps=hashlib.file_digest) as hashed,
        ):
            series_writer._plan({"a": self.source, "b": self.source}, None, headers)
        self.assertEqual(hashed.call_count, 1)
        self.assertFalse(set(reads).intersection(series_writer.NATIVE_FIELDS))
        self.assertEqual(set(reads.values()), {1})
        self.assertEqual(len(headers), 1)
        for sources in (self.inventory, dict(reversed(self.inventory.items()))):
            series_writer._plan(sources, self.plan, headers)
            self.assertEqual(headers[self.digest].path, self.source)

    def test_decisions_and_receipts(self):
        receipt = self.root / "complete" / f"{self.digest}.json"
        with restored(receipt):
            receipt.unlink()
            with self.assertRaisesRegex(ValueError, "Incomplete native"):
                with open_prepared_groups(self.root):
                    self.fail("opened an incomplete slot")
        with restored(self.index):
            edited = json.loads(self.index.read_text())
            edited["decisions"][self.digest] = {"status": "excluded", "reason": "No joint support for C07"}
            self.index.write_text(json.dumps(edited))
            with self.assertRaisesRegex(ValueError, "membership or its evidence"):
                with open_prepared_groups(self.root):
                    self.fail("accepted an altered decision")
            with patch.object(series_writer, "_write_slot", side_effect=AssertionError("rewrote native data")):
                with self.assertRaisesRegex(ValueError, "membership or its evidence"):
                    build_time_series(self.inventory, self.root, prepare=True)
        with restored(self.index):
            self.index.rename(self.root / "prepared.partial")
            with self.assertRaisesRegex(ValueError, "No prepared membership"):
                with open_prepared_groups(self.root):
                    self.fail("opened a partial index")
            with patch.object(series_writer, "_write_slot", side_effect=AssertionError("rewrote native data")):
                build_time_series(self.inventory, self.root, prepare=True)
            self.assertFalse((self.root / "prepared.partial").exists())

    def test_catalogue_faults(self):
        directory = self.root / "catalog" / self.digest
        path = directory / "band_statistics.csv"
        originals = {self.source: self.row}
        expected = expected_membership(originals, reference_counts(originals, "original"))
        manifest, receipts, _ = series_writer._preflight(self.root, self.plan)
        with restored(path):
            bands = GOESMetadataCatalog.from_csv(directory).band_statistics
            bands.loc[bands.band == 7, "joint_observed_count"] = pd.NA
            bands.to_csv(path, index=False)
            with self.assertRaisesRegex(ValueError, "Unresolved.*C07"):
                series_writer._membership(self.root, manifest, receipts)
            # A plausible false exclusion passes the mathematical marginal
            # bounds. The independent original counts expose it.
            bands.loc[bands.band == 7, ["joint_observed_count", "cmi_missing_count"]] = [0, 5424**2]
            bands.to_csv(path, index=False)
            false = series_writer._membership(self.root, manifest, receipts)["decisions"]
            self.assertEqual(false[self.digest], {"status": "excluded", "reason": "No joint support for C07"})
            self.assertNotEqual(false, expected)
            with self.assertRaisesRegex(ValueError, "completion evidence"):
                with open_prepared_groups(self.root):
                    self.fail("opened a changed catalogue")
            # Even an internally consistent false exclusion must not be
            # advertised. Recompute the commitments in this private fixture.
            marker = self.root / "complete" / f"{self.digest}.json"
            with restored(marker), restored(self.index):
                receipts[self.digest]["catalog"] = series_writer._seal_tree(directory)
                series_writer._write_json(marker, receipts[self.digest])
                series_writer._write_json(self.index, series_writer._membership(self.root, manifest, receipts))
                with open_prepared_groups(self.root) as groups:
                    self.assertEqual(groups[self.group].sizes["time"], 0)
                with self.assertRaisesRegex(ValueError, "catalogue differs"):
                    publish_generation(self.publication, "candidate", sources=self.inventory)
                self.assertFalse((self.root / "index.bin").exists())
                self.assertFalse((self.root / "verified.json").exists())
                self.assertFalse((self.publication / "CURRENT.json").exists())

    def test_catalogue_count_drift(self):
        directory = self.root / "catalog" / self.digest
        path = directory / "band_statistics.csv"
        reference = GOESMetadataCatalog.from_csv(directory)
        bands = reference.band_statistics
        with restored(path):
            # Reduce support by one without changing eligibility or violating
            # the marginal bounds. Selection alone cannot detect this fault.
            bands.loc[bands.band == 7, "joint_observed_count"] -= 1
            bands.to_csv(path, index=False)
            changed = GOESMetadataCatalog.from_csv(directory)
            self.assertEqual(changed.full_disk_selection(self.plan).iloc[0].status, "eligible")
            with self.assertRaisesRegex(ValueError, "band_statistics.joint_observed_count"):
                series_writer._check_catalog(directory, reference)

    def test_publication_boundary(self):
        pointer = self.publication / "CURRENT.json"
        self.addCleanup(pointer.unlink, missing_ok=True)
        with self.assertRaisesRegex(ValueError, "No published"):
            with open_published_groups(self.publication):
                self.fail("discovered an unpublished generation")
        for name in ("..", "candidate/..", "/tmp", "linked"):
            if name == "linked":
                link = self.root.with_name(name)
                link.symlink_to(self.root)
                self.addCleanup(link.unlink)
            with self.assertRaises(ValueError):
                publish_generation(self.publication, name, sources=self.inventory)
        with series_writer._coordinator(self.publication):
            with self.assertRaises(BlockingIOError):
                publish_generation(self.publication, "candidate", sources=self.inventory)
        pointer.write_text(json.dumps({"generation": "candidate"}))
        with self.assertRaisesRegex(ValueError, "verification record"):
            with open_published_groups(self.publication):
                self.fail("opened an unverified generation")

    def test_publish_index_after_verification(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            dest = root / "generations" / "trial"
            shutil.copytree(self.root, dest)
            self.assertEqual(publish_generation(root, "trial", sources=self.inventory), dest)
            self.assertTrue((dest / "index.bin").is_file())
            self.assertEqual((root / "CURRENT.json").read_bytes(), (dest / "verified.json").read_bytes())
            with open_published_groups(root) as (pinned, groups):
                self.assertEqual(pinned, dest)
                self.assertEqual(groups[self.group].source_sha256.values.tolist(), [self.digest])
                self.assertEqual(groups[self.group].CMI_C13.dtype, np.float32)
            with MemoryStore() as store:
                with restored(dest / "index.bin"):
                    with (dest / "index.bin").open("r+b") as index:
                        damaged = bytes([index.read(1)[0] ^ 1])
                        index.seek(0)
                        index.write(damaged)
                    with self.assertRaisesRegex(ValueError, "index differs"):
                        copy_generation(root, store)
                    self.assertTrue(sync(store.is_empty("")))
                self.assertIs(copy_generation(root, store).store, store)
                with (
                    patch("goesdatabuilder.zarr_store.open_time_series._compatibility", side_effect=AssertionError),
                    open_goes(store, orbital_slot="GOES-East") as ds,
                ):
                    self.assertEqual(ds.source_sha256.values.tolist(), [self.digest])
                    self.assertEqual(ds.CMI_C13[0, 638, 2545].compute().item(), float(self.row["CMI_C13_K"]))
                    self.assertEqual(ds.DQF_C13[0, 638, 2545].compute().item(), 0)
