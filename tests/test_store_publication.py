"""Portable publication checks. The opt-in transfer uses the full six-source local trial."""

import json
import os
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import numpy as np
from zarr.abc.store import RangeByteRequest
from zarr.core.buffer import default_buffer_prototype
from zarr.core.sync import sync
from zarr.storage import FsspecStore, MemoryStore, StorePath

from goesdatabuilder import copy_generation, open_goes, open_published_groups, select_geographic
from goesdatabuilder.abi_netcdf import NATIVE_FIELDS
from goesdatabuilder.zarr_store.copy_generation import _transfer
from tests.reference import DAYLIGHT, verified_inventory
from tests.test_queries import PAIR, POINT


class StoreBoundaries(unittest.TestCase):
    def test_unsealed_and_occupied_prefix(self):
        store = MemoryStore()
        with self.assertRaisesRegex(TypeError, "configured Zarr Store"):
            open_goes("s3://unconfigured/example", orbital_slot="GOES-East")
        sync((StorePath(store) / "pending").set(default_buffer_prototype().buffer.from_bytes(b"pending")))
        with self.assertRaises(FileExistsError):
            copy_generation("unused", store)
        with self.assertRaisesRegex(ValueError, "writable"):
            copy_generation("unused", store.with_read_only(True))
        with self.assertRaisesRegex(ValueError, "sealed generation"):
            open_goes(store, orbital_slot="GOES-East")

    def test_failed_readback_cannot_seal(self):
        prefix = StorePath(MemoryStore(), "failed")
        with patch.object(prefix.store, "get", return_value=None):
            with self.assertRaises(ExceptionGroup) as caught:
                sync(_transfer(Path(__file__).parent, prefix, iter([Path(__file__).name]), b"unused"))
        self.assertIn("readback differs", str(caught.exception.exceptions[0]))
        self.assertFalse(sync((prefix / "verified.json").exists()))

    def test_ambiguous_data_write(self):
        prefix = StorePath(MemoryStore(), "ambiguous")
        put = prefix.store.set

        async def lost_reply(key, value):
            await put(key, value)
            raise TimeoutError("lost write response")

        with patch.object(prefix.store, "set", lost_reply):
            with self.assertRaises(ExceptionGroup) as caught:
                sync(_transfer(Path(__file__).parent, prefix, iter([Path(__file__).name]), b"unused"))
        self.assertIsInstance(caught.exception.exceptions[0], TimeoutError)
        self.assertTrue(sync((prefix / Path(__file__).name).exists()))
        with self.assertRaisesRegex(ValueError, "sealed generation"):
            open_goes(prefix, orbital_slot="GOES-East")
        with self.assertRaises(FileExistsError):
            copy_generation("unused", prefix)


@unittest.skipUnless(
    os.getenv("GOES_TEST_ROOT") and os.getenv("GOES_TEST_DATA"), "Requires an indexed six-scan publication"
)
class StorePublication(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.root = Path(os.environ["GOES_TEST_ROOT"])
        cls.ref = next(row for row in verified_inventory().values() if row["case_id"] == DAYLIGHT)
        cls.dest = cls.root / "generations" / json.loads((cls.root / "CURRENT.json").read_bytes())["generation"]
        cls.store = FsspecStore.from_url(f"memory://goes-{uuid4().hex}")
        cls.addClassCleanup(cls.store.close)
        cls.prefix = copy_generation(cls.root, StorePath(cls.store, "new"))
        cls.reader = cls.store.with_read_only(True)
        cls.addClassCleanup(cls.reader.close)
        cls.view = StorePath(cls.reader, "new")
        print("Transferred the sealed generation", flush=True)

    def test_complete_copy(self):
        async def keys():
            return {k async for k in self.store.list()}

        expected = {"new/" + p.relative_to(self.dest).as_posix() for p in self.dest.rglob("*") if p.is_file()}
        actual = sync(keys())
        self.assertEqual(len(actual), len(expected))
        self.assertTrue(actual == expected)
        self.assertNotIn("new/CURRENT.json", actual)
        print("Transferred objects", len(actual))
        with self.assertRaises(FileExistsError):
            copy_generation(self.root, self.prefix)
        with open_published_groups(self.view, chunks={}) as (loc, groups):
            self.assertEqual(loc.path, self.view.path)
            self.assertEqual(sorted(ds.sizes["time"] for ds in groups.values()), [1, 1, 4])

    def test_indexed_selection_and_delayed_damage(self):
        requests = []
        get = self.reader.get

        async def track(key, prototype, byte_range=None):
            requests.append((key, byte_range))
            return await get(key, prototype, byte_range)

        def science_chunks():
            # band_id_C13 and band_wavelength_C13 are metadata for the legacy type check.
            return [k for k, _ in requests if "/c/" in k and k.rpartition("/c/")[0].rsplit("/", 1)[-1] in NATIVE_FIELDS]

        hour = slice("2024-06-28T18", "2024-06-28T18")
        with (
            patch.object(self.reader, "get", track),
            patch.object(self.reader, "list_prefix", side_effect=AssertionError("prefix scan")),
            open_goes(self.view, orbital_slot="GOES-East", time=hour) as ds,
        ):
            self.assertEqual(ds.source_sha256.values.tolist(), [self.ref["file_sha256"]])
            self.assertEqual(science_chunks(), [])
            point = select_geographic(ds[PAIR], **POINT)
            result = point.compute()
            self.assertEqual(result.CMI_C13.item(), float(self.ref["CMI_C13_K"]))
            self.assertEqual(result.DQF_C13.item(), 0)
            parts = [r for k, r in requests if k.endswith("/index.bin")]
            self.assertTrue(parts and all(isinstance(r, RangeByteRequest) for r in parts))
            self.assertLess(sum(r.end - r.start for r in parts), (self.dest / "index.bin").stat().st_size)
            chunks = science_chunks()
            self.assertCountEqual([k.rpartition("/c/")[0].rsplit("/", 1)[-1] for k in chunks], PAIR)
            key = next(k for k in chunks if "/DQF_C13/" in k)
            original = sync(get(key, default_buffer_prototype()))
            try:
                for fault in ("missing", "changed"):
                    if fault == "missing":
                        sync(self.store.delete(key))
                    else:
                        sync(self.store.set(key, default_buffer_prototype().buffer.from_bytes(b"changed")))
                    with self.assertRaisesRegex(ValueError, "published object DQF_C13"):
                        point.DQF_C13.compute()
            finally:
                sync(self.store.set(key, original))
            np.testing.assert_array_equal(point.DQF_C13.compute(), result.DQF_C13)

    def test_unreadable_index_and_empty_time(self):
        gap = slice("2024-06-28T05", "2024-06-28T17")
        with open_goes(self.view, orbital_slot="GOES-East", time=gap) as empty:
            self.assertEqual(select_geographic(empty[PAIR], **POINT).compute().sizes["time"], 0)
        index = self.prefix / "index.bin"
        original = sync(index.get())
        try:
            sync(index.set(original[:-1]))
            with self.assertRaisesRegex(ValueError, "publication index"):
                open_goes(self.view, orbital_slot="GOES-East")
        finally:
            sync(index.set(original))
