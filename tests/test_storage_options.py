"""Real selected-band recovery, representation, Store and retrieval controls."""

import importlib.util
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import patch

import numpy as np
import xarray as xr
import zarr

from goesdatabuilder import (
    GOESMetadataCatalog,
    build_time_series,
    load_recipe,
    open_goes,
    open_prepared_groups,
    plan_time_series,
    select_geographic,
)
from goesdatabuilder.__main__ import main
from goesdatabuilder.zarr_store import build_time_series as writer
from goesdatabuilder.zarr_store.encoding import check_shards, normalize_encoding, options
from tests.reference import DAYLIGHT, EVIDENCE, records, verified_source, verify_records
from tests.test_publication_index import imagery
from tests.test_queries import PAIR, POINT, reads


class Options(unittest.TestCase):
    def test_encoded_payload_counts_zero_flags_without_metadata(self):
        verify_records()
        rows = [row for row in records(EVIDENCE / "native-windows.csv") if row["case_id"] == DAYLIGHT]
        encoding = normalize_encoding({"chunks": [1, 5, 7], "compressors": []})
        for name, dtype in (("CMI_C13_raw", "int16"), ("DQF_C13_raw", "int8")):
            raw = np.array([int(row[name]) for row in rows], dtype=dtype).reshape(5, 7)
            if name.startswith("DQF"):
                self.assertFalse(raw.any())
            objects = {}
            with zarr.storage.MemoryStore(objects) as store:
                array = zarr.create_array(
                    store=store,
                    shape=(1, *raw.shape),
                    dtype=raw.dtype,
                    fill_value=0,
                    config={"write_empty_chunks": True},
                    **options(encoding),
                )
                array[0] = raw
                np.testing.assert_array_equal(array[0], raw)
                self.assertEqual([len(v) for k, v in objects.items() if k.startswith("c/")], [raw.nbytes])

    def test_invalid(self):
        for bands in ([], [0], [17], [True], [13, 13], "C13", [1.5]):
            with self.subTest(bands=bands), self.assertRaisesRegex(ValueError, "integer bands"):
                plan_time_series({}, bands=bands)
        for value in (
            {"chunks": [2, 452, 452]},
            {"shards": [2, 904, 904]},
            {"shards": [1, 500, 904]},
            {"chunks": [1, False, 452]},
            {"filters": [{"name": "quantize"}]},
            {"serializer": {"name": "bytes", "endian": None}},
            {"compressors": [{"name": "invalid"}]},
            {"compressors": [{"name": "zstd", "level": True}]},
            {"dtype": "float16"},
        ):
            with self.subTest(value=value), self.assertRaises(ValueError):
                normalize_encoding(value)

    def test_missing_inner_chunk(self):
        # Exercise the storage invariant with a small integer array. A zero
        # chunk absent from a present shard is indistinguishable by values.
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "array"
            values = np.zeros((1, 3, 5), dtype="int8")
            values[0, 0, 0] = 1
            values[0, 0, 4] = 1
            for write_empty in (False, True):
                array = zarr.create_array(
                    store=path,
                    shape=values.shape,
                    dtype=values.dtype,
                    chunks=(1, 2, 2),
                    shards=(1, 4, 4),
                    fill_value=0,
                    overwrite=True,
                    config={"write_empty_chunks": write_empty},
                )
                array[:] = values
                np.testing.assert_array_equal(array[:], values)
                if write_empty:
                    check_shards(path / "c" / "0", array)
                else:
                    with self.assertRaisesRegex(ValueError, "Missing inner chunk"):
                        check_shards(path / "c" / "0", array)

    def test_uncompressed_and_checksum(self):
        for compressors in ([], [{"name": "gzip", "level": 3}, {"name": "crc32c"}]):
            array = zarr.create_array(
                store={},
                shape=(1, 2, 2),
                dtype="int16",
                **options(normalize_encoding(dict(chunks=[1, 2, 2], compressors=compressors))),
            )
            codes = np.array([[[-1, 0], [1, 32767]]], dtype="int16")
            array[:] = codes
            np.testing.assert_array_equal(array[:], codes)

    @unittest.skipUnless(importlib.util.find_spec("yaml"), "Requires YAML")
    def test_invalid_recipe(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "recipe.yaml"
            for line in (
                "build_bands: [1,13]\nread_bands: [15]",
                "build_bands: null",
                "backend: ''",
                "encoding: {chunks: [1,452,452], chunks: [1,904,904]}",
                "encoding: {filters: [!!python/name:os.system '']}",
            ):
                path.write_text("root: root\ngeneration: one\nsources: scans\n" + line)
                with self.subTest(line=line), self.assertRaises(ValueError):
                    load_recipe(path)


@unittest.skipUnless(
    os.getenv("GOES_TEST_SOURCE") and importlib.util.find_spec("yaml"), "Requires daylight source and YAML"
)
class SelectedBuild(unittest.TestCase):
    def test_recovery_publication_and_transfer(self):
        source, ref = verified_source()
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            path = base / "selected.yaml"
            path.write_text(f"""root: out
generation: selected
sources: {{day: {source}, gap: null}}
build_bands: [15, 1, 13]
read_bands: [13]
backend: lab
encoding:
  chunks: [1, 452, 452]
  shards: [1, 904, 904]
  filters: [{{name: transpose, order: [0, 2, 1]}}]
  serializer: {{name: bytes, endian: big}}
  compressors: [{{name: blosc, cname: zstd, clevel: 3, shuffle: bitshuffle}}]
""")
            recipe = load_recipe(path)
            dest = recipe.root / "generations" / recipe.generation
            sources = recipe.inventory()
            # Stop after the first real field. No receipt may survive.
            write = writer._write_field

            def interrupt(*args):
                write(*args)
                raise RuntimeError("injected interruption")

            with (
                patch.object(writer, "_write_field", interrupt),
                self.assertRaisesRegex(RuntimeError, "injected interruption"),
            ):
                main(["build", str(path)])
            self.assertFalse(list((dest / "complete").iterdir()))
            for changes in (dict(bands=[1], encoding=recipe.encoding), dict(bands=recipe.build_bands, encoding={})):
                with self.assertRaisesRegex(ValueError, "frozen plan"):
                    build_time_series(sources, dest, **changes)
            with redirect_stdout(StringIO()), patch.object(writer, "_write_field", wraps=write) as writes:
                main(["build", str(path)])
                self.assertEqual(writes.call_count, 6)
                main(["build", str(path)])
                self.assertEqual(writes.call_count, 6)
            manifest = json.loads((dest / "manifest.json").read_bytes())
            plan = manifest["plan"]
            self.assertEqual(plan["bands"], [1, 13, 15])
            self.assertEqual(plan["encoding"], recipe.encoding)
            self.assertEqual(json.loads((dest / "prepared.json").read_bytes())["preparation"]["bands"], [1, 13, 15])
            catalog = GOESMetadataCatalog.from_csv(dest / "catalog" / ref["file_sha256"])
            self.assertEqual(catalog.band_statistics.band.tolist(), [1, 13, 15])
            self.assertEqual(catalog.full_disk_selection(plan).status.tolist(), ["eligible"])
            # Deliberately change in-memory counts only.
            for band, expected in [(1, "eligible"), (13, "excluded")]:
                table = catalog._band_statistics
                row = table.band == band
                table.loc[row, "joint_observed_count"] = 0
                table.loc[row, "cmi_missing_count"] = 5424**2
                self.assertEqual(catalog.full_disk_selection(plan).status.tolist(), [expected])
            # The same broader audit can decide a different, reflective-only build.
            self.assertEqual(catalog.full_disk_selection(plan | {"bands": [1]}).status.tolist(), ["eligible"])
            with open_prepared_groups(dest, bands=[15], decode_cf=False) as groups:
                ds = next(iter(groups.values()))
                self.assertEqual(set(ds).intersection(writer.NATIVE_FIELDS), {"CMI_C15", "DQF_C15"})
            with redirect_stdout(StringIO()):
                main(["publish", str(path)])
            with self.assertRaisesRegex(ValueError, "absent"):
                open_goes(recipe.root, orbital_slot="GOES-East", bands=[2])
            with self.assertRaisesRegex(ValueError, "generation"):
                open_goes(recipe.root, orbital_slot="GOES-East", expected_generation="stale")
            with open_goes(recipe.root, orbital_slot="GOES-East") as ds:
                self.assertEqual(set(ds), set(manifest["fields"]))
                expected = select_geographic(ds.drop_vars(set(ds.data_vars) - set(PAIR)), **POINT).compute()
                self.assertEqual(expected.CMI_C13.item(), float(ref["CMI_C13_K"]))
            with self.assertRaisesRegex(ValueError, "lab"):
                recipe.open(orbital_slot="GOES-East")
            with zarr.storage.MemoryStore() as backend:
                stores = {"lab": zarr.storage.StorePath(backend, "research/selected")}
                recipe.copy(stores=stores)
                with recipe.open(orbital_slot="GOES-East", stores=stores) as ds:
                    self.assertEqual(set(ds), set(PAIR))
                    xr.testing.assert_equal(select_geographic(ds, **POINT).compute(), expected)
            with reads() as requests, open_goes(recipe.root, orbital_slot="GOES-East", bands=[13]) as ds:
                point = select_geographic(ds, **POINT)
                self.assertFalse(imagery(requests))
                actual = point.compute()
                self.assertEqual(actual.DQF_C13.item(), 0)
                objects = imagery(requests)
                self.assertEqual(len(set(objects)), 2)
                self.assertEqual({p.parts[-5] for p in objects}, set(PAIR))
                objects[0].write_bytes(b"damaged disposable shard")
                with self.assertRaisesRegex(ValueError, "changed published object"):
                    point.compute()
