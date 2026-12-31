"""Publication index controls. Mutate only temporary files or returned buffers."""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import xarray as xr
import zarr.storage._local as local

from goesdatabuilder import open_goes, open_published_groups, select_geographic
from goesdatabuilder.abi_netcdf import NATIVE_FIELDS
from goesdatabuilder.zarr_store import publication_index as idx
from goesdatabuilder.zarr_store.open_time_series import _bounds
from tests.reference import DAYLIGHT, verified_inventory
from tests.test_queries import BOX, PAIR, POINT, index_reads, reads


class TimePages(unittest.TestCase):
    def test_closed_range_across_pages(self):
        # Address arithmetic only. These integer keys are not GOES measurements.
        count = idx._PAGE**2 + 9
        rows = [(i // 3, bytes(32), bytes(32), i, b"G16") for i in range(count)]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "index.bin"
            with path.open("wb") as stream:
                table = idx._table(stream, rows, temporal=True)
            with patch.object(idx, "_read", wraps=idx._read) as pages:
                key = idx._PAGE**2 // 3
                actual = list(idx.entries(path, table, key, key, temporal=True))
                self.assertEqual(actual, rows[key * 3 : key * 3 + 3])
                self.assertEqual(pages.call_count, 5)  # root, two branches, two leaves
            self.assertEqual(list(idx.entries(path, table, count, temporal=True)), [])
            with path.open("r+b") as stream:
                stream.write(b"X")
            self.assertEqual(list(idx.entries(path, table, key, key, temporal=True)), actual)
            with self.assertRaisesRegex(ValueError, "Damaged publication index"):
                list(idx.entries(path, table, 0, 1, temporal=True))

    def test_bounds(self):
        self.assertEqual(
            _bounds(slice("2024-06", "2024-06")),
            (
                np.datetime64("2024-06-01", "ns").astype(int),
                np.datetime64("2024-07-01", "ns").astype(int) - 1,
            ),
        )
        for invalid in (slice(None, None, -1), "2024", slice("NaT", None)):
            with self.assertRaises(ValueError):
                _bounds(invalid)


def imagery(requests):
    return [p for p, _, _ in requests if p.parts[-5] in NATIVE_FIELDS]


@unittest.skipUnless(
    os.getenv("GOES_TEST_ROOT") and os.getenv("GOES_TEST_DATA"), "Requires the six-scan indexed publication"
)
class IndexedPublication(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.root = Path(os.environ["GOES_TEST_ROOT"])
        cls.pointer = json.loads((cls.root / "CURRENT.json").read_bytes())
        cls.dest = cls.root / "generations" / cls.pointer["generation"]
        cls.files = {row["case_id"]: (path, row) for path, row in verified_inventory().items()}
        cls.path, cls.ref = cls.files[DAYLIGHT]
        with xr.open_dataset(cls.path, engine="netcdf4") as src:
            cls.instant = src.t.values[()]
            cls.flag = src.DQF_C01[401, 2151].item()
            assert cls.flag == 2 and src.DQF_C01[401, 1699].item() == 0

    def east(self, time):
        return open_goes(self.root, orbital_slot="GOES-East", time=time)

    def test_bounded_open_and_point(self):
        with (
            index_reads() as pages,
            patch("goesdatabuilder.zarr_store.open_time_series._preflight", side_effect=AssertionError("full audit")),
            reads() as requested,
            self.east(slice(self.instant, self.instant)) as ds,
        ):
            self.assertEqual(ds.time.values.tolist(), np.asarray([self.instant]).tolist())
            self.assertEqual(ds.source_sha256.values.tolist(), [self.ref["file_sha256"]])
            self.assertEqual(ds.platform_id.item(), "G16")
            self.assertEqual(ds.CMI_C13.data.numblocks, (1, 12, 12))
            self.assertEqual(imagery(requested), [])
            self.assertFalse(any("source_attributes" in p.parts and "c" in p.parts for p, _, _ in requested))
            group = ds.group_id.item() + ".zarr"
            self.assertTrue(all(group in path.parts for path, _, _ in requested))
            self.assertLess(sum(pages), (self.dest / "index.bin").stat().st_size)
            print(
                "bounded open Zarr requests/bytes and index pages/bytes",
                len(requested),
                sum(n for _, _, n in requested),
                len(pages),
                sum(pages),
            )
            pages.clear()
            requested.clear()
            result = select_geographic(ds, **POINT)[PAIR].compute()
            print(
                "point Zarr requests/bytes and index pages/bytes",
                len(requested),
                sum(n for _, _, n in requested),
                len(pages),
                sum(pages),
            )
            self.assertCountEqual(
                imagery(requested), [self.dest / "groups" / group / name / "c/1/1/5" for name in PAIR]
            )
            self.assertEqual(result.DQF_C13.item(), 0)
            self.assertAlmostEqual(result.CMI_C13.item(), float(self.ref["CMI_C13_K"]), places=4)

    def test_gap_and_reductions(self):
        gap = slice("2024-06-28T05", "2024-06-28T17:59")
        with self.east(slice("2024-06", "2024-06")) as day, self.east(gap) as empty:
            self.assertEqual(day.sizes["time"], 3)
            for view in (empty, day.sel(time=gap)):
                with reads() as requested:
                    for query in (POINT, BOX):
                        subset = select_geographic(view, **query)[PAIR].compute()
                        self.assertEqual(subset.sizes["time"], 0)
                    self.assertFalse(imagery(requested))
            with reads() as requested, index_reads() as pages:
                series = select_geographic(day, **POINT).CMI_C13
                result = xr.Dataset(
                    {name: getattr(series, name)("time") for name in ("sum", "mean", "max", "argmax")}
                ).compute()
            print(
                "four reductions, science chunks and index pages/bytes", len(imagery(requested)), len(pages), sum(pages)
            )
            expected = np.array([float(self.files[f"G16-20240628-{h}"][1]["CMI_C13_K"]) for h in ("04", "18", "19")])
            for name, value in result.data_vars.items():
                self.assertAlmostEqual(value.item(), getattr(expected, name)(), places=4)
            self.assertEqual(len(imagery(requested)), 3)

    def test_late_chunk_faults(self):
        get = local._get
        with self.east(slice("2024-06-28T18", "2024-06-28T18")) as ds:
            sample = ds.DQF_C01.isel(time=0, y=401, x=2151)
            self.assertEqual(sample.compute().item(), self.flag)

            def damaged(path, prototype, interval):
                if path.parts[-5:] == ("DQF_C01", "c", "1", "0", "4"):
                    if mode == "missing":
                        raise FileNotFoundError(path)
                    if mode == "neighbor":
                        return get(path.with_name("3"), prototype, interval)
                    return prototype.buffer.from_bytes(b"damaged bytes")
                return get(path, prototype, interval)

            for mode in ("missing", "neighbor", "changed"):
                with (
                    self.subTest(mode=mode),
                    patch.object(local, "_get", damaged),
                    self.assertRaisesRegex(ValueError, "published object DQF_C01"),
                ):
                    sample.compute()

    def test_noncontiguous_physical_slots(self):
        # Withhold the middle address in memory only. Keep the original
        # membership and storage untouched. Position 1 must now read slot 2.
        def omit_middle(*args, **kwargs):
            for row in idx.entries(*args, **kwargs):
                if row[1].hex() != self.ref["file_sha256"]:
                    yield row

        with (
            patch("goesdatabuilder.zarr_store.open_time_series.entries", omit_middle),
            self.east(slice("2024-06", "2024-06")) as view,
            reads() as requests,
        ):
            result = select_geographic(view, **POINT)[PAIR].compute()
            self.assertEqual(result.sizes["time"], 2)
            self.assertEqual(result.source_sha256.values[1], self.files["G16-20240628-19"][1]["file_sha256"])
            self.assertAlmostEqual(
                result.CMI_C13.values[1], float(self.files["G16-20240628-19"][1]["CMI_C13_K"]), places=4
            )
            self.assertCountEqual([p.parts[-3] for p in imagery(requests)], ["0", "0", "2", "2"])

    def test_packed_group_and_metadata_fault(self):
        with open_published_groups(self.root, decode_cf=False, chunks={}) as (dest, groups):
            self.assertEqual(dest, self.dest)
            group = next(ds for ds in groups.values() if ds.sizes["time"] == 4)
            self.assertEqual(group.DQF_C01[1, 401, 2151].compute().item(), self.flag)
        get = local._get

        def damaged(path, prototype, interval):
            if path.name == "zarr.json" and path.parent.suffix == ".zarr":
                raise FileNotFoundError(path)
            return get(path, prototype, interval)

        with patch.object(local, "_get", damaged), self.assertRaisesRegex(ValueError, "published object zarr.json"):
            self.east(slice("2024", "2024"))

    def test_root_damage(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            dest = root / "generations" / self.dest.name
            dest.mkdir(parents=True)
            for path in ("CURRENT.json", f"generations/{self.dest.name}/verified.json"):
                (root / path).write_bytes((self.root / path).read_bytes())
            (dest / "index.bin").write_bytes((self.dest / "index.bin").read_bytes()[:-1])
            with self.assertRaisesRegex(ValueError, "Damaged publication index"):
                open_goes(root, orbital_slot="GOES-East")

    def test_native_codecs(self):
        groups = list((self.dest / "groups").glob("*.zarr"))
        self.assertEqual(len(groups), 3)
        for group in groups:
            for name in NATIVE_FIELDS:
                header = json.loads((group / name / "zarr.json").read_bytes())
                self.assertEqual(header["chunk_grid"]["configuration"]["chunk_shape"], [1, 452, 452])
                serializer = {"name": "bytes"}
                if name.startswith("CMI"):
                    serializer["configuration"] = {"endian": "little"}
                self.assertEqual(
                    header["codecs"], [serializer, {"name": "zstd", "configuration": {"level": 0, "checksum": False}}]
                )
