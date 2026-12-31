"""Read published July benchmark outputs in a separate process, without writing to them."""

import argparse
import json
from contextlib import contextmanager
from pathlib import Path
from time import perf_counter

import netCDF4
import numpy as np
import pandas as pd
import xarray as xr

from goesdatabuilder import open_goes, select_geographic
from tests.profile_native import inputs
from tests.test_publication_index import imagery
from tests.test_queries import PAIR, POINT, index_reads, reads
from tests.verify_regions import ATL_BOX, check_atlantic


@contextmanager
def measure(stage, count):
    with reads() as requests, index_reads() as pages:
        start = perf_counter()
        yield
        seconds = perf_counter() - start
    chunks = imagery(requests)
    print(stage, round(seconds, 6), len(chunks), sum(p.stat().st_size for p in chunks), len(pages), sum(pages))
    assert len(chunks) == len(set(chunks)) == count


def check(root, sources, rows):
    published = json.loads((root / "CURRENT.json").read_bytes())
    dest = root / "generations" / published["generation"]
    decisions = json.loads((dest / "prepared.json").read_bytes())["decisions"]
    assert set(decisions) == {r["file_sha256"] for r in rows}
    selected = [r for r in rows if decisions[r["file_sha256"]]["status"] == "eligible"]
    digests = [r["file_sha256"] for r in selected]
    times = np.array([pd.Timestamp(r["observation_utc"]).asm8 for r in selected])
    n = len(selected)
    print("stage seconds science_chunks science_bytes index_reads index_bytes")
    with measure("open", 0):
        view = open_goes(root, orbital_slot="GOES-East")
    with view:
        with measure("point", 2 * n):
            point = select_geographic(view[PAIR], **POINT).compute()
        assert point.source_sha256.values.tolist() == digests
        assert point.observation_id.values.tolist() == [r["observation_id"] for r in selected]
        np.testing.assert_array_equal(point.time.values, times)
        # All July controls share one verified calibration and no Toronto fill.
        assert len(set(point.group_id.values)) == 1
        path = sources[selected[0]["case_id"]]
        with netCDF4.Dataset(path) as original:
            var = original["CMI_C13"]
            packed = np.array([int(r["CMI_C13_raw"]) for r in selected], dtype=np.int16)
            assert np.all(packed != var._FillValue)
            kelvin = packed.view("u2").astype(np.float32) * var.scale_factor + var.add_offset
        assert np.all(np.abs(point.CMI_C13.values - kelvin) <= np.spacing(kelvin))
        np.testing.assert_array_equal(point.DQF_C13.values, [int(r["DQF_C13_raw"]) for r in selected])
        with measure("reductions", n):
            cmi = select_geographic(view[["CMI_C13"]], **POINT).CMI_C13
            summary = xr.Dataset({k: getattr(cmi, k)("time") for k in ("sum", "mean", "max", "argmax")}).compute()
        for name, result in summary.data_vars.items():
            reference = getattr(kelvin.astype(np.float64), name)()
            tolerance = 0 if name == "argmax" else np.spacing(kelvin).max() * (n if name == "sum" else 1)
            assert abs(result.item() - reference) <= tolerance
    # The pair at positions 127 and 128 crosses a real temporal index page.
    for name, i, j in (("exact", n // 2, n // 2), ("boundary", 127, 128), ("empty", 1, 0)):
        if j >= n:
            continue
        interval = (
            slice(times[i], times[j])
            if i <= j
            else slice(times[0] + np.timedelta64(1, "s"), times[1] - np.timedelta64(1, "s"))
        )
        with measure(name, 2 * (j - i + 1)), open_goes(root, orbital_slot="GOES-East", time=interval) as ds:
            sample = select_geographic(ds[PAIR], **POINT).compute()
            assert sample.source_sha256.values.tolist() == digests[i : j + 1]
    north, west, south, east = ATL_BOX
    with open_goes(root, orbital_slot="GOES-East", time=slice(times[0], times[0])) as one:
        with measure("atlantic_select", 0):
            box = select_geographic(one[PAIR], latitude=(south, north), longitude=(west, east))
        with measure("atlantic_compute", 80):
            result = box.compute()
        with netCDF4.Dataset(path) as source:
            check_atlantic(source, result)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("The offline comparisons require assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--cache", type=Path, required=True)
    parser.add_argument("--hours", type=int, choices=(24, 168, 176), required=True)
    args = parser.parse_args()
    check(args.root, *inputs(args.manifest, args.cache, args.hours))
