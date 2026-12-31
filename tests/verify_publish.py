"""Long offline PUBLISH trial. Use only a new private root and the pinned six sources."""

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch

import netCDF4
import numpy as np

from goesdatabuilder import (
    GOESMetadataCatalog,
    build_time_series,
    open_published_groups,
    publish_generation,
)
from goesdatabuilder.zarr_store import build_time_series as series_writer
from goesdatabuilder.zarr_store import publish_generation as publication
from tests.reference import DAYLIGHT, verified_inventory
from tests.test_prepared import restored
from tests.verify_prepared import expected_membership, reference_counts
from tests.verify_resume import CASES, TARGET, run
from tests.verify_time_series import audit

checks = TestCase()


def inputs(name):
    sources = verified_inventory()
    if name == "first":
        sources = {p: row for p, row in sources.items() if row["case_id"] != DAYLIGHT}
    elif name != "second":
        raise ValueError(name)
    return sources


def inventory(name):
    files = {row["case_id"]: p for p, row in inputs(name).items()}
    files.setdefault(DAYLIGHT, None)
    return files


def read(path):
    return json.loads(path.read_bytes())


def control(pinned, name, *, packed=False):
    """Do all reads, including catalogue access and delayed pixels, from the same open."""
    dest, groups = pinned
    checks.assertEqual(dest.name, name)
    plan = read(dest / "manifest.json")["plan"]
    decision = read(dest / "prepared.json")
    checks.assertEqual(set(groups), set(plan["groups"]))
    case = "G16-20240628-19" if name == "first" else DAYLIGHT
    key = plan["inventory"][case]
    checks.assertEqual(plan["inventory"][DAYLIGHT], None if name == "first" else TARGET)
    binding = plan["slots"][key]
    checks.assertEqual(binding["slot"], 1)
    ds = groups[binding["group"]]
    checks.assertEqual(ds.sizes["time"], 3 if name == "first" else 4)
    target = ds.isel(time=1)
    checks.assertEqual(target.source_sha256.values.item(), key)
    checks.assertEqual(decision["decisions"][key]["status"], "eligible")
    checks.assertEqual(read(dest / "complete" / f"{key}.json")["slot"], 1)
    obs = GOESMetadataCatalog.from_csv(dest / "catalog" / key).observations.iloc[0]
    checks.assertEqual(target.observation_id.values.item(), obs.observation_id)
    ref = next(r for r in CASES if r["case_id"] == case)
    checks.assertEqual(key, ref["file_sha256"])
    value = target.CMI_C13[638, 2545].values.item()
    checks.assertEqual(target.DQF_C13[638, 2545].values.item(), 0)
    if packed:
        checks.assertEqual(value, int(ref["CMI_C13_raw"]))
    else:
        checks.assertEqual(target.time.values[()], obs.time.to_datetime64())
        checks.assertEqual(ds.sel(time="2024-06-28").sizes["time"], 2 if name == "first" else 3)
        window = ds.sel(time=slice("2024-06-28T18:04", "2024-06-28T18:06"))
        checks.assertEqual(window.source_sha256.values.tolist(), [] if name == "first" else [TARGET])
        expected = np.float32(ref["CMI_C13_K"])
        checks.assertLessEqual(abs(value - float(expected)), float(np.spacing(expected)))
    print(name, case, obs.time, "C13", value, "DQF 0", flush=True)


def compare(root, name):
    """Independent full comparison through both public opens in a new interpreter."""
    sources = inputs(name)
    counts = reference_counts(sources, "original")
    with (
        open_published_groups(root, decode_cf=False) as packed,
        open_published_groups(root) as decoded,
    ):
        dest, groups = decoded
        checks.assertEqual(packed[0], dest)
        control(packed, name, packed=True)
        control(decoded, name)
        record = read(root / "CURRENT.json")
        checks.assertEqual(record, read(dest / "verified.json"))
        checks.assertEqual(record["prepared_sha256"], hashlib.sha256((dest / "prepared.json").read_bytes()).hexdigest())
        expected = expected_membership(sources, counts)
        checks.assertEqual(read(dest / "prepared.json")["decisions"], expected)
        views = {}
        for group, ds in groups.items():
            for i, key in enumerate(ds.source_sha256.values.tolist()):
                sel = slice(i, i + 1)
                views[key] = packed[1][group].isel(time=sel), ds.isel(time=sel)
        checks.assertEqual(set(views), set(expected))
        audit(dest, sources=sources, prepared=views, gaps=(DAYLIGHT,) if name == "first" else ())
    print(name, "independent published audit passed", len(views), flush=True)


def check_partial(root):
    dest = root / "generations/second"
    pointer = root / "CURRENT.json"
    before = pointer.read_bytes()
    plan = read(dest / "manifest.json")["plan"]
    group = dest / "groups" / (plan["slots"][TARGET]["group"] + ".zarr")
    checks.assertEqual(len(list((dest / "complete").glob("*.json"))), 3)
    checks.assertTrue((group / "CMI_C01/c/1/0/0").is_file())
    checks.assertFalse((group / "DQF_C01/c/1").exists())
    with checks.assertRaisesRegex(ValueError, "No prepared membership"):
        publish_generation(root, "second", sources=inventory("second"))
    checks.assertEqual(pointer.read_bytes(), before)
    checks.assertFalse((dest / "verified.json").exists())
    with checks.assertRaisesRegex(ValueError, "immutable"):
        build_time_series(inventory("first"), root / "generations/first", prepare=True)
    with open_published_groups(root) as old:
        control(old, "first")
    print("Partial second generation refused", flush=True)


def damaged(root):
    """Break a completed but unadvertised slot in this private trial only."""
    dest = root / "generations/second"
    checks.assertFalse((dest / "verified.json").exists())
    pointer = root / "CURRENT.json"
    before = pointer.read_bytes()
    table = dest / "catalog" / TARGET / "band_statistics.csv"
    with restored(table):
        table.write_bytes(table.read_bytes()[:-1])
        with checks.assertRaisesRegex(ValueError, "completion evidence"):
            publish_generation(root, "second", sources=inventory("second"))
    checks.assertFalse((dest / "verified.json").exists())
    checks.assertEqual(pointer.read_bytes(), before)
    with open_published_groups(root) as old:
        control(old, "first")
    print("Damaged second generation refused", flush=True)


def stop_at_switch(root):
    replace = Path.replace
    sync = series_writer._sync
    synced = []

    def trace(path):
        sync(path)
        synced.append(path)

    def stop(path, target):
        if target == root / "CURRENT.json":
            generation = root / "generations/second"
            checks.assertEqual(read(path), read(generation / "verified.json"))
            checks.assertIn(generation / "verified.partial", synced)
            checks.assertEqual(synced[-4:], [generation, generation.parent, root, path])
            print("Synchronized before switch", [p.relative_to(root).as_posix() for p in synced], flush=True)
            print("Stopping immediately before pointer replacement", flush=True)
            os._exit(78)
        return replace(path, target)

    with (
        patch.object(Path, "replace", stop),
        patch.object(series_writer, "_sync", trace),
        patch.object(publication, "_sync", trace),
    ):
        publish_generation(root, "second", sources=inventory("second"))
    checks.fail("pointer was not replaced")


def switch(root):
    pointer = root / "CURRENT.json"
    before = pointer.read_bytes()
    checks.assertEqual(read(pointer)["generation"], "first")
    checks.assertEqual(read(root / "CURRENT.partial")["generation"], "second")
    with (
        open_published_groups(root) as old,
        open_published_groups(root, chunks={}, decode_cf=False) as lazy,
    ):
        # Resolve times first, leaving the pixels unread until after publication.
        key = next(k for k, group in old[1].items() if group.sizes["time"] == 3)
        timestamp = old[1][key].time.values[1]
        checks.assertIsNotNone(lazy[1][key].CMI_C13.chunks)
        checks.assertEqual(pointer.read_bytes(), before)
        subprocess.run([sys.executable, "-m", "tests.verify_publish", str(root), "publish", "second"], check=True)
        checks.assertNotEqual(pointer.read_bytes(), before)
        checks.assertFalse((root / "CURRENT.partial").exists())
        checks.assertEqual(old[1][key].time.values[1], timestamp)
        control(old, "first")
        control(lazy, "first", packed=True)
        with open_published_groups(root) as fresh:
            control(fresh, "second")
    print("Both old readers stayed pinned across the switch", flush=True)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("The independent test references require assertions enabled")
    netCDF4.set_chunk_cache(size=4194304)
    root, phase = Path(sys.argv[1]).resolve(), sys.argv[2]

    if phase == "build":
        build_time_series(inventory("first"), root / "generations/first", prepare=True)
    elif phase == "interrupt":
        run(root / "generations/second", "field", 75, prepare=True)
    elif phase == "publish":
        name = sys.argv[3]
        print(publish_generation(root, name, sources=inventory(name)), read(root / "CURRENT.json"), flush=True)
    elif phase == "compare":
        compare(root, sys.argv[3])
    elif phase == "partial":
        check_partial(root)
    elif phase == "damaged":
        damaged(root)
    elif phase == "stop":
        stop_at_switch(root)
    elif phase == "switch":
        switch(root)
    else:
        raise ValueError(phase)
