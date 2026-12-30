"""Long offline PREPARED comparisons. Only inject faults into fresh private copies."""

import hashlib
import json
import shutil
import sys
from pathlib import Path

import netCDF4
import numpy as np
import pandas as pd
import xarray as xr

from tests.full_disk_reference import source_counts
from tests.reference import DAYLIGHT, DOCS, records, verified_inventory
from tests.verify_collection import audit

TRIALS = {"emissive": DAYLIGHT, "reflective": "G16-20240628-04"}


def inputs(root, trial, *, create=False):
    """Replace one revision, retaining its declared name and ID but measuring a new digest."""
    sources = verified_inventory()
    if trial == "original":
        return sources
    case = TRIALS[trial]
    original = next(p for p, row in sources.items() if row["case_id"] == case)
    copy = root.parent / (root.name + "-input") / original.name
    if create:
        copy.parent.mkdir()
        shutil.copyfile(original, copy)
        with netCDF4.Dataset(copy, "r+") as ds:
            ds.set_auto_maskandscale(False)
            names = (
                ["CMI_C07"]
                if trial == "emissive"
                else [f"{prefix}_C{b:02d}" for b in range(1, 7) for prefix in ("CMI", "DQF")]
            )
            for name in names:
                field = ds[name]
                field[:] = field._FillValue
    with copy.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    assert digest != sources[original]["file_sha256"]
    print(trial, case, "controlled digest", digest, flush=True)
    return {
        (copy if p == original else p): (dict(row, file_sha256=digest) if p == original else row)
        for p, row in sources.items()
    }


def build(root, trial):
    from goesdatabuilder import build_native_collection

    if root.exists():
        raise FileExistsError(root)
    sources = inputs(root, trial, create=True)
    inventory = {row["case_id"]: p for p, row in reversed(sources.items())}
    build_native_collection(inventory, root, prepare=True)
    index = json.loads((root / "prepared.json").read_text())
    print(index, flush=True)


def expected_membership(sources, counts):
    """Independent oracle. Never read candidate data or invoke the production selector."""
    decisions = {}
    for row in sources.values():
        refs = [r for r in counts if r["case_id"] == row["case_id"]]
        assert sorted(int(r["band"]) for r in refs) == list(range(1, 17))
        missing = sorted(
            f"C{int(r['band']):02d}" for r in refs if int(r["band"]) >= 7 and int(r["joint_observed_count"]) == 0
        )
        decisions[row["file_sha256"]] = {
            "status": "excluded" if missing else "eligible",
            "reason": "No joint support for " + ", ".join(missing) if missing else "",
        }
    return decisions


def reference_counts(sources, trial):
    """Use the independently regenerated table only for the exact pinned revisions."""
    table = DOCS / "runs/2026-12-30-full-disk-counts.csv"
    assert (
        hashlib.sha256(table.read_bytes()).hexdigest()
        == "f3dc0d480686b4f63d0e2c53a7545f4058b5784ce2b6a4ff444b0563a3b88fe6"
    )
    counts = records(table)
    if trial == "original":
        return counts
    case = TRIALS[trial]
    path, row = next((p, r) for p, r in sources.items() if r["case_id"] == case)
    changed = {7} if trial == "emissive" else set(range(1, 7))
    measured = [dict(zip(counts[0], values, strict=True)) for values in source_counts(path, row)]
    for item in measured:
        ref = next(r for r in counts if r["case_id"] == case and int(r["band"]) == item["band"])
        if item["band"] in changed:
            assert item["joint_observed_count"] == 0 and item["cmi_missing_count"] == 5424**2
            assert item["dqf_missing_count"] == (5424**2 if trial == "reflective" else int(ref["dqf_missing_count"]))
        else:
            assert {k: str(v) for k, v in item.items()} == ref
    return [r for r in counts if r["case_id"] != case] + measured


def check_queries(ds, rows, trial):
    expected = [r["file_sha256"] for r in rows if r["case_id"].startswith("G16-20240628-")]
    assert ds.sel(time="2024-06-28").source_sha256.values.tolist() == expected
    window = ds.sel(time=slice("2024-06-28T18:04:00", "2024-06-28T18:06:00"))
    assert window.source_sha256.values.tolist() == ([] if trial == "emissive" else [expected[1]])
    assert ds.sel(time=slice("2024-06-28T05", "2024-06-28T17")).sizes["time"] == 0
    target = ds.isel(time=1)
    case = "G16-20240628-19" if trial == "emissive" else DAYLIGHT
    ref = next(r for r in rows if r["case_id"] == case)
    assert target.observation_id.item() == ref["observation_id"]
    assert pd.Timestamp(target.time.values[()], tz="UTC").round("us") == pd.Timestamp(ref["observation_utc"])
    assert target.DQF_C13[638, 2545].item() == 0
    kelvin = np.float32(ref["CMI_C13_K"])
    np.testing.assert_allclose(target.CMI_C13[638, 2545].item(), kelvin, rtol=0, atol=np.spacing(kelvin))
    print("Prepared day, gap, interval and position 1 passed", case, target.time.values, flush=True)


def check_prepared(root, trial):
    from goesdatabuilder import GOESMetadataCatalog, open_prepared_collection

    sources = inputs(root, trial)
    counts = reference_counts(sources, trial)
    expected = expected_membership(sources, counts)
    index = json.loads((root / "prepared.json").read_text())
    assert index["decisions"] == expected
    assert index["preparation"] == {"support": "abi-full-disk-joint-v1", "rule": "abi-full-disk-c07-c16-positive-v1"}
    plan = json.loads((root / "manifest.json").read_text())["plan"]
    catalog = GOESMetadataCatalog._from_slots(root / "catalog", plan["slots"])
    start, end = [pd.Timestamp(f"2024-06-28T18:0{m}Z") for m in (4, 6)]
    assert catalog.get_files_for_period(start, end) == []
    observations = catalog.observations
    assert observations.loc[observations.time.between(start, end), "source_sha256"].tolist() == [
        plan["inventory"][DAYLIGHT]
    ]
    print("Coverage-start and observation-time controls passed", flush=True)
    views = {}
    with (
        open_prepared_collection(root, chunks=None, decode_cf=False) as packed,
        open_prepared_collection(root, chunks=None) as decoded,
    ):
        assert set(packed) == set(decoded) == set(plan["groups"])
        for group, members in plan["groups"].items():
            rows = sorted(
                [r for r in sources.values() if r["file_sha256"] in members],
                key=lambda r: r["observation_utc"],
            )
            assert members == [r["file_sha256"] for r in rows]
            rows = [r for r in rows if expected[r["file_sha256"]]["status"] == "eligible"]
            ds = decoded[group]
            assert ds.source_sha256.values.tolist() == [r["file_sha256"] for r in rows]
            assert ds.observation_id.values.tolist() == [r["observation_id"] for r in rows]
            assert np.all(np.diff(ds.time.values) > np.timedelta64(0, "ns"))
            for i, row in enumerate(rows):
                sel = slice(i, i + 1)
                views[row["file_sha256"]] = packed[group].isel(time=sel), ds.isel(time=sel)
            if len(members) == 4:
                check_queries(ds, rows, trial)
                with xr.open_zarr(root / "groups" / f"{group}.zarr", chunks=None, consolidated=False) as native:
                    assert native.sizes["time"] == 4
                    control = native.isel(time=1, y=681, x=slice(4501, 4503))
                    paired = sum(
                        np.isfinite(control[f"CMI_C{b:02d}"].values)
                        & np.isin(control[f"DQF_C{b:02d}"].values, control[f"DQF_C{b:02d}"].attrs["flag_values"])
                        for b in range(1, 17)
                    )
                    np.testing.assert_array_equal(paired, [15, 14] if trial == "emissive" else [16, 15])
                    assert np.isnan(control.CMI_C15.values[1]) and control.DQF_C15.values[1] == 3
                    assert np.isfinite(control.CMI_C13.values[1])
        assert len(views) == (5 if trial == "emissive" else 6)
        audit(root, sources=sources, counts=counts, prepared=views)
    print(trial, "independent audit passed", len(views), "prepared revisions", flush=True)


if __name__ == "__main__":
    netCDF4.set_chunk_cache(size=4 * 1024 * 1024)
    root, command, trial = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
    if command == "build":
        build(root, trial)
    elif command == "audit":
        check_prepared(root, trial)
    else:
        raise ValueError(command)
