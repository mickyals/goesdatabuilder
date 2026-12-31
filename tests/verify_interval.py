"""Offline checks of a frozen hourly inventory and an optional local gap trial."""

import argparse
import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import netCDF4
import numpy as np
import pandas as pd

from goesdatabuilder import (
    GOESMetadataCatalog,
    build_time_series,
    open_goes,
    plan_time_series,
    publish_generation,
    select_geographic,
)
from tests.full_disk_reference import source_counts
from tests.reference import records
from tests.test_publication_index import imagery
from tests.test_queries import PAIR, POINT, reads


def inventory(rows, cache):
    """Only an explicit archive gap may resolve to None. Missing cached inputs must fail."""
    sources = {}
    if not rows:
        raise ValueError("Empty interval")
    hour = datetime.fromisoformat(rows[0]["hour_utc"])
    for row in rows:
        label = row["case_id"]
        if hour.tzinfo != UTC or hour.isoformat() != row["hour_utc"] or label != hour.strftime("G16-%Y%m%d-%H"):
            raise ValueError(f"Unexpected inventory hour at {label}")
        hour += timedelta(hours=1)
        if row["status"] == "gap":
            if any(row[k] for k in ("url", "file_sha256", "observation_id", "observation_utc", "size_bytes")):
                raise ValueError(f"Conflicting evidence for gap {label}")
            sources[label] = None
        elif row["status"] == "present":
            if not re.fullmatch("[0-9a-f]{64}", row["file_sha256"]) or not row["url"].endswith(".nc"):
                raise ValueError(f"Invalid source reference for {label}")
            path = cache / row["file_sha256"] / Path(row["url"]).name
            if not path.is_file() or path.stat().st_size != int(row["size_bytes"]):
                raise ValueError(f"Missing or incomplete cached source for {label}")
            sources[label] = path
        else:
            raise ValueError(f"Unknown archive status for {label}")
    return sources


def verify_plan(rows, sources):
    """Planning hashes the complete local files. Compare the results with the frozen digests."""
    plan = plan_time_series(sources)
    expected = {r["case_id"]: r["file_sha256"] or None for r in rows}
    present = [r for r in rows if r["status"] == "present"]
    assert plan["inventory"] == expected
    assert len(plan["slots"]) == len(present) == len({r["observation_id"] for r in present})
    for row in present:
        key = row["file_sha256"]
        slot = plan["slots"][key]
        assert plan["groups"][slot["group"]][slot["slot"]] == key
        assert slot["observation_id"] == row["observation_id"]
        assert slot["dataset_name"] == sources[row["case_id"]].name
        assert slot["platform_id"] == row["platform_id"]
        assert pd.Timestamp(slot["time"]) == pd.Timestamp(row["observation_utc"])
        assert pd.Timestamp(slot["time"]).floor("h") == pd.Timestamp(row["hour_utc"])
        assert list(map(pd.Timestamp, slot["time_bounds"])) == [
            pd.Timestamp(row["time_start_utc"]),
            pd.Timestamp(row["time_end_utc"]),
        ]
    print(len(rows), "hours,", len(present), "verified revisions,", len(rows) - len(present), "gaps", flush=True)
    print("Group lengths", {k: len(v) for k, v in plan["groups"].items()}, flush=True)
    return plan


def gap_trial(rows, sources, plan, root):
    """Exercise the real September interruptions in a new, disposable publication."""
    if root.exists():
        raise FileExistsError(root)
    present = [r for r in rows if r["status"] == "present"]
    assert len(rows) == 24 and len(present) == 14
    root.mkdir()
    dest = build_time_series(sources, root / "generations" / "trial", expected=plan, prepare=True)
    decisions = json.loads((dest / "prepared.json").read_bytes())["decisions"]
    expected = [r["file_sha256"] for r in present]
    assert {p.stem for p in (dest / "complete").glob("*.json")} == set(expected) == decisions.keys()
    for row in present:
        path = sources[row["case_id"]]
        counts = list(source_counts(path, row))
        assert len(counts) == 16 and all(c[2] > 0 for c in counts if c[1] >= 7)
        catalog = GOESMetadataCatalog.from_csv(dest / "catalog" / row["file_sha256"])
        stats = catalog.band_statistics.sort_values("band")
        assert stats.joint_observed_count.tolist() == [c[2] for c in counts]
        assert decisions[row["file_sha256"]]["status"] == "eligible"
        print(row["case_id"], "C13 joint count", counts[12][2], flush=True)
    publish_generation(root, "trial", sources=sources)
    with open_goes(root, orbital_slot="GOES-East") as ds:
        point = select_geographic(ds[PAIR], **POINT).compute()
        assert point.source_sha256.values.tolist() == expected
        assert point.observation_id.values.tolist() == [r["observation_id"] for r in present]
        assert (point.row.item(), point.column.item()) == (638, 2545)
        for i, row in enumerate(present):
            assert pd.Timestamp(point.time.values[i], tz="UTC") == pd.Timestamp(row["observation_utc"])
            with netCDF4.Dataset(sources[row["case_id"]]) as original:
                original.set_auto_maskandscale(False)
                for name in PAIR:
                    var = original[name]
                    code = var[638, 2545]
                    value = point[name].values[i]
                    if code == var._FillValue:
                        assert np.isnan(value)
                    elif name == "CMI_C13":
                        kelvin = np.float32(code.view("u2")) * var.scale_factor + var.add_offset
                        assert abs(value - kelvin) <= np.spacing(kelvin)
                    else:
                        assert value == code
            print(row["case_id"], point.time.values[i], point.CMI_C13.values[i], point.DQF_C13.values[i], flush=True)
    for row in rows:
        if row["status"] == "gap":
            hour = row["hour_utc"][:13]
            with reads() as requests, open_goes(root, orbital_slot="GOES-East", time=slice(hour, hour)) as empty:
                result = select_geographic(empty[PAIR], **POINT).compute()
                assert result.sizes["time"] == 0 and not imagery(requests)
            print(hour, "empty, zero science reads", flush=True)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("The offline comparisons require assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("cache", type=Path)
    parser.add_argument("--gap-trial", type=Path, help="New scratch root for the 24 hours spanning all September gaps")
    args = parser.parse_args()
    netCDF4.set_chunk_cache(size=4 * 1024 * 1024)
    rows = records(args.manifest)
    if args.gap_trial:
        rows = [r for r in rows if "G16-20240908-21" <= r["case_id"] <= "G16-20240909-20"]
    elif len(rows) != 176:
        raise ValueError("Expected 176 hourly inventory entries")
    sources = inventory(rows, args.cache)
    plan = verify_plan(rows, sources)
    if args.gap_trial:
        gap_trial(rows, sources, plan, args.gap_trial)
