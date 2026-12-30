"""Long offline RESUME trials. Each worker uses a new interpreter and a disposable local directory."""

import json
import os
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

from tests.reference import DAYLIGHT, DOCS, records, verified_inventory

FIELDS = [f"{kind}_C{b:02d}" for b in range(1, 17) for kind in ("CMI", "DQF")]
CASES = records(DOCS / "goes16-point-checks.csv")
TARGET = next(row["file_sha256"] for row in CASES if row["case_id"] == DAYLIGHT)


def worker(dest, phase):
    from goesdatabuilder import build_native_collection
    from goesdatabuilder.store.datasets import native_collection as native
    from goesdatabuilder.store.zarrstore import ZarrStoreBuilder

    sources = {r["case_id"]: p for p, r in verified_inventory().items()}
    if phase in ("restart", "replay"):
        sources = dict(reversed(sources.items()))
    field_write = native._write_field
    save = native._save_catalog
    written = []

    def write(store, field, slot):
        field_write(store, field, slot)
        written.append((store.root.attrs["group_id"], slot, field.name))
        if phase == "field" and slot == 1 and field.name == "CMI_C01":
            print("Stopping after first CMI, before its DQF", flush=True)
            os._exit(75)

    def persist(path, record):
        checksum = save(path, record)
        print("Catalogue persisted", path.name, flush=True)
        if phase == "catalog" and path.name == TARGET:
            print("Stopping before completion", flush=True)
            os._exit(76)
        return checksum

    before = {p.stem: p.stat().st_mtime_ns for p in (dest / "complete").glob("*.json")}
    with patch.object(native, "_write_field", write), patch.object(native, "_save_catalog", persist):
        if phase == "replay":
            with patch.object(ZarrStoreBuilder, "write_array", side_effect=AssertionError("rewrote a completed slot")):
                build_native_collection(sources, dest)
        else:
            build_native_collection(sources, dest)
    plan = json.loads((dest / "manifest.json").read_text())["plan"]
    expected = {
        (slot["group"], slot["slot"], field)
        for digest, slot in plan["slots"].items()
        if digest not in before
        for field in FIELDS
    }
    assert len(written) == len(expected) and set(written) == expected
    for key, mtime in before.items():
        assert (dest / "complete" / f"{key}.json").stat().st_mtime_ns == mtime
    assert {p.stem for p in (dest / "complete").glob("*.json")} == set(plan["slots"])
    print(phase, len(written), "field writes", len(before), "prior completions", flush=True)


def run(dest, phase, code=0):
    result = subprocess.run([sys.executable, "-m", "tests.verify_resume", str(dest), "worker", phase])
    if result.returncode != code:
        raise RuntimeError(f"{phase}: expected exit {code}, got {result.returncode}")


def trial(dest, phase):
    if dest.exists():
        raise FileExistsError(dest)
    run(dest, phase, {"clean": 0, "field": 75, "catalog": 76}[phase])
    if phase != "clean":
        plan = json.loads((dest / "manifest.json").read_text())["plan"]
        binding = plan["slots"][TARGET]
        assert binding["slot"] == 1
        group = dest / "groups" / (binding["group"] + ".zarr")
        assert {p.stem for p in (dest / "complete").glob("*.json")} == {r["file_sha256"] for r in CASES[:3]}
        assert (group / "CMI_C01/c/1").is_dir()
        assert (group / "DQF_C01/c/1").is_dir() == (phase == "catalog")
        assert (dest / "catalog" / TARGET / "observations.csv").is_file() == (phase == "catalog")
        # Corrupt the first chunk in the uncommitted slot to make reuse observable.
        (group / "CMI_C01/c/1/0/0").write_bytes(b"injected interruption")
        run(dest, "restart")
    run(dest, "replay")


if __name__ == "__main__":
    dest = Path(sys.argv[1])
    if sys.argv[2] == "worker":
        worker(dest, sys.argv[3])
    else:
        trial(dest, sys.argv[2])
