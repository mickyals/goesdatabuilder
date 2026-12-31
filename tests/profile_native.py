"""Offline Linux benchmark of the public local builder and publisher in a new private root."""

import argparse
import csv
import hashlib
import json
import os
import resource
import time
from collections import Counter
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

import netCDF4
import zarr.storage._local as local

from goesdatabuilder import build_time_series, publish_generation
from goesdatabuilder.zarr_store import build_time_series as builder
from goesdatabuilder.zarr_store import publish_generation as publisher
from tests.reference import DOCS, records, verified_inventory
from tests.verify_interval import inventory


def inputs(manifest, cache, hours):
    if manifest is None:
        if hours is not None or cache is not None:
            raise ValueError("Provide the interval manifest and cache together")
        files = verified_inventory()
        return {row["case_id"]: path for path, row in files.items()}, list(files.values())
    if cache is None or not hours or hours < 1:
        raise ValueError("Expected a cache and positive hour count")
    directory = DOCS / "intervals"
    hashes = {name: digest for digest, name in map(str.split, (directory / "SHA256SUMS").read_text().splitlines())}
    if hashlib.sha256(manifest.read_bytes()).hexdigest() != hashes[manifest.name]:
        raise ValueError("Interval manifest digest mismatch")
    rows = records(manifest)[:hours]
    if len(rows) != hours:
        raise ValueError("Incomplete interval")
    return inventory(rows, cache), rows


def measure(root, sources, rows, output):
    """Record disjoint intervals at completion boundaries. Keep nested timers separate."""
    expected = {r["case_id"]: r["file_sha256"] or None for r in rows}
    labels = {key: label for label, key in expected.items() if key}
    dest = root / "generations" / "native"
    gets, puts = [], []
    elapsed = Counter()
    fields = 0
    get, put = local._get, local._put

    def read(*args, **kwargs):
        value = get(*args, **kwargs)
        gets.append(len(value))
        return value

    def write(*args, **kwargs):
        size = put(*args, **kwargs)
        puts.append(size)
        return size

    def counters():
        io = dict(line.split() for line in Path("/proc/self/io").read_text().splitlines())
        return {k: int(io[k + ":"]) for k in ("rchar", "wchar", "syscr", "syscw", "read_bytes", "write_bytes")}

    def record(stage, key=""):
        nonlocal last, previous, fields
        now = time.perf_counter()
        current = counters()
        rss = int(Path("/proc/self/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE") // 1024
        row = dict(
            stage=stage,
            case_id=labels[key] if key else "",
            seconds=round(now - last, 6),
            total_s=round(now - start, 6),
            rss_kib=rss,
            high_water_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            descriptors=len(os.listdir("/proc/self/fd")) - 1,
            fields=fields,
            gets=len(gets),
            get_bytes=sum(gets),
            puts=len(puts),
            put_bytes=sum(puts),
            **{k: current[k] - previous[k] for k in current},
            **{k: round(elapsed[k], 6) for k in timed},
        )
        if not output.tell():
            csv.writer(output, lineterminator="\n").writerow(row)
        csv.writer(output, lineterminator="\n").writerow(row.values())
        output.flush()
        print(stage, row["case_id"], row["seconds"], row["total_s"], flush=True)
        last, previous, fields = now, current, 0
        gets.clear()
        puts.clear()
        elapsed.clear()

    def trace(module, name):
        original = getattr(module, name)

        def call(*args, **kwargs):
            nonlocal fields
            before = time.perf_counter()
            result = original(*args, **kwargs)
            elapsed[name] += time.perf_counter() - before
            if name == "_plan":
                if result["inventory"] != expected or result["slots"].keys() != labels.keys():
                    raise ValueError("Planner disagrees with the pinned source revisions")
                record("plan" if module is builder else "replan")
            elif name == "_write_field":
                fields += 1
            elif name == "_write_json" and args[0].parent == dest / "complete":
                if fields != 32 or len(puts) != 32 * 144:
                    raise ValueError(f"Unexpected field or LocalStore object count {fields}, {len(puts)}")
                record("commit", args[0].stem)
            elif name == "_verify_slot":
                record("verify", args[2])
            elif name in ("_initialize", "_preflight", "_check_chunks"):
                record(name.removeprefix("_"))
            return result

        return patch.object(module, name, call)

    build = "_plan _initialize _preflight _write_slot _disk_metadata _write_field _band_support _slot_digest _save_catalog _write_json _membership".split()
    publish = "_plan _preflight _check_membership _check_chunks _verify_slot _disk_metadata _write_json".split()
    timed = sorted(set(build + publish))
    with ExitStack() as stack:
        for module, names in ((builder, build), (publisher, publish)):
            for name in names:
                stack.enter_context(trace(module, name))
        stack.enter_context(patch.object(local, "_get", read))
        stack.enter_context(patch.object(local, "_put", write))
        previous = counters()
        start = last = time.perf_counter()
        build_time_series(sources, dest, prepare=True)
        record("prepared")
        publish_generation(root, "native", sources=sources)
        record("published")
    decisions = json.loads((dest / "prepared.json").read_bytes())["decisions"]
    if (
        decisions.keys() != labels.keys()
        or (dest / "verified.json").read_bytes() != (root / "CURRENT.json").read_bytes()
    ):
        raise ValueError("Publication mismatch")
    print("Decisions", Counter(d["status"] for d in decisions.values()))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--cache", type=Path)
    parser.add_argument("--hours", type=int)
    args = parser.parse_args()
    netCDF4.set_chunk_cache(size=4 * 1024 * 1024)
    sources, rows = inputs(args.manifest, args.cache, args.hours)
    args.root.mkdir()
    with (args.root / "events.csv").open("x", newline="") as output:
        measure(args.root, sources, rows, output)
