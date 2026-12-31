"""Offline Linux benchmark of the public local builder and publisher in a new private root."""

import argparse
import csv
import hashlib
import json
import math
import os
import platform
import resource
import time
from collections import Counter
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

import netCDF4
import pandas as pd
import zarr
import zarr.storage._local as local

from goesdatabuilder import build_time_series, load_recipe, publish_generation
from goesdatabuilder.abi_netcdf import ALL_BANDS
from goesdatabuilder.zarr_store import build_time_series as builder
from goesdatabuilder.zarr_store import publish_generation as publisher
from goesdatabuilder.zarr_store.encoding import normalize_encoding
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


def measure(root, sources, rows, output, encoding):
    """Record disjoint intervals at completion boundaries. Keep nested timers separate."""
    expected = {r["case_id"]: r["file_sha256"] or None for r in rows}
    labels = {key: label for label, key in expected.items() if key}
    dest = root / "generations" / "native"
    _, sy, sx = encoding["shards"] or encoding["chunks"]
    objects = 32 * math.ceil(5424 / sy) * math.ceil(5424 / sx)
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
                if fields != 32 or len(puts) != objects:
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
        build_time_series(sources, dest, prepare=True, encoding=encoding)
        record("prepared")
        publish_generation(root, "native", sources=sources, encoding=encoding)
        record("published")
    decisions = json.loads((dest / "prepared.json").read_bytes())["decisions"]
    if (
        decisions.keys() != labels.keys()
        or (dest / "verified.json").read_bytes() != (root / "CURRENT.json").read_bytes()
    ):
        raise ValueError("Publication mismatch")
    print("Decisions", Counter(d["status"] for d in decisions.values()))


def report(root, rows):
    """Calculate sustained and per-stage metrics from disjoint event intervals."""
    events = pd.read_csv(root / "events.csv")
    commit, verify = (events[events.stage == stage].set_index("case_id") for stage in ("commit", "verify"))
    expected = [r["case_id"] for r in rows if r["file_sha256"]]
    if events.stage.iloc[-1] != "published":
        raise ValueError("Missing publication boundary")
    if not commit.index.is_unique or set(commit.index) != set(expected):
        raise ValueError("Missing, unexpected or repeated commit")
    if not verify.index.is_unique or set(verify.index) != set(expected):
        raise ValueError("Missing, unexpected or repeated verification")
    if "hour_utc" in rows[0] and commit.index.tolist() != expected:
        raise ValueError("Commit order differs from the hourly inventory")
    verify = verify.loc[commit.index]
    total = float(events.total_s.iloc[-1])
    prepared = float(events.loc[events.stage == "prepared", "total_s"].item())
    encoded = int(commit.put_bytes.sum())
    packed = len(commit) * 5424**2 * 16 * 3
    summary = dict(
        scans=len(commit),
        through_preparation_s=prepared,
        publication_s=total - prepared,
        total_s=total,
        seconds_per_scan=total / len(commit),
        packed_bytes=packed,
        encoded_science_bytes=encoded,
        packed_over_encoded=packed / encoded,
        packed_MiB_per_s=packed / 2**20 / total,
        science_puts=int(commit.puts.sum()),
        peak_kib=int(events.high_water_kib.max()),
    )

    def metrics(df):
        return dict(
            median_s=float(df.seconds.median()),
            p95_s=float(df.seconds.quantile(0.95)),
            max_rss_kib=int(df.rss_kib.max()),
            max_descriptors=int(df.descriptors.max()),
            **{k: int(df[k].sum()) for k in ("puts", "put_bytes", "gets", "get_bytes", "read_bytes", "write_bytes")},
        )

    for name, frame in (("commit", commit), ("verify", verify)):
        summary[name] = metrics(frame)
        if len(frame) >= 24:
            summary[name]["first_24"] = metrics(frame.iloc[:24])
            summary[name]["last_24"] = metrics(frame.iloc[-24:])
    if len(commit) >= 24:
        for name, seconds in (("commit", commit.seconds), ("commit_and_verify", commit.seconds + verify.seconds)):
            day = seconds.rolling(24).sum()
            last = day.idxmax()
            summary[f"slowest_24_{name}"] = dict(
                first=commit.index[commit.index.get_loc(last) - 23],
                last=last,
                seconds=float(day[last]),
                mean_s=float(day[last] / 24),
            )
    (root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))


def compare_pair(baseline, alternative):
    """Compare the scientific population after both independent publications and reader checks."""

    finalists = json.loads((DOCS / "runs/2026-12-31-july-settings.json").read_bytes())

    def population(root, variant):
        dest = root / "generations" / "native"
        manifest = json.loads((dest / "manifest.json").read_bytes())
        prepared = json.loads((dest / "prepared.json").read_bytes())
        plan = manifest["plan"]
        # Physical headers, receipts and index hashes depend on the encoding.
        if normalize_encoding(plan.pop("encoding", None)) != finalists[variant]:
            raise ValueError(f"Published encoding differs from the screened {variant} encoding")
        return plan, manifest["fields"], prepared["preparation"], prepared["decisions"]

    if population(baseline, "baseline") != population(alternative, "blosc-shuffle"):
        raise ValueError("The two publications differ in source bindings, fields or prepared membership")
    print("Matched source bindings, fields and prepared membership.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--cache", type=Path)
    parser.add_argument("--hours", type=int)
    parser.add_argument("--recipe", type=Path, help="Take only the science encoding from this all-band YAML recipe")
    args = parser.parse_args()
    encoding = normalize_encoding(None)
    if args.recipe:
        recipe = load_recipe(args.recipe)
        if recipe.build_bands != ALL_BANDS:
            parser.error("RATE requires all 16 bands")
        encoding = recipe.encoding
    netCDF4.set_chunk_cache(size=4 * 1024 * 1024)
    sources, rows = inputs(args.manifest, args.cache, args.hours)
    args.root.mkdir()
    settings = dict(
        backend="local POSIX",
        retries=None,  # No retry counter. Record any observed retries in the run log.
        filesystem_cache="no eviction",
        netcdf_cache_bytes=4194304,
        zarr_concurrency=zarr.config.get("async.concurrency"),
        python=platform.python_version(),
        zarr=zarr.__version__,
        encoding=encoding,
        manifest=str(args.manifest),
        hours=args.hours,
        environment={
            k: os.getenv(k) for k in ("DASK_NUM_WORKERS", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "BLOSC_NTHREADS")
        },
    )
    (args.root / "settings.json").write_text(json.dumps(settings, indent=2) + "\n")
    with (args.root / "events.csv").open("x", newline="") as output:
        measure(args.root, sources, rows, output, encoding)
    report(args.root, rows)
