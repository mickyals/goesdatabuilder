"""Measure lossless Zarr science payloads over the pinned July inventory, one field at a time."""

import argparse
import csv
import json
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context
from pathlib import Path
from time import perf_counter

import netCDF4
import numpy as np
import zarr
from zarr.storage import MemoryStore

from goesdatabuilder import load_recipe
from goesdatabuilder.abi_netcdf import NATIVE_FIELDS, source_revision
from goesdatabuilder.zarr_store.encoding import normalize_encoding, options
from tests.profile_native import inputs
from tests.reference import DOCS

MANIFEST = DOCS / "intervals/g16-20240703-176.csv"
SCREEN = ("G16-20240703-04", "G16-20240703-18")


def settings():
    """Vary one factor at a time and include a larger chunk with the Blosc configuration."""
    base = load_recipe("configs/build.yaml").encoding
    blosc = load_recipe("configs/blosc.yaml").encoding

    def change_codec(**changes):
        return blosc | {"compressors": [blosc["compressors"][0] | changes]}

    variants = {
        "baseline": base,
        "zstd-1": base | {"compressors": [{"name": "zstd", "level": 1}]},
        "blosc-bitshuffle": blosc,
        "blosc-shuffle": change_codec(shuffle="shuffle"),
        "blosc-lz4": change_codec(cname="lz4"),
        "blosc-level5": change_codec(clevel=5),
        "big-endian": base | {"serializer": {"name": "bytes", "endian": "big"}},
        "transpose": base | {"filters": [{"name": "transpose", "order": [0, 2, 1]}]},
        "chunks-226": base | {"chunks": [1, 226, 226]},
        "chunks-904": base | {"chunks": [1, 904, 904]},
        "blosc-904": blosc | {"chunks": [1, 904, 904]},
    }
    return {name: normalize_encoding(value) for name, value in variants.items()}


def measure(raw, encoding):
    """Include all physical chunks, even all-zero flags. Exclude Zarr headers."""
    objects = {}
    with MemoryStore(objects) as store:
        array = zarr.create_array(
            store=store,
            shape=(1, *raw.shape),
            dtype=raw.dtype,
            fill_value=0,
            config={"write_empty_chunks": True},
            **options(encoding),
        )
        start = perf_counter()
        array[0] = raw
        written = perf_counter()
        restored = array[0]
        read = perf_counter()
        if restored.dtype != raw.dtype or not np.array_equal(restored, raw):
            raise ValueError("Signed code mismatch")
        chunks = [len(value) for key, value in objects.items() if key.startswith("c/")]
        if len(chunks) != array.nchunks or not all(chunks):
            raise ValueError("Missing or empty chunk")
        return sum(chunks), len(chunks), written - start, read - written


def scan(job):
    path, row, variants = job
    counts = {name: Counter() for name in variants}
    start = perf_counter()
    with source_revision(path) as (digest, size), netCDF4.Dataset(path) as source:
        if digest != row["file_sha256"] or size != int(row["size_bytes"]) or source.id != row["observation_id"]:
            raise ValueError(f"Source mismatch for {row['case_id']}")
        source.set_auto_maskandscale(False)
        for field in NATIVE_FIELDS:
            var = source[field]
            if var.dimensions != ("y", "x") or var.shape != (5424, 5424) or var.dtype.kind != "i":
                raise ValueError(f"Unexpected native field {field}")
            var.set_var_chunk_cache(size=4 * 1024 * 1024)
            raw = var[:]
            for name, encoding in variants.items():
                length, chunks, write, read = measure(raw, encoding)
                counts[name].update(packed=raw.nbytes, chunks=chunks, write_s=write, read_s=read, **{field[:3]: length})
    return [
        dict(case_id=row["case_id"], configuration=name, netcdf=size, **values) for name, values in counts.items()
    ], perf_counter() - start


def run(path, jobs, workers):
    total = Counter()
    with (
        path.open("x", newline="") as stream,
        ProcessPoolExecutor(workers, mp_context=get_context("spawn")) as pool,
    ):
        for i, (records, seconds) in enumerate(pool.map(scan, jobs), 1):
            if i == 1:
                writer = csv.DictWriter(stream, fieldnames=records[0])
                writer.writeheader()
            writer.writerows(records)
            stream.flush()
            for record in records:
                total[record["configuration"]] += record["CMI"] + record["DQF"]
            print(i, records[0]["case_id"], round(seconds, 2), dict(total), flush=True)
    return total


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", type=Path, help="Directory of digest directories")
    parser.add_argument("output", type=Path, help="Fresh directory for the CSV records")
    parser.add_argument("--workers", type=int, default=1)
    args = parser.parse_args()
    inventory, rows = inputs(MANIFEST, args.inputs, 176)
    if None in inventory.values() or len(set(inventory.values())) != 176:
        raise ValueError("Expected 176 unique originals")
    variants = settings()
    args.output.mkdir()
    (args.output / "settings.json").write_text(json.dumps(variants, indent=2) + "\n")
    start = perf_counter()
    trial = [(inventory[r["case_id"]], r, variants) for r in rows if r["case_id"] in SCREEN]
    totals = run(args.output / "screen.csv", trial, args.workers)
    winner = min((name for name in variants if name != "baseline"), key=totals.get)
    print("Best alternative", winner, "Screen seconds", perf_counter() - start, flush=True)
    pair = {"baseline": variants["baseline"], winner: variants[winner]}
    reverse = dict(reversed(pair.items()))
    week = [(inventory[r["case_id"]], r, reverse if i % 2 else pair) for i, r in enumerate(rows)]
    start = perf_counter()
    totals = run(args.output / "week.csv", week, args.workers)
    print("Week seconds", perf_counter() - start, dict(totals), flush=True)


if __name__ == "__main__":
    main()
