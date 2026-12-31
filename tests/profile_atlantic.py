"""Compare two physical chunk widths for the same verified June Atlantic C13 pair."""

import argparse
import csv
import json
from contextlib import ExitStack
from pathlib import Path
from time import perf_counter

import netCDF4
import numpy as np

from goesdatabuilder import build_time_series, load_recipe, open_goes, publish_generation, select_geographic
from tests.reference import verified_source
from tests.test_publication_index import imagery
from tests.test_queries import PAIR, index_reads, reads
from tests.verify_regions import ATL_BOX, check_atlantic, object_count


def compare(root):
    """Time repeated materialisation separately from one-time geometry and validation."""
    path, ref = verified_source()
    source = [path]
    widths = (452, 904)
    baseline = load_recipe("configs/build.yaml").encoding
    root.mkdir()
    for width in widths:
        directory = root / str(width)
        encoding = dict(baseline, chunks=[1, width, width])
        options = dict(bands=[13], encoding=encoding)
        candidate = directory / "generations" / "native"
        print("Building", width, ref["case_id"], flush=True)
        build_time_series(source, candidate, prepare=True, **options)
        publish_generation(directory, "native", sources=source, **options)
        print("Published", width, flush=True)

    north, west, south, east = ATL_BOX
    boxes = {}
    expected = {}
    setup = {}
    with ExitStack() as stack, (root / "atlantic.csv").open("x", newline="") as output:
        writer = csv.writer(output, lineterminator="\n")
        writer.writerow(["round", "order", "width", "seconds", "reads", "science_bytes", "index_reads", "index_bytes"])
        for width in widths:
            with reads() as requests:
                start = perf_counter()
                view = stack.enter_context(open_goes(root / str(width), orbital_slot="GOES-East", bands=[13]))
                opened = perf_counter()
                box = select_geographic(view, latitude=(south, north), longitude=(west, east))
                selected = perf_counter()
            assert not imagery(requests)
            assert box.source_sha256.values.tolist() == [ref["file_sha256"]]
            assert box.observation_id.values.tolist() == [ref["observation_id"]]
            assert all(view[name].chunksizes["x"][0] == view[name].chunksizes["y"][0] == width for name in PAIR)
            boxes[width] = box[PAIR]
            expected[width] = object_count(view, box)
            setup[width] = dict(open_s=opened - start, select_s=selected - opened)
        (root / "setup.json").write_text(json.dumps(setup, indent=2) + "\n")

        # Round zero primes the local cache and verifies each box independently.
        # Subsequent calls use the same lazy windows without persisting any arrays.
        reference = None
        for trial in range(9):
            order = widths if trial == 0 or trial % 2 else widths[::-1]
            for position, width in enumerate(order, start=1):
                with reads() as requests, index_reads() as pages:
                    start = perf_counter()
                    result = boxes[width].compute()
                    elapsed = perf_counter() - start
                objects = imagery(requests)
                assert len(objects) == len(set(objects)) == expected[width]
                size = sum(p.stat().st_size for p in objects)
                if not trial:
                    with netCDF4.Dataset(path) as original:
                        check_atlantic(original, result)
                    if reference is None:
                        reference = result
                for name in PAIR:
                    np.testing.assert_array_equal(result[name].values, reference[name].values)
                writer.writerow([trial, position, width, f"{elapsed:.6f}", len(objects), size, len(pages), sum(pages)])
                output.flush()
                print(trial, position, width, round(elapsed, 6), len(objects), size, flush=True)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Enable assertions for reference checks")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="New local output directory")
    netCDF4.set_chunk_cache(size=4 * 1024 * 1024)
    compare(parser.parse_args().root)
