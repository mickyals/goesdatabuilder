"""Fresh-process audit of the full native collection against original signed NetCDFs."""

import hashlib
import json
import shutil
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

import netCDF4
import numpy as np
import pandas as pd
import xarray as xr

from tests.reference import DOCS, records, verified_inventory
from tests.verify_scan import StoredScanChecks


def audit(root, *, sources=None, counts=None, prepared=None, gaps=()):
    """Check every physical slot, including any excluded from the prepared view."""
    from goesdatabuilder import GOESMetadataCatalog, read_native_point

    if sources is None:
        sources = verified_inventory()
    checks = StoredScanChecks()
    manifest = json.loads((root / "manifest.json").read_text())
    plan = manifest["plan"]
    expected = {r["case_id"]: r["file_sha256"] for r in sources.values()}
    checks.assertEqual(plan["inventory"], expected | dict.fromkeys(gaps))
    checks.assertEqual(set(plan["slots"]), set(expected.values()))
    checks.assertEqual({p.stem for p in (root / "complete").iterdir()}, set(expected.values()))
    checks.assertEqual({p.name for p in (root / "catalog").iterdir()}, set(expected.values()))
    if counts is None:
        counts = records(DOCS / "runs/2026-12-30-full-disk-counts.csv")
    light = {r["case_id"]: r for r in records(DOCS / "runs/2026-12-30-illumination.csv")}
    groups = {}
    for r in records(DOCS / "evidence/netcdf-audit.csv"):
        if r["case_id"] not in gaps:
            groups.setdefault(r["storage_group"], []).append(expected[r["case_id"]])
    checks.assertCountEqual(plan["groups"].values(), groups.values())
    for path, row in sources.items():
        case = row["case_id"]
        digest = row["file_sha256"]
        binding = plan["slots"][digest]
        slot = binding["slot"]
        group = binding["group"]
        checks.assertEqual(plan["groups"][group][slot], digest)
        receipt = json.loads((root / "complete" / f"{digest}.json").read_text())
        checks.assertEqual((receipt["group"], receipt["slot"], receipt["source_sha256"]), (group, slot, digest))
        checks.assertEqual(receipt["layout"], manifest["layout"])
        directory = root / "groups" / f"{group}.zarr"
        catalogue = GOESMetadataCatalog.from_csv(root / "catalog" / digest)
        if prepared is None:
            decision = catalogue.full_disk_selection(plan).set_index("source_sha256").loc[digest]
            checks.assertEqual(decision.status, "eligible", decision.reason)
        for table, size in ((catalogue.observations, 1), (catalogue.data_quality, 1), (catalogue.band_statistics, 16)):
            checks.assertEqual(len(table), size)
            checks.assertEqual(set(table.source_sha256), {digest})
            checks.assertEqual(set(table.observation_id), {row["observation_id"]})
            checks.assertEqual(set(table.dataset_name), {path.name})
        obs = catalogue.observations.iloc[0]
        checks.assertEqual((obs.grid_height, obs.grid_width), (5424, 5424))
        checks.assertEqual(obs.grid_id, binding["grid"])
        checks.assertEqual(obs.support_rule, "abi-full-disk-joint-v1")
        checks.assertEqual(obs.daylight_method, "usno-geometric-midpoint-v1")
        checks.assertAlmostEqual(obs.daylight_fraction, obs.daylight_pixel_count / obs.earth_pixel_count, places=14)
        checks.assertEqual(obs.earth_pixel_count, int(light[case]["earth_pixel_count"]))
        checks.assertAlmostEqual(obs.daylight_fraction, float(light[case]["daylight_fraction"]), delta=0.0002)
        stats = catalogue.band_statistics.set_index("band")
        checks.assertEqual(set(stats.index), set(range(1, 17)))
        checks.assertEqual(set(stats.grid_id), {binding["grid"]})
        checks.assertEqual(set(stats.support_rule), {obs.support_rule})
        checks.assertTrue(stats.has_cmi.all() and stats.has_dqf.all())
        for ref in counts:
            if ref["case_id"] == case:
                for column in set(ref) - {"band", "case_id"}:
                    checks.assertEqual(stats.loc[int(ref["band"]), column], int(ref[column]))
        with (
            netCDF4.Dataset(path) as source,
            xr.open_zarr(directory, decode_cf=False, consolidated=False, chunks=None) as packed,
            xr.open_zarr(directory, consolidated=False, chunks=None) as decoded,
        ):
            source.set_auto_maskandscale(False)
            # A missing all-zero chunk can decode exactly like the original.
            # Inspect the real local keys separately from the array values.
            if prepared is not None:
                fields = {f"{kind}_C{b:02d}" for kind in ("CMI", "DQF") for b in range(1, 17)}
                checks.assertCountEqual(manifest["fields"], fields)
                chunks = {f"{i}/{j}" for i in range(12) for j in range(12)}
                for field in fields:
                    prefix = directory / field / "c" / str(slot)
                    checks.assertEqual({p.relative_to(prefix).as_posix() for p in prefix.glob("*/*")}, chunks)
            for attr in ("time_coverage_start", "time_coverage_end", "date_created"):
                checks.assertEqual(obs[attr], pd.Timestamp(source.getncattr(attr)))
            for name in ("L0", "GRB"):
                checks.assertEqual(
                    catalogue.data_quality.iloc[0][name.lower() + "_errors_percent"],
                    source[f"percent_uncorrectable_{name}_errors"][...].item(),
                )
            checks.assertEqual(packed.sizes["time"], len(plan["groups"][group]))
            checks.assertEqual(packed.attrs["grid_id"], binding["grid"])
            checks.assertEqual(packed.attrs["group_id"], group)
            actual = packed.isel(time=slot)
            selected = decoded.isel(time=slot)
            checks.assertEqual(actual.observation_id.item(), source.id)
            checks.assertEqual(actual.dataset_name.item(), source.dataset_name)
            checks.assertEqual(actual.source_sha256.item(), digest)
            checks.assertEqual(pd.Timestamp(selected.time.values[()], tz="UTC"), obs.time)
            checks.assertEqual(
                list(pd.to_datetime(selected.time_bounds.values, utc=True)),
                [obs.time_bounds_start, obs.time_bounds_end],
            )
            provenance = json.loads(actual.source_attributes.item())
            checks.assertEqual(provenance["global"], {k: source.getncattr(k) for k in source.ncattrs()})
            for axis in ("x", "y"):
                v = source[axis]
                np.testing.assert_array_equal(actual[axis].values, v[:] * v.scale_factor + v.add_offset)
            for name, var in source.variables.items():
                target = {"t": "time", "x": "packed_x", "y": "packed_y"}.get(name, name)
                field = actual[target]
                checks.assertEqual(field.dtype, var.dtype)
                for key in var.ncattrs():
                    expected_attr = var.getncattr(key)
                    if key == "coordinates":
                        expected_attr = " ".join("time" if w == "t" else w for w in expected_attr.split())
                    if key == "cell_methods":
                        expected_attr = expected_attr.replace("t: ", "time: ", 1)
                    per_scan = provenance["variables"].get(name, {})
                    if key in per_scan:
                        checks.assertNotIn(key, field.attrs)
                        value = per_scan[key]
                    else:
                        value = field.attrs[key]
                    np.testing.assert_equal(value, expected_attr, err_msg=f"{case} {target}.{key}")
                if name.startswith(("CMI_C", "DQF_C")):
                    checks.assertEqual(packed[target].dims, ("time", "y", "x"))
                    var.set_var_chunk_cache(size=4 * 1024 * 1024)
                else:
                    np.testing.assert_equal(field.values, var[...], err_msg=target)
            point = read_native_point(
                selected, 13, latitude=float(row["query_lat_deg"]), longitude=float(row["query_lon_deg"])
            )
            checks.assertEqual(
                (point["source_sha256"], point["observation_id"], point["row"], point["column"]),
                (digest, row["observation_id"], int(row["row_0"]), int(row["column_0"])),
            )
            print(case, "header, axes, time, catalogue and navigation passed", flush=True)
            selected_slot = slice(slot, slot + 1)
            raw_slot, decoded_slot = packed.isel(time=selected_slot), decoded.isel(time=selected_slot)
            if prepared is not None and digest in prepared:
                # Compare the actual public views at the independently expected
                # positions. Exclusions still get the full native comparison.
                raw_view, decoded_view = prepared[digest]
                for view, physical in ((raw_view, raw_slot), (decoded_view, decoded_slot)):
                    for name in ("source_sha256", "observation_id", "dataset_name", "time", "time_bounds"):
                        xr.testing.assert_identical(view[name], physical[name])
                raw_slot, decoded_slot = raw_view, decoded_view
            checks.check_fields(source, raw_slot, decoded_slot)


def snapshot(root):
    """Hash every actual file independently, without using the writer's receipt logic."""
    result = {}
    for path in root.rglob("*"):
        if path.is_file():
            with path.open("rb") as stream:
                result[path.relative_to(root)] = hashlib.file_digest(stream, "sha256").digest()
    return result


def check_damage(clean):
    """Hold one earlier slot pending while damaging a later commitment in a scratch copy."""
    from goesdatabuilder import build_time_series
    from goesdatabuilder.zarr_store import build_time_series as series_writer

    sources = {r["case_id"]: path for path, r in verified_inventory().items()}
    plan = json.loads((clean / "manifest.json").read_text())["plan"]
    first, second = (plan["inventory"][key] for key in ("G16-20170228-00", "G16-20180629-18"))
    group = plan["slots"][second]["group"]
    with tempfile.TemporaryDirectory(dir=clean.parent) as scratch:
        dest = Path(scratch) / "damaged"
        shutil.copytree(clean, dest)
        (dest / "complete" / f"{first}.json").unlink()
        for target in (
            dest / "catalog" / second / "band_statistics.csv",
            dest / "groups" / f"{group}.zarr" / "DQF_C01/c/0/0/0",
        ):
            saved = target.read_bytes()
            target.write_bytes(saved[:-1])
            with patch.object(series_writer, "_write_slot", side_effect=AssertionError("wrote before preflight")):
                with StoredScanChecks().assertRaisesRegex(ValueError, "completion evidence"):
                    build_time_series(sources, dest)
            target.write_bytes(saved)
            print("Preflight rejected damage to", target.relative_to(dest), flush=True)


if __name__ == "__main__":
    clean = Path(sys.argv[1])
    if len(sys.argv) == 2:
        audit(clean)
    elif sys.argv[2] == "--damage":
        check_damage(clean)
    else:
        reference = snapshot(clean)
        for arg in sys.argv[2:]:
            other = snapshot(Path(arg))
            if other != reference:
                difference = [str(k) for k in set(other) | set(reference) if other.get(k) != reference.get(k)]
                raise ValueError(f"{arg} differs from clean output in {len(difference)} files: {difference[:5]}")
            print(arg, len(other), "files byte-identical to the independently audited clean build", flush=True)
