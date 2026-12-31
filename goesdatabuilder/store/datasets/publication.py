"""Publish a verified native generation on a bounded local POSIX filesystem."""

import hashlib
import json
import os
import re
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path

import netCDF4
import numpy as np
import xarray as xr

from goesdatabuilder.data.goes.multicloudcatalog import _disk_metadata
from goesdatabuilder.data.goes.multicloudconstants import BRIGHTNESS_TEMP_BANDS, VALID_ORBITAL_SLOTS
from goesdatabuilder.data.goes.native import NATIVE_FIELDS, _axis, grid_id, source_revision

from .native import _rename_time
from .native_collection import (
    Inventory,
    _check_catalog,
    _check_membership,
    _coordinator,
    _Header,
    _plan,
    _preflight,
    _slot_catalog,
    _sync,
    _write_json,
    open_prepared_collection,
)


def _generation(root: Path, name: str) -> Path:
    if os.name != "posix":
        raise OSError("Publication requires a local POSIX directory")
    if not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", name):
        raise ValueError("Expected a single generation name")
    dest = root / "generations" / name
    for directory in (root, dest.parent, dest):
        if directory.is_symlink() or not directory.is_dir():
            raise ValueError(f"Expected a local directory without links: {directory}")
    return dest.resolve(strict=True)


def _record(dest: Path) -> dict:
    index = dest / "prepared.json"
    if index.is_symlink() or not index.is_file():
        raise ValueError("No prepared membership for this generation")
    return {"format": 1, "generation": dest.name, "prepared_sha256": hashlib.sha256(index.read_bytes()).hexdigest()}


def _current(root: Path) -> Path:
    """Read the pointer exactly once. Subsequent opens use only this physical path."""
    path = root / "CURRENT.json"
    if path.is_symlink() or not path.is_file():
        raise ValueError("No published collection")
    record = json.loads(path.read_bytes())
    if not isinstance(record, dict):
        raise ValueError("Invalid publication pointer")
    dest = _generation(root, record.get("generation"))
    seal = dest / "verified.json"
    if record != _record(dest) or seal.is_symlink() or not seal.is_file() or json.loads(seal.read_bytes()) != record:
        raise ValueError("Published generation differs from its verification record")
    return dest


def _check_chunks(path: Path, group: xr.Dataset) -> None:
    """Missing chunks can decode as genuine zeros. Check their physical addresses."""
    ny, nx = group.sizes["y"], group.sizes["x"]
    cy, cx = min(ny, 452), min(nx, 452)
    keys = {
        f"{k}/{i}/{j}"
        for k in range(group.sizes["time"])
        for i in range((ny + cy - 1) // cy)
        for j in range((nx + cx - 1) // cx)
    }
    for name in NATIVE_FIELDS:
        root = path / name / "c"
        if (
            group[name].encoding["chunks"] != (1, cy, cx)
            or {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()} != keys
        ):
            raise ValueError(f"Unexpected chunk layout for {path.name} {name}")


def _verify_slot(group: xr.Dataset, slot: int, digest: str, header: _Header, dest: Path) -> bool:
    """Reopen signed NetCDF codes independently of the writer and check every native pair."""
    actual = group.isel(time=slice(slot, slot + 1)).drop_vars(NATIVE_FIELDS)
    actual.attrs = {}
    if not actual.identical(header.metadata):
        raise ValueError(f"Stored axes, time or metadata differ for {digest}")
    record = header.record
    _disk_metadata(record, header.navigation, group.attrs["grid_id"])
    with source_revision(header.path) as (revision, _), netCDF4.Dataset(header.path, "r") as source:
        if revision != digest:
            raise ValueError(f"Source changed during verification for {digest}")
        source.set_auto_maskandscale(False)
        for stats in record["band_statistics"]:
            band = stats["band"]
            cmi, dqf = source[f"CMI_C{band:02d}"], source[f"DQF_C{band:02d}"]
            pair = []
            for field in (cmi, dqf):
                name = field.name
                shape, dtype, attrs = header.fields[name]
                data = group[name]
                if (
                    data.dims != ("time", "y", "x")
                    or data.shape != (group.sizes["time"], *shape)
                    or data.dtype != dtype
                ):
                    raise ValueError(f"Stored field definition differs for {digest} {name}")
                try:
                    np.testing.assert_equal(data.attrs, _rename_time(attrs), err_msg=name)
                except AssertionError as error:
                    raise ValueError(f"Stored field attributes differ for {digest} {name}") from error
                field.set_var_chunk_cache(size=4 * 1024 * 1024)
                raw = field[:]
                if not np.array_equal(data[slot].values, raw):
                    raise ValueError(f"Stored codes differ from source for {digest} {name}")
                pair.append(raw)
            # Count each declared, non-fill flag independently of the writer's
            # stripe mask. Include exclusions in the same source comparison.
            x, q = pair
            flags = set(dqf.flag_values) - {dqf._FillValue}
            missing = x == cmi._FillValue
            missing_q = np.count_nonzero(q == dqf._FillValue)
            valid = sum(np.count_nonzero(q == f) for f in flags)
            stats.update(
                joint_observed_count=sum(np.count_nonzero((q == f) & ~missing) for f in flags),
                cmi_missing_count=np.count_nonzero(missing),
                dqf_missing_count=missing_q,
                dqf_undeclared_count=q.size - missing_q - valid,
            )
    _check_catalog(dest / "catalog" / digest, _slot_catalog(record))
    return all(
        stats["joint_observed_count"] > 0
        for stats in record["band_statistics"]
        if stats["band"] in BRIGHTNESS_TEMP_BANDS
    )


def publish_collection(root: str | Path, generation: str, *, sources: Inventory) -> Path:
    """Verify a prepared generation against its local originals and switch CURRENT.json.

    Build into root/generations/<generation> first. Keep that directory and all
    previously published generations unchanged. The atomic rename is the reader
    transition. A failed directory sync after rename can leave the new pointer
    visible, so inspect it before retrying. No generation is deleted.
    """
    root = Path(root).absolute()
    dest = _generation(root, generation)
    current = root / "CURRENT.json"
    seal = dest / "verified.json"
    with _coordinator(root), _coordinator(dest):
        previous = _current(root) if current.exists() or current.is_symlink() else None
        record = _record(dest)
        headers = {}
        plan = _plan(sources, None, headers)
        manifest, receipts, _ = _preflight(dest, plan)
        decisions = _check_membership(dest, manifest, receipts)
        if seal.exists() and json.loads(seal.read_bytes()) != record:
            raise ValueError("Verified generation changed")
        if previous == dest:
            _sync(root)
            return dest
        for key, members in plan["groups"].items():
            path = dest / "groups" / f"{key}.zarr"
            with xr.open_zarr(path, chunks=None, decode_cf=False, consolidated=False) as group:
                grid = plan["slots"][members[0]]["grid"]
                if group.attrs != {"group_id": key, "grid_id": grid} or group.sizes["time"] != len(members):
                    raise ValueError(f"Unexpected native group {key}")
                _check_chunks(path, group)
                for slot, digest in enumerate(members):
                    eligible = _verify_slot(group, slot, digest, headers[digest], dest)
                    if eligible != (decisions[digest]["status"] == "eligible"):
                        raise ValueError(f"Prepared selection differs from source support for {digest}")
        if _record(dest) != record:
            raise ValueError("Prepared membership changed during verification")
        if not seal.exists():
            _write_json(seal, record)
        _sync(dest)
        _sync(dest.parent)
        _sync(root)
        _write_json(current, record)
    return dest


@contextmanager
def open_published_collection(
    root: str | Path, *, chunks: dict | None = None, decode_cf: bool = True
) -> Iterator[tuple[Path, dict[str, xr.Dataset]]]:
    """Yield one pinned generation directory and its prepared xarray groups.

    Use the directory for catalogue and provenance reads in the same context.
    A later publication affects only new opens. Compute lazy results before exit.
    """
    dest = _current(Path(root).absolute())
    with open_prepared_collection(dest, chunks=chunks, decode_cf=decode_cf) as groups:
        yield dest, groups


_EAST_SWITCH = np.datetime64("2025-04-07T15:10:00", "ns")


def _orbital_view(groups: dict[str, xr.Dataset], slot: str) -> xr.Dataset:
    """Select prepared revisions before combining decoded fields on one fixed grid."""
    parts = []
    for key, ds in groups.items():
        # The original per-scan declarations survive even when the same
        # satellite moves between slots. Never infer a slot from longitude.
        headers = [json.loads(value)["global"] for value in ds.source_attributes.values]
        if any(h.get("orbital_slot") not in VALID_ORBITAL_SLOTS for h in headers):
            raise ValueError(f"Missing or invalid orbital slot in {key}")
        keep = np.asarray([h["orbital_slot"] == slot for h in headers], dtype=bool)
        if not keep.any():
            continue
        platform = np.asarray([h["platform_ID"] for h in headers])
        if slot == "GOES-East":
            keep &= platform == np.where(ds.time.values < _EAST_SWITCH, "G16", "G19")
            # Keep an empty template only until a contributing scan exists.
            if parts and not keep.any():
                continue
            if parts and not parts[0].sizes["time"]:
                parts.clear()

        grid = ds.attrs["grid_id"]
        if grid_id(ds, ds) != grid or (parts and grid != parts[0].attrs["grid_id"]):
            raise ValueError(f"Incompatible native geometry in {slot}. Inspect open_published_collection groups.")
        # Keep the coordinates that apply to this view. Per-group ancillary
        # metadata remains accessible through the pinned group_id(time).
        coords = ["observation_id", "source_sha256", "dataset_name", "time_bounds", "goes_imager_projection"]
        part = ds[[*NATIVE_FIELDS, *coords]].reset_coords(drop=True).set_coords(coords)
        part = part.isel(time=np.flatnonzero(keep)).assign_coords(
            platform_id=("time", platform[keep]), group_id=("time", np.repeat(key, keep.sum()))
        )
        for dim in ("x", "y"):
            _, edges = _axis(ds, dim)
            part[dim].attrs.update(
                image_bounds=tuple(edges), scan_angle_step=ds[f"packed_{dim}"].encoding["scale_factor"]
            )
        for name in NATIVE_FIELDS:
            field = part[name]
            if parts and any(
                field.attrs.get(k) != parts[0][name].attrs.get(k) for k in ("standard_name", "units", "cell_methods")
            ):
                raise ValueError(f"Incompatible decoded quantity in {slot}: {name}")
            # A decoded result must never inherit the first source's packing.
            field.encoding.clear()
            field.attrs.pop("valid_range", None)
        parts.append(part)
    if not parts:
        raise LookupError(f"No prepared observations for {slot}")

    result = xr.concat(
        parts,
        dim="time",
        data_vars="minimal",
        coords="minimal",
        join="exact",
        compat="equals",
        combine_attrs="drop_conflicts",
    ).sortby("time")
    result.attrs = {"orbital_slot": slot, "grid_id": parts[0].attrs["grid_id"]}
    return result


def open_goes(store: str | Path, *, orbital_slot: str) -> xr.Dataset:
    """Open a published orbital slot as a lazy, decoded, time-ordered xarray dataset.

    Use as a context manager and compute selections inside it. Opening verifies
    the whole local generation. East follows G16 before 2025-04-07 15:10 UTC,
    then G19, by observation time. A missing observation stays absent.
    """
    if orbital_slot not in VALID_ORBITAL_SLOTS:
        raise ValueError(f"Unknown orbital slot: {orbital_slot}")
    with ExitStack() as stack:
        generation, groups = stack.enter_context(open_published_collection(store, chunks={}))
        result = _orbital_view(groups, orbital_slot)
        result.attrs["generation"] = str(generation)
        result.set_close(stack.pop_all().close)
        return result
