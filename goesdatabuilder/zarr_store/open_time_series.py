"""Open prepared groups or a published orbital time series through xarray."""

import json
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path

import numpy as np
import xarray as xr

from goesdatabuilder.abi_netcdf import NATIVE_FIELDS, VALID_ORBITAL_SLOTS, _axis, grid_id

from .build_time_series import _check_membership, _preflight
from .publish_generation import _current


@contextmanager
def open_prepared_groups(
    destination: str | Path, *, chunks: dict | None = None, decode_cf: bool = True
) -> Iterator[dict[str, xr.Dataset]]:
    """Open an unpublished local candidate as one xarray view per compatible group.

    Verify the encoded native commitments before yielding lazy scientific
    arrays. A prepared position can differ from its physical slot. Use the
    source_sha256 variable to recover that binding in the manifest. Pass
    chunks={} to use Dask with stored chunks, including the string metadata.
    Keep the candidate unchanged for the duration of the context.
    """
    dest = Path(destination)
    if dest.is_symlink() or not (dest / "prepared.json").is_file():
        raise ValueError("No prepared membership for this native collection")
    manifest, receipts, _ = _preflight(dest)
    decisions = _check_membership(dest, manifest, receipts)
    with ExitStack() as stack:
        views = {}
        for group, members in manifest["plan"]["groups"].items():
            native = stack.enter_context(
                xr.open_zarr(dest / "groups" / f"{group}.zarr", chunks=chunks, decode_cf=decode_cf, consolidated=False)
            )
            if (
                native.attrs["group_id"] != group
                or native.attrs["grid_id"] != manifest["plan"]["slots"][members[0]]["grid"]
                or native.source_sha256.values.tolist() != members
            ):
                raise ValueError("Native revision order differs from the frozen plan")
            indices = [i for i, key in enumerate(members) if decisions[key]["status"] == "eligible"]
            views[group] = native.isel(time=np.asarray(indices, dtype=np.intp))
        yield views


@contextmanager
def open_published_groups(
    root: str | Path, *, chunks: dict | None = None, decode_cf: bool = True
) -> Iterator[tuple[Path, dict[str, xr.Dataset]]]:
    """Yield one pinned generation directory and its prepared xarray groups.

    Use the directory for catalogue and provenance reads in the same context.
    A later publication affects only new opens. Compute lazy results before exit.
    """
    dest = _current(Path(root).absolute())
    with open_prepared_groups(dest, chunks=chunks, decode_cf=decode_cf) as groups:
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
            raise ValueError(f"Incompatible native geometry in {slot}. Inspect open_published_groups groups.")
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

    Parameters
    ----------
    store : str or Path
        Local publication root containing CURRENT.json. Each open verifies the
        encoded commitments and pins one generation for all subsequent reads.
    orbital_slot : str
        Declared orbital slot, for example "GOES-East". East follows G16 before
        2025-04-07 15:10 UTC, then G19, by observation time.

    Returns
    -------
    xarray.Dataset
        Decoded measurements and flags on (time, y, x). Use a context manager
        and compute selections before exit.

    Representation invariants
    -------------------------
    Axis order and projection are common to every scan. The same permutation
    orders fields, scan bounds, platform, observation, digest and group keys.
    Missing times stay absent. Resolve field definitions using the pinned
    generation and group_id at the selected time.
    """
    if orbital_slot not in VALID_ORBITAL_SLOTS:
        raise ValueError(f"Unknown orbital slot: {orbital_slot}")
    with ExitStack() as stack:
        generation, groups = stack.enter_context(open_published_groups(store, chunks={}))
        result = _orbital_view(groups, orbital_slot)
        result.attrs["generation"] = str(generation)
        result.set_close(stack.pop_all().close)
        return result
