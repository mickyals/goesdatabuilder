"""Open prepared groups or a published orbital time series through xarray."""

import json
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

from goesdatabuilder.abi_netcdf import NATIVE_FIELDS, VALID_ORBITAL_SLOTS, _axis, grid_id

from .build_time_series import _PACKING, _check_membership, _compatibility, _preflight
from .publication_index import Location, VerifiedStore, east_platform, entries
from .publish_generation import Publication, _current
from .write_scan import _rename_time


def _decode_group(raw: xr.Dataset, selection: slice | np.ndarray = slice(None)) -> xr.Dataset:
    """Restore CMI scalar types before xarray applies the scale and offset."""
    selected = raw.isel(time=selection)
    names = [name for name in NATIVE_FIELDS if name.startswith("CMI_")]
    if "packing_dtypes" in raw.attrs:
        types = raw.attrs["packing_dtypes"]
        if not isinstance(types, dict) or types.keys() != set(names):
            raise ValueError("Incomplete CMI packing declarations")
    else:
        # Older groups stored untyped JSON numbers. Accept the float32
        # interpretation only if the original typed group identity proves it.
        # Use the full header even when the time selection is empty.
        header = raw.isel(time=0, drop=True)
        for name in NATIVE_FIELDS:
            header[name].attrs = _rename_time(header[name].attrs, reverse=True)
        for name in names:
            for key in _PACKING:
                header[name].attrs[key] = np.float32(header[name].attrs[key])
        if _compatibility(header, header)[1] != raw.attrs["group_id"]:
            return xr.decode_cf(selected)
        types = {name: dict.fromkeys(_PACKING, "float32") for name in names}

    for name in names:
        declarations = types[name]
        if not isinstance(declarations, dict) or declarations.keys() != set(_PACKING):
            raise ValueError(f"Invalid packing declarations for {name}")
        attrs = selected[name].attrs
        for key in _PACKING:
            dtype = np.dtype(declarations[key])
            if dtype.kind not in "iuf":
                raise ValueError(f"Invalid packing type for {name}.{key}")
            value = dtype.type(attrs[key])
            if value.item() != attrs[key]:
                raise ValueError(f"Packing type changes the value of {name}.{key}")
            attrs[key] = value
    return xr.decode_cf(selected)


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
                xr.open_zarr(dest / "groups" / f"{group}.zarr", chunks=chunks, decode_cf=False, consolidated=False)
            )
            if (
                native.attrs["group_id"] != group
                or native.attrs["grid_id"] != manifest["plan"]["slots"][members[0]]["grid"]
                or native.source_sha256.values.tolist() != members
            ):
                raise ValueError("Native revision order differs from the frozen plan")
            indices = [i for i, key in enumerate(members) if decisions[key]["status"] == "eligible"]
            selection = np.asarray(indices, dtype=np.intp)
            views[group] = _decode_group(native, selection) if decode_cf else native.isel(time=selection)
        yield views


@contextmanager
def open_published_groups(
    root: Publication, *, chunks: dict | None = None, decode_cf: bool = True
) -> Iterator[tuple[Location, dict[str, xr.Dataset]]]:
    """Yield the pinned generation Path or StorePath and its prepared xarray groups.

    Use the directory for catalogue and provenance reads in the same context.
    A later publication affects only new opens. Compute lazy results before exit.
    """
    dest, index = _current(root)
    if index is None:
        with open_prepared_groups(dest, chunks=chunks, decode_cf=decode_cf) as groups:
            yield dest, groups
        return

    with ExitStack() as stack:
        groups = {}
        for key, _ in entries(dest / "index.bin", index["groups"]):
            store = VerifiedStore(dest, index, key)
            ds = stack.enter_context(
                xr.open_zarr(store, zarr_format=3, chunks=chunks, decode_cf=False, consolidated=False)
            )
            positions = list(entries(store.index_path, store.info["positions"]))
            if (
                ds.attrs["group_id"] != key
                or ds.attrs["grid_id"] != store.info["grid"]
                or ds.source_sha256.values.tolist() != [v[0] for _, v in positions]
            ):
                raise ValueError("Native revision order differs from the publication index")
            selection = np.asarray([i for i, v in positions if v[1]], dtype=np.intp)
            groups[key] = _decode_group(ds, selection) if decode_cf else ds.isel(time=selection)
        yield dest, groups


def _orbital_view(groups: dict[str, xr.Dataset], slot: str) -> xr.Dataset:
    """Select prepared revisions before combining decoded fields on one fixed grid."""
    selected = {}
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
            keep &= platform == east_platform(ds.time.values)
            # Keep an empty template only until a contributing scan exists.
            if selected and not keep.any():
                continue
            if selected and not next(iter(selected.values())).sizes["time"]:
                selected.clear()
        selected[key] = ds.isel(time=np.flatnonzero(keep)).assign_coords(platform_id=("time", platform[keep]))
    return _combine(selected, slot).sortby("time")


def _combine(groups: dict[str, xr.Dataset], slot: str) -> xr.Dataset:
    """Combine compatible quantities and preserve each scan's field-definition reference."""
    parts = []
    for key, ds in groups.items():
        grid = ds.attrs["grid_id"]
        if grid_id(ds, ds) != grid or (parts and grid != parts[0].attrs["grid_id"]):
            raise ValueError(f"Incompatible native geometry in {slot}. Inspect open_published_groups groups.")
        # Keep the coordinates that apply to this view. Per-group ancillary
        # metadata remains accessible through the pinned group_id(time).
        coords = ["observation_id", "source_sha256", "dataset_name", "time_bounds", "goes_imager_projection"]
        part = ds[[*NATIVE_FIELDS, *coords]].reset_coords(drop=True).set_coords(coords)
        if part.CMI_C01.chunks is None and part.sizes["time"]:
            part = part.chunk(ds.CMI_C01.encoding["preferred_chunks"])
        part = part.assign_coords(platform_id=ds.platform_id, group_id=("time", np.repeat(key, ds.sizes["time"])))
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
    )
    result.attrs = {"orbital_slot": slot, "grid_id": parts[0].attrs["grid_id"]}
    return result


def _bounds(time: slice | None) -> tuple[int | None, int | None]:
    """Return closed UTC nanosecond bounds, including the whole final ISO date or hour."""
    if time is None:
        return None, None
    if not isinstance(time, slice) or time.step is not None:
        raise ValueError("Expected a time slice without a step")
    start, stop = time.start, time.stop
    if any(v is not None and pd.isna(pd.Timestamp(v)) for v in (start, stop)):
        raise ValueError("Missing time bound")
    if isinstance(stop, str):
        end = np.datetime64(stop)
        step = np.timedelta64(1, np.datetime_data(end.dtype)[0])
        stop = pd.Timestamp(end + step) - pd.Timedelta(1, "ns")
    return (None if start is None else pd.Timestamp(start).value, None if stop is None else pd.Timestamp(stop).value)


def _indexed_view(stack: ExitStack, dest: Location, index: dict, slot: str, bounds: tuple) -> xr.Dataset:
    """Resolve time before opening arrays or building the selected Dask graph."""
    if index["unknown_orbit"]:
        raise ValueError("Missing or invalid orbital slot in prepared inventory")
    if slot not in index["orbits"]:
        raise LookupError(f"No prepared observations for {slot}")
    template, table = index["orbits"][slot]
    by_group = {}
    for ordinal, (ns, source, group, position, platform) in enumerate(
        entries(dest / "index.bin", table, *bounds, temporal=True)
    ):
        by_group.setdefault(group.hex(), []).append((ordinal, ns, source.hex(), position, platform.decode()))
    if not by_group:
        by_group[template] = []

    groups = {}
    order = []
    for key, rows in by_group.items():
        store = VerifiedStore(dest, index, key)
        raw = stack.enter_context(
            xr.open_zarr(
                store, zarr_format=3, consolidated=False, chunks=None, create_default_indexes=False, decode_cf=False
            )
        )
        ordinals, times, sources, positions, platforms = zip(*rows) if rows else ((),) * 5
        # Contiguous runs need only a slice. A gap in the physical positions
        # (e.g. an excluded scan) needs the exact list, never a filled range.
        selection = slice(0, 0)
        if rows:
            selection = (
                slice(positions[0], positions[-1] + 1)
                if positions[-1] - positions[0] + 1 == len(rows)
                else np.asarray(positions)
            )
        ds = _decode_group(raw, selection)
        if (
            ds.attrs["group_id"] != key
            or ds.attrs["grid_id"] != store.info["grid"]
            or not np.array_equal(ds.time.values, np.asarray(times, dtype="datetime64[ns]"))
            or ds.source_sha256.values.tolist() != list(sources)
        ):
            raise ValueError("Native scan differs from the publication index")
        groups[key] = ds.assign_coords(platform_id=("time", np.asarray(platforms, dtype="U3")))
        order.extend(ordinals)
    result = _combine(groups, slot)
    if len(groups) == 1:
        return result
    # Invert the grouping permutation, retaining ties in publication order.
    inverse = np.empty(len(order), dtype=np.intp)
    inverse[order] = np.arange(len(order))
    return result.isel(time=inverse)


def open_goes(store: Publication, *, orbital_slot: str, time: slice | None = None) -> xr.Dataset:
    """Open a published orbital slot as a lazy, decoded, time-ordered xarray dataset.

    Parameters
    ----------
    store : str, Path, zarr.abc.store.Store or zarr.storage.StorePath
        Local publication root containing CURRENT.json or an immutable Store
        prefix created by copy_generation. Keep the supplied store open
        through computation. Encoded objects are checked as they are read.
    orbital_slot : str
        Declared orbital slot, for example "GOES-East". East follows G16 before
        2025-04-07 15:10 UTC, then G19, by observation time.
    time : slice, optional
        Inclusive UTC observation times. ISO strings may specify partial dates.
        Indexed publications resolve the range before constructing the arrays.
        Omitting it opens the complete orbital time coordinate.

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
        bounds = _bounds(time)
        generation, index = _current(store)
        if index is None:
            groups = stack.enter_context(open_prepared_groups(generation, chunks={}))
            result = _orbital_view(groups, orbital_slot)
            if time is not None:
                result = result.sel(time=time)
        else:
            result = _indexed_view(stack, generation, index, orbital_slot, bounds)
        result.attrs["generation"] = str(generation) if isinstance(generation, Path) else index["prepared_sha256"]
        result.set_close(stack.pop_all().close)
        return result
