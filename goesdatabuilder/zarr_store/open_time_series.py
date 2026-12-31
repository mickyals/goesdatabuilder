"""Open prepared groups or a published orbital time series through xarray."""

import json
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

from goesdatabuilder.abi_netcdf import (
    NATIVE_FIELDS,
    VALID_ORBITAL_SLOTS,
    Bands,
    _axis,
    fields_for,
    grid_id,
    open_abi_netcdf,
    source_revision,
)
from goesdatabuilder.observation_catalog import inspect_packed_scan

from .build_time_series import _PACKING, _check_membership, _compatibility, _preflight
from .publication_index import Location, VerifiedStore, east_platform, entries
from .publish_generation import Publication, _current
from .write_scan import _rename_time


def _group_view(
    raw: xr.Dataset,
    selection: slice | np.ndarray = slice(None),
    bands: Bands = None,
    *,
    decode_cf: bool = True,
) -> xr.Dataset:
    """Apply membership and band selection once, restoring packing types only when decoding."""
    present = [name for name in NATIVE_FIELDS if name in raw]
    wanted = (
        fields_for(bands) if bands is not None else fields_for([int(n[-2:]) for n in present if n.startswith("CMI_")])
    )
    if missing := set(wanted) - set(present):
        raise ValueError(f"Requested bands absent from this build: {sorted(missing)}")
    selected = raw.drop_vars(set(present) - set(wanted)).isel(time=selection)
    if not decode_cf:
        return selected
    names = [name for name in present if name.startswith("CMI_")]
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
        if name not in selected:
            continue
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
    destination: str | Path, *, bands: Bands = None, chunks: dict | None = None, decode_cf: bool = True
) -> Iterator[dict[str, xr.Dataset]]:
    """Open an unpublished local candidate as one xarray view per compatible group.

    Verify the encoded native commitments before yielding lazy scientific
    arrays. A prepared position can differ from its physical slot. Use the
    source_sha256 variable to recover that binding in the manifest. Pass
    chunks={} to use Dask with stored chunks, including the string metadata.
    Keep the candidate unchanged for the duration of the context.

    Yields
    ------
    dict of str to xarray.Dataset
        Eligible observations keyed by compatible group, including groups
        with zero eligible times. Omit bands for all stored pairs. Use
        decode_cf=False for packed codes and original fill declarations.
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
            views[group] = _group_view(native, selection, bands, decode_cf=decode_cf)
        yield views


@contextmanager
def open_published_groups(
    root: Publication, *, bands: Bands = None, chunks: dict | None = None, decode_cf: bool = True
) -> Iterator[tuple[Location, dict[str, xr.Dataset]]]:
    """Open all compatible groups from one published generation.

    Use bands to select pairs, chunks={} for stored Dask chunks and
    decode_cf=False for packed codes. Indexed reads verify encoded objects
    on demand. Keep any caller-supplied store open through computation.

    Yields
    ------
    tuple
        Pinned Path or StorePath and a mapping of group IDs to eligible
        xarray datasets. Read provenance from the same generation and
        compute lazy results inside the context.
    """
    dest, index = _current(root)
    if index is None:
        with open_prepared_groups(dest, bands=bands, chunks=chunks, decode_cf=decode_cf) as groups:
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
            groups[key] = _group_view(ds, selection, bands, decode_cf=decode_cf)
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
    definitions = {}
    for key, ds in groups.items():
        grid = ds.attrs["grid_id"]
        if grid_id(ds, ds) != grid or (parts and grid != parts[0].attrs["grid_id"]):
            raise ValueError(f"Incompatible native geometry in {slot}. Use open_published_groups to inspect each grid.")
        # Keep the coordinates that apply to this view. Per-group ancillary
        # metadata remains accessible through the pinned group_id(time).
        coords = ["observation_id", "source_sha256", "dataset_name", "time_bounds", "goes_imager_projection"]
        names = [name for name in NATIVE_FIELDS if name in ds]
        if parts and set(names) != set(parts[0].data_vars):
            raise ValueError("Incompatible band sets")
        definitions[key] = {
            name: {
                "flag_values": np.asarray(ds[name].attrs["flag_values"]).tolist(),
                "flag_meanings": ds[name].attrs["flag_meanings"],
            }
            for name in names
            if name.startswith("DQF_")
        }
        part = ds[[*names, *coords]].reset_coords(drop=True).set_coords(coords)
        if part[names[0]].chunks is None and part.sizes["time"]:
            layout = ds[names[0]].encoding
            chunks = layout.get("shards")
            part = part.chunk(
                dict(zip(("time", "y", "x"), chunks, strict=True)) if chunks else layout["preferred_chunks"]
            )
        part = part.assign_coords(platform_id=ds.platform_id, group_id=("time", np.repeat(key, ds.sizes["time"])))
        for dim in ("x", "y"):
            _, edges = _axis(ds, dim)
            part[dim].attrs.update(
                image_bounds=tuple(edges), scan_angle_step=ds.get(f"packed_{dim}", ds[dim]).encoding["scale_factor"]
            )
        for name in names:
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
    result.attrs = {"quality_definitions": definitions, "orbital_slot": slot, "grid_id": parts[0].attrs["grid_id"]}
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


def _indexed_view(stack: ExitStack, dest: Location, index: dict, slot: str, bounds: tuple, bands: Bands) -> xr.Dataset:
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
        ds = _group_view(raw, selection, bands)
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


def open_goes(
    store: Publication,
    *,
    orbital_slot: str,
    time: slice | None = None,
    bands: Bands = None,
    expected_generation: str | None = None,
) -> xr.Dataset:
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
    bands : list of int, optional
        Read only these pairs. Omission selects all pairs stored by the build.
    expected_generation : str, optional
        Require this generation name when resolving a recipe.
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

    Raises
    ------
    ValueError
        For invalid selections, incompatible grids or a generation mismatch.
        Verification of a damaged indexed object can fail later, when a
        selection is loaded or computed.
    """
    if orbital_slot not in VALID_ORBITAL_SLOTS:
        raise ValueError(f"Unknown orbital slot: {orbital_slot}")
    with ExitStack() as stack:
        bounds = _bounds(time)
        generation, index = _current(store, expected_generation=expected_generation)
        if index is None:
            groups = stack.enter_context(open_prepared_groups(generation, bands=bands, chunks={}))
            result = _orbital_view(groups, orbital_slot)
            if time is not None:
                result = result.sel(time=time)
        else:
            result = _indexed_view(stack, generation, index, orbital_slot, bounds, bands)
        result.attrs["generation"] = str(generation) if isinstance(generation, Path) else index["prepared_sha256"]
        result.set_close(stack.pop_all().close)
        return result


@contextmanager
def open_native_scan(path: str | Path, *, bands: Bands = None) -> Iterator[xr.Dataset]:
    """Open one original as a decoded native time series of length one.

    Parameters
    ----------
    path : str or Path
        Local full-disk NetCDF file. The reader computes its byte digest.
    bands : list of int, optional
        ABI bands to expose with their quality fields. Defaults to all 16.

    Yields
    ------
    xarray.Dataset
        Lazy fields on (time, y, x), scan bounds, projection and source
        identity. No preparation or orbital selection is applied. Compute
        any required data before leaving the context.
    """
    with source_revision(Path(path)) as (digest, _), open_abi_netcdf(path) as raw:
        decoded, record = inspect_packed_scan(raw, source_sha256=digest)
        grid, group = _compatibility(raw, decoded)
        attrs = record["global_attrs"]
        names = fields_for(bands)
        ds = decoded[[*names, "time_bounds"]].drop_vars("t")
        ds = ds.chunk(decoded[names[0]].encoding.get("preferred_chunks", {"y": 452, "x": 452}))
        ds = ds.expand_dims(time=[decoded.t.values])
        ds.time.attrs = decoded.t.attrs.copy()
        for key in ("goes_imager_projection", "x_image_bounds", "y_image_bounds"):
            ds[key] = decoded.variables[key]
        for name in names:
            ds[name].attrs = _rename_time({k: v for k, v in ds[name].attrs.items() if not k.startswith("percent_")})
        for key in ("observation_id", "source_sha256", "dataset_name", "platform_id"):
            ds[key] = ("time", [attrs[key]])
        ds.attrs = {"grid_id": grid}
        yield _combine({group: ds}, attrs["orbital_slot"])
