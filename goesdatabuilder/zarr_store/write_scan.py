"""Single-source, packed ABI preservation in a new local Zarr v3 store."""

import re
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import xarray as xr
import zarr

from goesdatabuilder.abi_netcdf import CF_LINKS, NATIVE_FIELDS, open_abi_netcdf, source_revision
from goesdatabuilder.observation_catalog import inspect_packed_scan

from .encoding import normalize_encoding, options


def _rename_time(attrs: dict, *, reverse: bool = False) -> dict:
    """Translate CF references between the original scan and time series."""
    old, new = ("time", "t") if reverse else ("t", "time")
    result = attrs.copy()
    for key in CF_LINKS:
        if key in attrs:
            result[key] = " ".join(new if ref == old else ref for ref in attrs[key].split())
    if "cell_methods" in attrs:
        result["cell_methods"] = re.sub(rf"\b{old}(?=\s*:)", new, attrs["cell_methods"])
    return result


def _metadata(raw: xr.Dataset, decoded: xr.Dataset) -> xr.Dataset:
    # xarray handles the CF encoding of scalar and floating-point fill values.
    variables = {}
    for name, var in raw.variables.items():
        if name in NATIVE_FIELDS:
            continue
        if name in ("x", "y"):
            # JSON does not preserve the float32 type of the scale and offset.
            # Keep exact decoded centres and the original packed coordinates.
            variables[f"packed_{name}"] = var
            variables[name] = decoded.variables[name]
            continue
        if name in ("t", "time_bounds") or "t" in var.attrs.get("coordinates", "").split():
            var = var.set_dims(("time", *var.dims))
        var = var.copy(deep=False)
        var.attrs = _rename_time(var.attrs)
        variables["time" if name == "t" else name] = var
    metadata = xr.Dataset(variables).drop_encoding()
    for var in metadata.variables.values():
        if "_FillValue" not in var.attrs:
            var.encoding["_FillValue"] = None
    return metadata


def _create_fields(group: zarr.Group, fields: dict, count: int, encoding: dict | None = None) -> None:
    """Use the same signed schema for the one-scan and preallocated writers."""
    layout = normalize_encoding(encoding)
    for name in fields:
        shape, dtype, attrs = fields[name]
        ny, nx = shape
        group.create_array(
            name,
            shape=(count, ny, nx),
            dtype=dtype,
            attributes={
                k: v.tolist() if isinstance(v, np.ndarray | np.generic) else v for k, v in _rename_time(attrs).items()
            },
            dimension_names=["time", "y", "x"],
            **options(layout),
            fill_value=0,
        )


def _field_definitions(raw: xr.Dataset) -> dict:
    return {name: (raw[name].shape, raw[name].dtype, raw[name].attrs.copy()) for name in NATIVE_FIELDS}


def _write_field(group: zarr.Group, field: xr.DataArray, slot: int) -> zarr.Array:
    """Write an entire native field to one fixed slot without geographic codecs."""
    array = group[field.name]
    # A transposed full disk has the same shape. Reject it before Zarr can
    # broadcast or convert the input, or interpret a negative slot from the end.
    if (
        field.dims != ("y", "x")
        or array.metadata.dimension_names != ("time", "y", "x")
        or field.shape != array.shape[1:]
        or field.dtype != array.dtype
        or not 0 <= slot < array.shape[0]
    ):
        raise ValueError(f"Incompatible packed field or slot for {field.name}")
    height = (array.shards or array.chunks)[1]
    for start in range(0, field.sizes["y"], height):
        rows = slice(start, start + height)
        array[slot, rows, :] = field.isel(y=rows).values
    return array


def _check_destination(dest: Path) -> None:
    if dest.exists() or dest.is_symlink():
        raise FileExistsError(dest)
    if any(
        (parent / marker).exists()
        for parent in dest.resolve().parents
        for marker in ("zarr.json", ".zgroup", ".zarray")
    ):
        raise ValueError("Choose a destination outside existing Zarr stores")
    dest.parent.mkdir(parents=True, exist_ok=True)


def write_native_scan(
    source: str | Path,
    destination: str | Path,
    *,
    expected_sha256: str | None = None,
    expected_observation_id: str | None = None,
) -> Path:
    """Write one full scan to a new, standalone local Zarr group.

    Parameters
    ----------
    source, destination : str or Path
        Local NetCDF file and a new output path. Existing stores are protected.
    expected_sha256, expected_observation_id : str, optional
        Require a matching byte revision or observation identity, respectively.

    Returns
    -------
    pathlib.Path
        Group containing all band pairs at time position zero. Open it with
        xarray.open_zarr. Orbital queries require a published collection.
    """
    if "://" in str(source) or "://" in str(destination):
        raise ValueError("Expected local source and destination paths")
    source = Path(source)
    dest = Path(destination)
    _check_destination(dest)
    with TemporaryDirectory(dir=dest.parent, prefix=".native-") as tmp:
        staged = Path(tmp) / "scan"
        with source_revision(source) as (digest, _):
            if expected_sha256 is not None and digest != expected_sha256:
                raise ValueError("Source SHA-256 mismatch")
            with open_abi_netcdf(source) as raw:
                if expected_observation_id is not None and raw.attrs.get("id") != expected_observation_id:
                    raise ValueError("Source observation ID mismatch")
                decoded, inspection = inspect_packed_scan(raw, source_sha256=digest)
                metadata = _metadata(raw, decoded)
                metadata.attrs = dict(raw.attrs, source_sha256=digest, inspection_issues=inspection["issues"])
                metadata.to_zarr(staged, mode="w-", zarr_format=3, consolidated=False)
                with zarr.storage.LocalStore(staged) as store:
                    group = zarr.open_group(store, mode="r+")
                    _create_fields(group, _field_definitions(raw), 1)
                    for name in NATIVE_FIELDS:
                        _write_field(group, raw[name], 0)
        if dest.exists() or dest.is_symlink():
            raise FileExistsError(dest)
        staged.rename(dest)
    return dest
