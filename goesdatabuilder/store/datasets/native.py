"""Single-source, packed ABI preservation in a new local Zarr v3 store."""

import re
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import xarray as xr

from goesdatabuilder.data.goes.multicloudcatalog import GOESMetadataCatalog
from goesdatabuilder.data.goes.native import CF_LINKS, NATIVE_FIELDS, open_source, source_revision
from goesdatabuilder.store.zarrstore import ZarrStoreBuilder


def _rename_time(attrs: dict) -> dict:
    """Update CF references without editing free text or other variable names."""
    result = attrs.copy()
    for key in CF_LINKS:
        if key in attrs:
            result[key] = " ".join("time" if ref == "t" else ref for ref in attrs[key].split())
    if "cell_methods" in attrs:
        result["cell_methods"] = re.sub(r"\bt(?=\s*:)", "time", attrs["cell_methods"])
    return result


def _write_metadata(raw: xr.Dataset, decoded: xr.Dataset, path: Path, digest: str, issues: list[str]) -> None:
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
    attrs = dict(raw.attrs, source_sha256=digest, inspection_issues=issues)
    metadata = xr.Dataset(variables, attrs=attrs).drop_encoding()
    for var in metadata.variables.values():
        if "_FillValue" not in var.attrs:
            var.encoding["_FillValue"] = None
    metadata.to_zarr(path, mode="w-", zarr_format=3, consolidated=False)


def _write_fields(raw: xr.Dataset, path: Path) -> None:
    # One slot, one row of spatial chunks at a time. Never pass the signed
    # science values through the geographic store's scale/offset codecs.
    with ZarrStoreBuilder.from_existing(path, store={"type": "local"}) as store:
        for name in NATIVE_FIELDS:
            field = raw[name]
            attrs = {
                k: v.tolist() if isinstance(v, np.ndarray | np.generic) else v
                for k, v in _rename_time(field.attrs).items()
            }
            ny, nx = field.shape
            block = min(452, ny)
            store.create_array(
                name,
                (1, ny, nx),
                field.dtype,
                attrs=attrs,
                dimension_names=["time", "y", "x"],
                chunks=(1, block, min(452, nx)),
                fill_value=0,
            )
            for start in range(0, ny, block):
                rows = slice(start, min(ny, start + block))
                store.write_array(name, field.isel(y=rows).values, selection=(0, rows, slice(None)))


def build_native(
    source: str | Path,
    destination: str | Path,
    *,
    expected_sha256: str | None = None,
    expected_observation_id: str | None = None,
) -> Path:
    """Preserve one NetCDF revision at slot zero in a new local native store.

    An explicit destination is mandatory. The geographic configuration, mesh
    and weights are unused. A failed build leaves existing stores untouched.
    """
    if "://" in str(source) or "://" in str(destination):
        raise ValueError("Expected local source and destination paths")
    source = Path(source)
    dest = Path(destination)
    if dest.exists() or dest.is_symlink():
        raise FileExistsError(dest)
    if any(
        (parent / marker).exists()
        for parent in dest.resolve().parents
        for marker in ("zarr.json", ".zgroup", ".zarray")
    ):
        raise ValueError("Choose a destination outside existing Zarr stores")
    dest.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=dest.parent, prefix=".native-") as tmp:
        staged = Path(tmp) / "scan"
        with source_revision(source) as (digest, _):
            if expected_sha256 is not None and digest != expected_sha256:
                raise ValueError("Source SHA-256 mismatch")
            with open_source(source) as raw:
                if expected_observation_id is not None and raw.attrs.get("id") != expected_observation_id:
                    raise ValueError("Source observation ID mismatch")
                decoded, inspection = GOESMetadataCatalog().inspect_native(raw, source_sha256=digest)
                _write_metadata(raw, decoded, staged, digest, inspection["issues"])
                _write_fields(raw, staged)
        if dest.exists() or dest.is_symlink():
            raise FileExistsError(dest)
        staged.rename(dest)
    return dest
