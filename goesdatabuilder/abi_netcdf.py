"""Identity, field declarations and fixed-grid checks for packed ABI observations."""

import hashlib
import json
import re
from collections.abc import Iterator
from contextlib import contextmanager
from os import PathLike
from pathlib import Path

import numpy as np
import xarray as xr

PROMOTED_ATTRS = {
    # Identity
    "id": "observation_id",
    "dataset_name": "dataset_name",
    "naming_authority": "naming_authority",
    # Satellite/Instrument
    "platform_ID": "platform_id",
    "orbital_slot": "orbital_slot",
    "instrument_type": "instrument_type",
    "instrument_ID": "instrument_id",
    # Scene
    "scene_id": "scene_id",
    "timeline_id": "scan_mode",
    "spatial_resolution": "spatial_resolution",
    # Temporal
    "time_coverage_start": "time_coverage_start",
    "time_coverage_end": "time_coverage_end",
    "date_created": "date_created",
    # Production
    "production_site": "production_site",
    "production_environment": "production_environment",
    "production_data_source": "production_data_source",
    "processing_level": "processing_level",
    # Standards
    "Conventions": "conventions",
    "Metadata_Conventions": "metadata_conventions",
    "standard_name_vocabulary": "standard_name_vocabulary",
    # Documentation
    "title": "title",
    "summary": "summary",
    "institution": "institution",
    "project": "project",
    "license": "license",
    "keywords": "keywords",
    "keywords_vocabulary": "keywords_vocabulary",
    "cdm_data_type": "cdm_data_type",
    "iso_series_metadata_id": "iso_series_metadata_id",
}

VALID_ORBITAL_SLOTS = ["GOES-East", "GOES-West", "GOES-Test", "GOES-Storage"]
VALID_PLATFORMS = {"G16", "G17", "G18", "G19"}
VALID_SCENE_IDS = {"Full Disk", "CONUS", "Mesoscale"}

GOES_FILENAME_PATTERN = re.compile(
    r"OR_ABI-L2-MCMIP(?P<scene>[FCM])-M(?P<mode>\d)_G(?P<satellite>\d{2})_s(?P<start>\d{14})_e(?P<end>\d{14})_c(?P<created>\d{14})\.nc"
)

REFLECTANCE_BANDS = list(range(1, 7))
BRIGHTNESS_TEMP_BANDS = list(range(7, 17))
ALL_BANDS = REFLECTANCE_BANDS + BRIGHTNESS_TEMP_BANDS

CF_LINKS = ("coordinates", "bounds", "grid_mapping", "ancillary_variables")
type Bands = list[int] | tuple[int, ...] | None


def normalize_bands(bands: Bands = None) -> list[int]:
    """Return distinct requested band numbers in ascending order, rejecting duplicates."""
    if bands is None:
        return list(ALL_BANDS)
    if (
        not isinstance(bands, (list, tuple))
        or not bands
        or any(type(b) is not int or b not in ALL_BANDS for b in bands)
        or len(set(bands)) != len(bands)
    ):
        raise ValueError("Expected distinct integer bands from 1 through 16")
    return sorted(bands)


def fields_for(bands: Bands = None) -> tuple[str, ...]:
    """Preserve the image and its own categorical quality field together."""
    return tuple(f"{prefix}_C{band:02d}" for band in normalize_bands(bands) for prefix in ("CMI", "DQF"))


NATIVE_FIELDS = fields_for()


@contextmanager
def source_revision(path: Path, *, hash_source: bool = True) -> Iterator[tuple[str | None, int]]:
    """Bracket all reads of a local revision, including any optional byte pass."""
    before = path.stat()
    digest = None
    if hash_source:
        with path.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
    yield digest, before.st_size
    after = path.stat()
    if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
        after.st_dev,
        after.st_ino,
        after.st_size,
        after.st_mtime_ns,
    ):
        raise ValueError(f"Source changed during inspection: {path}")


def open_abi_netcdf(path: str | PathLike, *, engine: str = "netcdf4") -> xr.Dataset:
    """Open an ABI NetCDF file with its original packed values and attributes.

    Parameters
    ----------
    path : str or path-like
        Source file to open. This low-level reader does not validate the scan.
    engine : str, optional
        xarray backend name. Defaults to "netcdf4".

    Returns
    -------
    xarray.Dataset
        File-backed arrays without CF decoding or Dask chunking. Use a context
        manager and load any values needed after exit. Fill codes, signed
        storage and packing coefficients remain available for inspection.
    """
    return xr.open_dataset(path, engine=engine, decode_cf=False, chunks=None, cache=False)


def _check_quality_link(name: str, attrs: dict) -> None:
    expected = f"DQF_{name[-3:]}"
    refs = attrs.get("ancillary_variables", "").split()
    if [v for v in refs if v.startswith("DQF_C")] != [expected]:
        raise ValueError(f"{name} must reference its own quality field {expected}")


def validate_references(ds: xr.Dataset) -> None:
    """Resolve the ABI variable references in a packed or CF-decoded source."""
    for name, var in ds.variables.items():
        for key in CF_LINKS:
            # xarray moves decoded coordinate references into the encoding.
            for ref in var.attrs.get(key, var.encoding.get(key, "")).split():
                if ref not in ds.variables:
                    raise ValueError(f"{name} has a dangling {key} reference to {ref}")
        if name.startswith("CMI_C") and "ancillary_variables" in var.attrs:
            _check_quality_link(name, var.attrs)


def fingerprint(value: object) -> str:
    """Use a deterministic serialization of the header properties being compared."""
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), default=lambda v: v.tolist())
    return hashlib.sha256(encoded.encode()).hexdigest()


def grid_id(raw: xr.Dataset, decoded: xr.Dataset) -> str:
    """Identify ordered scan axes and projection independently of band definitions."""
    axes = {}
    for name in ("x", "y"):
        axis = decoded[name]
        values = np.asarray(axis.values, dtype="<f8")
        axes[name] = (axis.attrs["axis"], axis.attrs["units"], hashlib.sha256(values.tobytes()).hexdigest())
    projection = raw.goes_imager_projection.attrs
    return fingerprint((axes, {k: v for k, v in projection.items() if k != "long_name"}))


def _axis(ds: xr.Dataset, name: str) -> tuple[np.ndarray, np.ndarray]:
    """Read one monotone scan-angle coordinate in file order."""
    axis = ds[name]
    if axis.dims != (name,) or axis.attrs.get("units") != "rad" or axis.attrs.get("axis") != name.upper():
        raise ValueError(f"Expected a native {name} coordinate in radians")
    if "scale_factor" in axis.attrs:
        raise ValueError("Open the dataset with CF decoding enabled")
    values = np.asarray(axis.values, dtype=np.float64)
    steps = np.diff(values)
    if not np.isfinite(values).all() or not steps.size or not (np.all(steps > 0) or np.all(steps < 0)):
        raise ValueError(f"Invalid native {name} axis")
    # A slice preserves the source metadata but renumbers array positions.
    # Verify the full fixed grid before reporting indices as source addresses.
    extent = ds.get(f"{name}_image_bounds")
    # Older ABI headers omit extent units. Accept that omission only after
    # checking both edges and every centre against the radian axis below.
    if extent is not None:
        if extent.attrs.get("units", axis.attrs["units"]) != "rad":
            raise ValueError(f"Expected {name} image bounds in radians")
        edges = np.asarray(extent.values, dtype=np.float64)
        step = float(ds.get(f"packed_{name}", axis).encoding["scale_factor"])
    else:
        # The decoded orbital view keeps these on the coordinate itself
        # so ds[["CMI_C13", "DQF_C13"]] retains the original extent.
        edges = np.asarray(axis.attrs.get("image_bounds"), dtype=np.float64)
        step = float(axis.attrs.get("scan_angle_step", np.nan))
    if edges.shape != (2,) or not np.isfinite(edges).all() or not np.isfinite(step):
        raise ValueError(f"Invalid {name} image bounds")
    expected = edges[0] + (np.arange(values.size) + 0.5) * step
    # The original ABI scan angles are decoded by two float32 operations.
    tolerance = 2 * np.spacing(np.float32(np.max(np.abs(edges))))
    if abs(edges[0] + values.size * step - edges[1]) > tolerance or not np.allclose(
        values, expected, rtol=0, atol=tolerance
    ):
        raise ValueError(f"Expected the full native {name} axis in file order")
    return values, edges


def _validate_source(raw: xr.Dataset, decoded: xr.Dataset) -> None:
    """Check the declarations required to bind this scan, without filtering pixels."""
    name = raw.attrs.get("dataset_name", "")
    match = GOES_FILENAME_PATTERN.fullmatch(name)
    if not match or match["scene"] != "F" or raw.attrs.get("scene_id") != "Full Disk":
        raise ValueError("Expected an ABI-L2-MCMIPF full disk source")
    if not raw.attrs.get("id") or raw.attrs.get("platform_ID") != f"G{match['satellite']}":
        raise ValueError("Missing observation identity or inconsistent platform")
    instrument = raw.attrs.get("instrument_type", "")
    if not raw.attrs.get("instrument_ID") or not (
        "ABI" in instrument or instrument == "GOES R Series Advanced Baseline Imager"
    ):
        raise ValueError("Missing or inconsistent ABI instrument identity")
    if raw["t"].ndim or raw.t.attrs.get("bounds") != "time_bounds" or raw.time_bounds.shape != (2,):
        raise ValueError("Expected one observation time and two scan bounds")
    for axis in ("x", "y"):
        _axis(decoded, axis)
    projection = raw["goes_imager_projection"].attrs
    if projection.get("grid_mapping_name") != "geostationary":
        raise ValueError("Expected a geostationary projection")
    for key in (
        "perspective_point_height",
        "semi_major_axis",
        "semi_minor_axis",
        "longitude_of_projection_origin",
        "latitude_of_projection_origin",
        "sweep_angle_axis",
    ):
        if key not in projection:
            raise ValueError(f"Missing projection parameter {key}")
    validate_references(raw)
    for name in NATIVE_FIELDS:
        var = raw[name]
        attrs = var.attrs
        if var.dims != ("y", "x") or attrs.get("grid_mapping") != "goes_imager_projection":
            raise ValueError(f"Invalid grid for {name}")
        band = name[-3:]
        coords = {"t", "x", "y", f"band_id_{band}", f"band_wavelength_{band}"}
        if not coords.issubset(attrs.get("coordinates", "").split()):
            raise ValueError(f"Incomplete coordinate references for {name}")
        if var.dtype.kind != "i" or attrs.get("_Unsigned") != "true":
            raise ValueError(f"Expected signed storage with the unsigned convention for {name}")
        required = {"units", "valid_range", "_FillValue", "_Unsigned"}
        if name.startswith("CMI"):
            # The planner and writer reuse this scalar after validation.
            band_id = raw.variables[f"band_id_{band}"]
            if band_id.size != 1 or band_id.load().values.item() != int(band[1:]):
                raise ValueError(f"Inconsistent band ID for {name}")
            required.update(("scale_factor", "add_offset", "cell_methods", "ancillary_variables"))
        else:
            required.update(("flag_values", "flag_meanings"))
        if missing := required.difference(attrs):
            raise ValueError(f"{name} is missing {sorted(missing)}")
        if name.startswith("DQF"):
            flags = np.asarray(attrs["flag_values"])
            if (
                flags.ndim != 1
                or not flags.size
                or flags.dtype.kind not in "iu"
                or np.unique(flags).size != flags.size
                or flags.size != len(attrs["flag_meanings"].split())
                or attrs["_FillValue"] in flags
            ):
                raise ValueError(f"Invalid flag vocabulary for {name}")
