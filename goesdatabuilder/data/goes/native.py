"""Source inspection and point reads on the ABI fixed grid, independent of storage."""

import hashlib
import json
from collections.abc import Iterator
from contextlib import contextmanager
from os import PathLike
from pathlib import Path
from typing import TYPE_CHECKING, Any

import numpy as np
import xarray as xr

from .multicloudconstants import ALL_BANDS, GOES_FILENAME_PATTERN

if TYPE_CHECKING:
    from cartopy import crs

CF_LINKS = ("coordinates", "bounds", "grid_mapping", "ancillary_variables")
NATIVE_FIELDS = tuple(f"{prefix}_C{band:02d}" for band in ALL_BANDS for prefix in ("CMI", "DQF"))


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


def open_source(path: str | PathLike, *, engine: str = "netcdf4") -> xr.Dataset:
    """Open one packed source directly. Use as a context manager to own the handle."""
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
    extent = ds[f"{name}_image_bounds"]
    # Older ABI headers omit extent units. Accept that omission only after
    # checking both edges and every centre against the radian axis below.
    if extent.attrs.get("units", axis.attrs["units"]) != "rad" or extent.shape != (2,):
        raise ValueError(f"Expected {name} image bounds in radians")
    edges = np.asarray(extent.values, dtype=np.float64)
    if not np.isfinite(edges).all():
        raise ValueError(f"Invalid {name} image bounds")
    packing = ds.get(f"packed_{name}", axis).encoding
    step = float(packing["scale_factor"])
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


def _projection(p: dict) -> "crs.Geostationary":
    """Build the source ellipsoid and projection for either direction of navigation."""
    from cartopy import crs

    if p["grid_mapping_name"] != "geostationary" or p["latitude_of_projection_origin"] != 0:
        raise ValueError("Expected an equatorial geostationary projection")
    height = float(p["perspective_point_height"])
    globe = crs.Globe(ellipse=None, semimajor_axis=p["semi_major_axis"], semiminor_axis=p["semi_minor_axis"])
    return crs.Geostationary(
        central_longitude=p["longitude_of_projection_origin"],
        satellite_height=height,
        sweep_axis=p["sweep_angle_axis"],
        globe=globe,
    )


def _subsolar_point(time: np.datetime64) -> tuple[float, float]:
    """Approximate subsolar longitude and declination in radians at the UTC scan midpoint.

    US Naval Observatory, Computing Approximate Solar Coordinates and
    Computing Approximate Sidereal Time. Use UTC as an approximation to UT1.
    """
    days = (time - np.datetime64("2000-01-01T12:00:00")) / np.timedelta64(1, "D")
    anomaly = np.deg2rad(357.529 + 0.98560028 * days)
    longitude = np.deg2rad(280.459 + 0.98564736 * days + 1.915 * np.sin(anomaly) + 0.020 * np.sin(2 * anomaly))
    tilt = np.deg2rad(23.439 - 0.00000036 * days)
    declination = np.arcsin(np.sin(tilt) * np.sin(longitude))
    right_ascension = np.arctan2(np.cos(tilt) * np.sin(longitude), np.cos(longitude))
    sidereal = np.deg2rad(15 * ((18.697375 + 24.065709824279 * days) % 24))
    return right_ascension - sidereal, declination


def daylight_counts(decoded: xr.Dataset) -> tuple[int, int]:
    """Count Earth centres and those with the Sun above the geometric horizon.

    Uses one validated full grid, independent of measurements, flags or plotting.
    Invert only a strip at a time to avoid allocating full-disk coordinate meshes.
    """
    attrs = decoded.goes_imager_projection.attrs
    projection = _projection(attrs)
    earth = projection.as_geodetic()
    x, y = (decoded[name].values.astype(np.float64) * attrs["perspective_point_height"] for name in ("x", "y"))
    time = decoded.t.values[()]
    if np.isnat(time):
        raise ValueError("Missing time for solar geometry")
    sun_lon, declination = _subsolar_point(time)
    earth_count = daylight_count = 0
    for start in range(0, y.size, 128):
        xx, yy = np.meshgrid(x, y[start : start + 128])
        points = earth.transform_points(projection, xx, yy, trap=False)
        visible = np.isfinite(points[..., 0]) & np.isfinite(points[..., 1])
        lon, lat = np.deg2rad(points[visible, :2]).T
        cos_zenith = np.sin(lat) * np.sin(declination) + np.cos(lat) * np.cos(declination) * np.cos(lon - sun_lon)
        earth_count += int(lon.size)
        daylight_count += int(np.count_nonzero(cos_zenith > 0))
    if not earth_count:
        raise ValueError("No Earth centres on the declared grid")
    return earth_count, daylight_count


def read_native_point(ds: xr.Dataset, band: int, *, latitude: float, longitude: float) -> dict[str, Any]:
    """Return the nearest native centre per scan axis, with its original quality.

    Use a decoded, full-disk, single-scan NetCDF or native Zarr dataset.
    Coverage follows the source image bounds. An exact tie or
    invisible point has no selected measurement. This function never opens
    or closes the caller's dataset.
    """
    if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
        raise ValueError("Expected latitude and longitude in degrees")
    if "time" in ds.dims:
        if ds.sizes["time"] != 1:
            raise ValueError("Select one native scan")
        ds = ds.isel(time=0)
    field = f"CMI_C{band:02d}"
    flag = f"DQF_C{band:02d}"
    cmi, dqf = ds[field], ds[flag]
    if cmi.dims != ("y", "x") or dqf.dims != cmi.dims or "scale_factor" in cmi.attrs:
        raise ValueError("Expected decoded native y,x fields")
    _check_quality_link(field, cmi.attrs)
    mapping = cmi.attrs["grid_mapping"]
    if dqf.attrs.get("grid_mapping") != mapping:
        raise ValueError("Measurement and flag projections differ")
    projection = _projection(ds[mapping].attrs)
    height = float(ds[mapping].attrs["perspective_point_height"])
    earth = projection.as_geodetic()
    target = projection.transform_point(longitude, latitude, earth)
    # Concatenation retains the first file's global attrs, even after isel.
    # Use the selected metadata as a unit. Never borrow a digest from another scan.
    if "observation_id" in ds or "dataset_name" in ds:
        if not {"observation_id", "dataset_name"}.issubset(ds.variables):
            raise ValueError("Incomplete selected observation identity")
        identity = ds["observation_id"].values.item()
        name = ds["dataset_name"].values.item()
        digest = ds["source_sha256"].values.item() if "source_sha256" in ds else None
    else:
        identity, name = ds.attrs["id"], ds.attrs["dataset_name"]
        digest = ds.attrs.get("source_sha256")
    if not all(isinstance(v, str) and v for v in (identity, name)):
        raise ValueError("Missing selected observation identity")
    result = {
        "observation_id": identity,
        "dataset_name": name,
        "source_sha256": digest,
        "time": ds["time" if "time" in ds else "t"].values[()],
        "field": field,
        "units": cmi.attrs["units"],
        "latitude": latitude,
        "longitude": longitude,
    }
    if not np.isfinite(target).all():
        return dict(result, status="beyond_limb")

    indices = {}
    centre = []
    for name, requested in zip(("x", "y"), target, strict=True):
        angles, edges = _axis(ds, name)
        axis = angles * height
        if not min(edges) * height <= requested <= max(edges) * height:
            return dict(result, status="outside_coverage")
        distance = np.abs(axis - requested)
        nearest = np.flatnonzero(distance == distance.min())
        if len(nearest) != 1:
            return dict(result, status="ambiguous_tie")
        index = int(nearest[0])
        indices[name] = index
        centre.append(axis[index])
    lon, lat = earth.transform_point(*centre, projection)
    if not np.isfinite([lon, lat]).all():
        return dict(result, status="outside_coverage")
    value = cmi.isel(indices).values.item()
    quality = dqf.isel(indices).values.item()
    return dict(
        result,
        row=indices["y"],
        column=indices["x"],
        centre_latitude=float(lat),
        centre_longitude=float(lon),
        value=value,
        quality=None if np.isnan(quality) else int(quality),
        status="missing" if np.isnan(value) else "observed",
    )
