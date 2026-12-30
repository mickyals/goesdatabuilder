"""Point reads on a single decoded ABI fixed grid, independent of storage."""

from typing import Any

import numpy as np
import xarray as xr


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


def read_native_point(ds: xr.Dataset, band: int, *, latitude: float, longitude: float) -> dict[str, Any]:
    """Return the nearest native centre per scan axis, with its original quality.

    Use a decoded, full-disk, single-scan NetCDF or native Zarr dataset.
    Coverage follows the source image bounds. An exact tie or
    invisible point has no selected measurement. This function never opens
    or closes the caller's dataset.
    """
    from cartopy import crs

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
    if flag not in cmi.attrs.get("ancillary_variables", "").split():
        raise ValueError(f"{field} does not reference {flag}")
    mapping = cmi.attrs["grid_mapping"]
    if dqf.attrs.get("grid_mapping") != mapping:
        raise ValueError("Measurement and flag projections differ")
    p = ds[mapping].attrs
    if p["grid_mapping_name"] != "geostationary" or p["latitude_of_projection_origin"] != 0:
        raise ValueError("Expected an equatorial geostationary projection")
    height = float(p["perspective_point_height"])
    globe = crs.Globe(ellipse=None, semimajor_axis=p["semi_major_axis"], semiminor_axis=p["semi_minor_axis"])
    projection = crs.Geostationary(
        central_longitude=p["longitude_of_projection_origin"],
        satellite_height=height,
        sweep_axis=p["sweep_angle_axis"],
        globe=globe,
    )
    earth = projection.as_geodetic()
    target = projection.transform_point(longitude, latitude, earth)
    result = {
        "observation_id": ds.attrs["id"],
        "dataset_name": ds.attrs["dataset_name"],
        "source_sha256": ds.attrs.get("source_sha256"),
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
