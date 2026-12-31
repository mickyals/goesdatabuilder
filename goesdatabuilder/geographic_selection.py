"""Navigate the native fixed grid and select observations without interpolation."""

from collections.abc import Iterator
from typing import TYPE_CHECKING, Any

import numpy as np
import xarray as xr

from .abi_netcdf import _axis, _check_quality_link, grid_id

if TYPE_CHECKING:
    from cartopy import crs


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


def _earth_strips(projection: "crs.Geostationary", x: np.ndarray, y: np.ndarray) -> Iterator[tuple[slice, np.ndarray]]:
    """Invert bounded strips of projected metres in file order, including off-Earth centres."""
    earth = projection.as_geodetic()
    for start in range(0, y.size, 128):
        rows = slice(start, start + 128)
        xx, yy = np.meshgrid(x, y[rows])
        yield rows, earth.transform_points(projection, xx, yy, trap=False)


def daylight_counts(decoded: xr.Dataset) -> tuple[int, int]:
    """Count Earth centres and those with the Sun above the geometric horizon.

    Uses one validated full grid, independent of measurements, flags or plotting.
    Invert only a strip at a time to avoid allocating full-disk coordinate meshes.
    """
    attrs = decoded.goes_imager_projection.attrs
    projection = _projection(attrs)
    x, y = (decoded[name].values.astype(np.float64) * attrs["perspective_point_height"] for name in ("x", "y"))
    time = decoded.t.values[()]
    if np.isnat(time):
        raise ValueError("Missing time for solar geometry")
    sun_lon, declination = _subsolar_point(time)
    earth_count = daylight_count = 0
    for _, points in _earth_strips(projection, x, y):
        visible = np.isfinite(points[..., 0]) & np.isfinite(points[..., 1])
        lon, lat = np.deg2rad(points[visible, :2]).T
        cos_zenith = np.sin(lat) * np.sin(declination) + np.cos(lat) * np.cos(declination) * np.cos(lon - sun_lon)
        earth_count += int(lon.size)
        daylight_count += int(np.count_nonzero(cos_zenith > 0))
    if not earth_count:
        raise ValueError("No Earth centres on the declared grid")
    return earth_count, daylight_count


def _point_location(ds: xr.Dataset, mapping: str, latitude: float, longitude: float) -> dict[str, Any]:
    """Resolve one native address independently of the field, timestep and quality."""
    if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
        raise ValueError("Expected latitude and longitude in degrees")
    projection = _projection(ds[mapping].attrs)
    height = float(ds[mapping].attrs["perspective_point_height"])
    earth = projection.as_geodetic()
    target = projection.transform_point(longitude, latitude, earth)
    if not np.isfinite(target).all():
        return dict(status="beyond_limb")

    indices = {}
    centre = []
    for name, requested in zip(("x", "y"), target, strict=True):
        angles, edges = _axis(ds, name)
        axis = angles * height
        if not min(edges) * height <= requested <= max(edges) * height:
            return dict(status="outside_coverage")
        distance = np.abs(axis - requested)
        nearest = np.flatnonzero(distance == distance.min())
        if len(nearest) != 1:
            return dict(status="ambiguous_tie")
        index = int(nearest[0])
        indices[name] = index
        centre.append(axis[index])
    lon, lat = earth.transform_point(*centre, projection)
    if not np.isfinite([lon, lat]).all():
        return dict(status="outside_coverage")
    return dict(row=indices["y"], column=indices["x"], centre_latitude=float(lat), centre_longitude=float(lon))


def read_native_point(ds: xr.Dataset, band: int, *, latitude: float, longitude: float) -> dict[str, Any]:
    """Read one pair at the nearest native centre on each scan axis.

    Parameters
    ----------
    ds : xarray.Dataset
        Caller-owned, decoded full disk with a single observation.
    band : int
        ABI band number present in the dataset.
    latitude, longitude : float
        Requested position in degrees.

    Returns
    -------
    dict
        Observation identity, query, time, units and status. A selected
        centre also has native indices, centre coordinates, value and
        quality. A missing measurement may retain its flag. A tie or point
        outside coverage has no selected measurement.
    """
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
    location = _point_location(ds, mapping, latitude, longitude)
    if "status" in location:
        return result | location

    indices = {"y": location["row"], "x": location["column"]}
    value = cmi.isel(indices).values.item()
    quality = dqf.isel(indices).values.item()
    return dict(
        result,
        **location,
        value=value,
        quality=None if np.isnan(quality) else int(quality),
        status="missing" if np.isnan(value) else "observed",
    )


def _extent(included: np.ndarray) -> slice:
    indices = np.flatnonzero(included)
    return slice(indices[0], indices[-1] + 1) if indices.size else slice(0, 0)


def _box_window(
    ds: xr.Dataset, south: float, north: float, west: float, east: float
) -> tuple[slice, slice, np.ndarray, np.ndarray, np.ndarray]:
    """Find the minimal native rectangle and test its centres, independently of data quality."""
    if not (-90 <= south <= north <= 90 and -180 <= west <= 180 and -180 <= east <= 180):
        raise ValueError("Expected (south, north) and (west, east) in degrees")
    attrs = ds.goes_imager_projection.attrs
    projection = _projection(attrs)
    x, y = (_axis(ds, dim)[0] * attrs["perspective_point_height"] for dim in ("x", "y"))

    def inside(lon: np.ndarray, lat: np.ndarray) -> np.ndarray:
        longitude = (lon >= west) & (lon <= east) if west <= east else (lon >= west) | (lon <= east)
        return longitude & (lat >= south) & (lat <= north)

    # Within the visible hemisphere scan-angle extrema occur at corners
    # or crossings of the equator / central meridian. Corners alone clip
    # the centre of a curved edge. Use the exact inverse for inclusion.
    origin = attrs["longitude_of_projection_origin"]
    xx, yy = np.meshgrid([west, east, np.clip(origin, west, east)], [south, north, np.clip(0, south, north)])
    edges = projection.transform_points(projection.as_geodetic(), xx, yy, trap=False)
    if 0 <= east - west < 180 and np.isfinite(edges).all():

        def span(axis: np.ndarray, values: np.ndarray) -> slice:
            pad = abs(axis[1] - axis[0])
            return _extent((axis >= values.min() - pad) & (axis <= values.max() + pad))

        rows, columns = span(y, edges[..., 1]), span(x, edges[..., 0])
    else:
        # Limb and antimeridian boxes can intersect the disk without any
        # visible corners. Bound the search memory and never read imagery.
        row_hits, column_hits = np.zeros(y.size, bool), np.zeros(x.size, bool)
        for stripe, points in _earth_strips(projection, x, y):
            hits = inside(points[..., 0], points[..., 1])
            row_hits[stripe] = hits.any(axis=1)
            column_hits |= hits.any(axis=0)
        rows, columns = _extent(row_hits), _extent(column_hits)

    lon, lat = np.empty((2, y[rows].size, x[columns].size))
    if lon.size:
        for stripe, points in _earth_strips(projection, x[columns], y[rows]):
            lon[stripe], lat[stripe] = points[..., 0], points[..., 1]
    mask = inside(lon, lat)
    i, j = _extent(mask.any(axis=1)), _extent(mask.any(axis=0))
    return (
        slice(rows.start + i.start, rows.start + i.stop),
        slice(columns.start + j.start, columns.start + j.stop),
        lat[i, j],
        lon[i, j],
        mask[i, j],
    )


def select_geographic(
    ds: xr.Dataset, *, latitude: float | tuple[float, float], longitude: float | tuple[float, float]
) -> xr.Dataset:
    """Select a native point or inclusive centre-in-box window after any time slicing of open_goes.

    Parameters
    ----------
    ds : xarray.Dataset
        Orbital view with both complete ordered scan axes. Time and field
        selections may already have been applied.
    latitude, longitude : float or pair of floats
        Degrees. Scalars request the nearest centre on each scan axis. Pairs
        specify inclusive (south, north) and (west, east) bounds. A west
        bound greater than east crosses the antimeridian.

    Returns
    -------
    xarray.Dataset
        A point or a rectangular window. Inspect selection_status for a
        point outside coverage, an exact tie or an empty box.

    Representation invariants
    -------------------------
    Row and column are zero-based native labels. Latitude and longitude
    describe actual centres. The time-independent in_region mask depends
    only on the grid and bounds. Inside it, a missing CMI retains its own
    DQF. Selection leaves the stored arrays and temporal gaps unchanged.
    """
    if "goes_imager_projection" not in ds or not {"x", "y"}.issubset(ds.dims):
        raise ValueError("Expected a native full-disk dataset from open_goes")
    if ds.attrs.get("grid_id") != grid_id(ds, ds):
        raise ValueError("Expected the full native grid in file order")
    if ds.sizes.get("time") == 0:
        # An empty Dask slice can still depend on the first source chunk.
        ds = ds.copy(deep=False)
        for var in ds.variables.values():
            if "time" in var.dims and var.chunks is not None:
                var.data = np.empty(var.shape, dtype=var.dtype)
    if np.isscalar(latitude) and np.isscalar(longitude):
        location = _point_location(ds, "goes_imager_projection", latitude, longitude)
        result = ds.assign_coords(query_latitude=latitude, query_longitude=longitude)
        if "status" in location:
            return result.drop_dims(["x", "y"]).assign_attrs(selection_status=location["status"])
        row, col = location["row"], location["column"]
        result = result.isel(y=row, x=col, drop=True).assign_coords(row=row, column=col)
        result = result.assign_coords(latitude=location["centre_latitude"], longitude=location["centre_longitude"])
        status = "selected"
    else:
        if np.shape(latitude) != (2,) or np.shape(longitude) != (2,):
            raise ValueError("Supply two scalars for a point or two pairs for a box")
        rows, cols, lat, lon, mask = _box_window(ds, *latitude, *longitude)
        dims = ("row", "column")
        result = ds.isel(y=rows, x=cols).drop_vars(["x", "y"]).rename_dims(y="row", x="column")
        result = result.assign_coords(
            row=np.arange(rows.start, rows.stop),
            column=np.arange(cols.start, cols.stop),
            latitude=(dims, lat),
            longitude=(dims, lon),
            in_region=(dims, mask),
        )
        if mask.size and not mask.all():
            result = result.where(result.in_region)
        result.attrs.update(latitude_bounds=tuple(latitude), longitude_bounds=tuple(longitude))
        status = "selected" if mask.size else "empty_box"
    result.latitude.attrs.update(standard_name="latitude", units="degrees_north")
    result.longitude.attrs.update(standard_name="longitude", units="degrees_east")
    return result.assign_attrs(selection_status=status)
