"""Explicit Delaunay geometry for a bounded native window."""

import hashlib

import numpy as np
import xarray as xr
from scipy.spatial import Delaunay

from .abi_netcdf import _check_quality_link, fields_for, fingerprint
from .geographic_selection import _projection

_METHOD = "bounded-latlon-delaunay-v1"
_POLICY = "complete-declared-unfiltered-v1"
_WEIGHT_TOLERANCE = 1e-12


def _signature(ds: xr.Dataset, names: tuple[str, ...]) -> str:
    """Bind order, labels, geometry and masks without evaluating any imagery."""
    return fingerprint(
        [
            (
                name,
                ds[name].dims,
                ds[name].shape,
                ds[name].dtype.str,
                hashlib.sha256(ds[name].values.tobytes()).hexdigest(),
            )
            for name in names
        ]
    )


def _domain(window: xr.Dataset) -> str:
    return fingerprint(
        (
            window.attrs["grid_id"],
            window.attrs.get("latitude_bounds"),
            window.attrs.get("longitude_bounds"),
            window.goes_imager_projection.attrs if "goes_imager_projection" in window else None,
            _signature(window, ("row", "column", "latitude", "longitude", "in_region")),
        )
    )


def _geometry(weights: xr.Dataset) -> str:
    targets = _signature(
        weights,
        ("target_latitude", "target_longitude", "inside_hull", "direct_hit", "source_row", "source_column", "weight"),
    )
    return fingerprint((weights.attrs["method"], weights.attrs["source_domain"], targets))


def delaunay_weights(window: xr.Dataset, *, latitude: np.ndarray, longitude: np.ndarray) -> xr.Dataset:
    """Locate the native triangle for each point on a requested geographic grid.

    Parameters
    ----------
    window : xarray.Dataset
        A geographic window from select_geographic. Supply enough surrounding
        centres to cover the targets. Only in-region centres participate.
    latitude, longitude : numpy.ndarray
        One-dimensional target axes in degrees. The triangulation is planar
        in latitude and longitude, for local windows away from the dateline.

    Returns
    -------
    xarray.Dataset
        Source row and column labels and barycentric weights indexed by
        target_latitude, target_longitude and vertex. No imagery is read or quality inferred.

    Notes
    -----
    Each interior target has three original addresses with weights summing
    to one. Outside the hull, every address and weight is missing. Geometry
    is independent of time and of missing measurements at those addresses.
    """
    if not window.attrs.get("grid_id"):
        raise ValueError("Expected a native geographic window with a grid identity")
    for name in ("latitude", "longitude", "in_region"):
        if name not in window.coords or window[name].dims != ("row", "column"):
            raise ValueError("Expected a native geographic window")
    if not all(dim in window.indexes and window.indexes[dim].is_unique for dim in ("row", "column")):
        raise ValueError("Expected unique native row and column labels")
    lat, lon = np.asarray(latitude, dtype=float), np.asarray(longitude, dtype=float)
    for axis, limit in ((lat, 90), (lon, 180)):
        if axis.ndim != 1 or not axis.size or not (np.abs(axis) <= limit).all():
            raise ValueError("Supply one-dimensional geographic axes in degrees")

    mask = window.in_region.values
    if mask.dtype.kind != "b" or mask.sum() < 3:
        raise ValueError("Expected at least three included native centres")
    centres = np.column_stack((window.latitude.values[mask], window.longitude.values[mask]))
    if not np.isfinite(centres).all():
        raise ValueError("Invalid geographic coordinates at an included centre")
    if np.ptp(centres[:, 1]) >= 180:
        raise ValueError("Planar interpolation requires a local window away from the antimeridian")
    triangles = Delaunay(centres)
    target = np.stack(np.meshgrid(lat, lon, indexing="ij"), axis=-1)
    simplex = triangles.find_simplex(target, tol=_WEIGHT_TOLERANCE)
    inside = simplex >= 0
    transform = triangles.transform[simplex[inside]]
    delta = target[inside] - transform[:, 2]
    bary = np.einsum("nij,nj->ni", transform[:, :2], delta)
    vertices = triangles.simplices[simplex[inside]]
    coefficients = np.column_stack((bary, 1 - bary.sum(axis=1)))
    locations = centres[vertices]
    # Exact coordinate equality defines a hit. Roundoff on an edge must
    # not admit a spurious third flag or propagate a missing measurement.
    hits = (locations == target[inside, None]).all(axis=-1)
    direct = hits.any(axis=1)
    coefficients[direct] = hits[direct]
    coefficients[np.abs(coefficients) <= _WEIGHT_TOLERANCE] = 0
    if not np.isfinite(coefficients).all() or (coefficients < 0).any():
        raise ValueError("Invalid barycentric coordinates")
    coefficients /= coefficients.sum(axis=1, keepdims=True)
    recovered = np.einsum("ij,ijk->ik", coefficients, locations)
    if not np.allclose(recovered, target[inside], rtol=0, atol=1e-10):
        raise ValueError("Barycentric coordinates do not reproduce the target")
    rows, columns = np.nonzero(mask)
    dims = ("target_latitude", "target_longitude", "vertex")
    direct_hit = np.zeros_like(inside)
    direct_hit[inside] = direct
    result = xr.Dataset(
        {"inside_hull": (dims[:2], inside), "direct_hit": (dims[:2], direct_hit)},
        coords={"target_latitude": lat, "target_longitude": lon},
        attrs={"grid_id": window.attrs["grid_id"], "method": _METHOD, "source_domain": _domain(window)},
    )
    for name, values in (
        ("source_row", window.row.values[rows[vertices]]),
        ("source_column", window.column.values[columns[vertices]]),
        ("weight", coefficients),
    ):
        field = np.full((*inside.shape, 3), np.nan)
        field[inside] = values
        result[name] = (dims, field)
    for axis in dims[:2]:
        result[axis].attrs = window[axis.removeprefix("target_")].attrs.copy()
    result.attrs["geometry"] = _geometry(result)
    return result


def _quality(flags: xr.DataArray, active: xr.DataArray, declared: xr.DataArray) -> tuple[xr.DataArray, xr.DataArray]:
    """Report agreement separately from instrument codes and measurement support."""
    complete = (~active | declared).all("vertex")
    # Compare each active flag with the first active flag, never their mean.
    first = flags.isel(vertex=2, drop=True)
    for i in (1, 0):
        first = xr.where(active.isel(vertex=i, drop=True), flags.isel(vertex=i, drop=True), first)
    same = (~active | (flags == first)).all("vertex")
    state = xr.where(
        ~active.any("vertex"), "absent", xr.where(~complete, "unresolved", xr.where(same, "unanimous", "mixed"))
    )
    return first.where(state == "unanimous"), state


def interpolate(window: xr.Dataset, band: int, weights: xr.Dataset) -> xr.Dataset:
    """Apply bounded Delaunay weights to a decoded native window.

    Parameters
    ----------
    window : xarray.Dataset
        Geographic selection with fields on (time, row, column).
    band : int
        Selected ABI band with its associated quality field.
    weights : xarray.Dataset
        Unmodified result of delaunay_weights for this source domain.

    Returns
    -------
    xarray.Dataset
        Measurement, derivation status, separate categorical quality and
        source evidence. Compute lazy results before closing the reader.

    Representation invariants
    -------------------------
    Only visible, positive-weight vertices contribute. Each must have a
    finite measurement and a declared flag. Retain flagged measurements,
    accumulate in float64 and never redistribute missing support. A direct
    hit uses the original value. Only agreeing flags yield a unanimous code.
    """
    if (
        weights.attrs.get("method") != _METHOD
        or weights.attrs.get("grid_id") != window.attrs.get("grid_id")
        or weights.attrs.get("source_domain") != _domain(window)
        or weights.attrs.get("geometry") != _geometry(weights)
    ):
        raise ValueError("Weights do not match this source domain, target geometry or method")
    cmi, dqf = fields_for([band])
    _check_quality_link(cmi, window[cmi].attrs)
    for name in (cmi, dqf):
        if (
            window[name].dims != ("time", "row", "column")
            or "scale_factor" in window[name].attrs
            or window[name].attrs.get("grid_mapping") != "goes_imager_projection"
        ):
            raise ValueError("Expected a decoded time series from select_geographic")
    definitions = {g: window.attrs["quality_definitions"][g][dqf] for g in np.unique(window.group_id.values)}
    projection = _projection(window.goes_imager_projection.attrs)
    lon, lat = np.meshgrid(weights.target_longitude.values, weights.target_latitude.values)
    xy = projection.transform_points(projection.as_geodetic(), lon, lat, trap=False)
    visible = xr.DataArray(np.isfinite(xy[..., :2]).all(axis=-1), dims=weights.inside_hull.dims)
    active = (weights.weight > 0) & visible
    result = weights.copy(deep=False)
    result["active"] = active
    result["visible"] = visible
    # Outside-hull addresses are always missing in the returned evidence.
    # Use an included address only as a placeholder for vectorised indexing.
    if active.any().item():
        index = {
            axis: weights[f"source_{axis}"]
            .where(active, weights[f"source_{axis}"].values[active.values][0])
            .astype(int)
            for axis in ("row", "column")
        }
        sample = window[[cmi, dqf]].sel(index).reset_coords(drop=True)
        values, flags = (sample[name].where(active) for name in (cmi, dqf))
    else:
        values = flags = xr.full_like(weights.weight.expand_dims(time=window.time), np.nan)
    declared = xr.zeros_like(flags, dtype=bool)
    for group, definition in definitions.items():
        declared = declared | ((window.group_id == group) & flags.isin(definition["flag_values"]))
    quality, state = _quality(flags, active, declared)
    valid = active & declared & np.isfinite(values)
    complete = (valid | ~active).all("vertex") & active.any("vertex")
    # Replace inactive terms before multiplying. Zero times NaN is NaN.
    estimate = (values.where(active, 0).astype("float64") * weights.weight.where(active, 0)).sum("vertex", skipna=False)
    status = xr.where(
        ~visible,
        "off_disk",
        xr.where(
            ~weights.inside_hull,
            "outside_hull",
            xr.where(~complete, "incomplete", xr.where(weights.direct_hit, "direct", "interpolated")),
        ),
    )
    result["measurement"] = estimate.where(complete)
    result["unanimous_dqf"] = quality
    result["quality"] = state
    result["status"] = status
    result["source_cmi"] = values
    result["source_dqf"] = flags
    result["eligible"] = valid
    result["measurement"].attrs = {
        k: window[cmi].attrs[k] for k in ("units", "standard_name") if k in window[cmi].attrs
    }
    result["source_cmi"].attrs = result.measurement.attrs.copy()
    result.attrs.update(
        policy=_POLICY,
        source_field=cmi,
        quality_field=dqf,
        quality_definitions=definitions,
        orbital_slot=window.attrs["orbital_slot"],
    )
    for key in ("latitude_bounds", "longitude_bounds", "generation"):
        if key in window.attrs:
            result.attrs[key] = window.attrs[key]
    coords = {k: v for k, v in window.coords.items() if not {"row", "column"}.intersection(v.dims)}
    return result.assign_coords(coords).transpose(
        "time", "target_latitude", "target_longitude", "vertex", ..., missing_dims="ignore"
    )
