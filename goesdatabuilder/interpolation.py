"""Explicit Delaunay geometry for a bounded native window."""

import numpy as np
import xarray as xr
from scipy.spatial import Delaunay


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
    simplex = triangles.find_simplex(target)
    inside = simplex >= 0
    transform = triangles.transform[simplex[inside]]
    delta = target[inside] - transform[:, 2]
    bary = np.einsum("nij,nj->ni", transform[:, :2], delta)
    vertices = triangles.simplices[simplex[inside]]
    rows, columns = np.nonzero(mask)
    dims = ("target_latitude", "target_longitude", "vertex")
    result = xr.Dataset(
        {"inside_hull": (dims[:2], inside)},
        coords={"target_latitude": lat, "target_longitude": lon},
        attrs={"grid_id": window.attrs["grid_id"], "method": "Delaunay in latitude and longitude"},
    )
    for name, values in (
        ("source_row", window.row.values[rows[vertices]]),
        ("source_column", window.column.values[columns[vertices]]),
        ("weight", np.column_stack((bary, 1 - bary.sum(axis=1)))),
    ):
        field = np.full((*inside.shape, 3), np.nan)
        field[inside] = values
        result[name] = (dims, field)
    for axis in dims[:2]:
        result[axis].attrs = window[axis.removeprefix("target_")].attrs.copy()
    return result
