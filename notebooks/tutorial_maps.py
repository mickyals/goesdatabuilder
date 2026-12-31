"""Small, single-scan comparisons for the getting-started notebook only."""

import matplotlib.pyplot as plt
import numpy as np
import xarray as xr
from pyproj import Proj
from scipy.spatial import cKDTree

import goesdatabuilder as goes
from goesdatabuilder.plotting import IR_CMAP

_DIMS = ("target_latitude", "target_longitude")
_TOL = 1e-12  # radians, to recover centres after a round trip through the projection


def scan_projection(disk: xr.Dataset) -> Proj:
    """Read the ellipsoid, height, origin and sweep from this particular scan."""
    p = disk.goes_imager_projection.attrs
    return Proj(
        proj="geos",
        h=p["perspective_point_height"],
        a=p["semi_major_axis"],
        b=p["semi_minor_axis"],
        lon_0=p["longitude_of_projection_origin"],
        sweep=p["sweep_angle_axis"],
    )


def _bracket(axis: np.ndarray, target: np.ndarray) -> tuple:
    """Return the two bracketing indices and the fraction towards the second."""
    i = np.clip(np.searchsorted(axis, target) - 1, 0, len(axis) - 2)
    f = (target - axis[i]) / (axis[i + 1] - axis[i])
    f = np.where(abs(target - axis[i]) <= _TOL, 0, np.where(abs(target - axis[i + 1]) <= _TOL, 1, f))
    return i, f


def _bilinear(values: np.ndarray, x: np.ndarray, y: np.ndarray, tx: np.ndarray, ty: np.ndarray) -> np.ndarray:
    """Use the four scan-angle corners. A missing corner matters only with positive weight."""
    c, fx = _bracket(x, tx)
    r, fy = _bracket(-y, -ty)
    inside = (fx >= 0) & (fx <= 1) & (fy >= 0) & (fy <= 1)
    total = np.zeros_like(tx)
    for i, wy in enumerate((1 - fy, fy)):
        for j, wx in enumerate((1 - fx, fx)):
            weight = wx * wy
            total += np.where(weight > 0, values[r + i, c + j], 0) * weight
    return np.where(inside, total, np.nan)


def _triangles(source: xr.Dataset, lat: np.ndarray, lon: np.ndarray) -> np.ndarray:
    """Apply the package locally with overlapping source margins and disjoint output tiles."""
    result = np.full((lat.size, lon.size), np.nan)

    def blocks(axis: np.ndarray) -> list:
        return np.array_split(np.arange(axis.size), max(1, int(np.ceil(np.ptp(axis) / 12))))

    for a in blocks(lat):
        for b in blocks(lon):
            south, north = lat[a[0]] - 3, lat[a[-1]] + 3
            west, east = lon[b[0]] - 3, lon[b[-1]] + 3
            mask = source.in_region.values & (source.latitude.values >= south) & (source.latitude.values <= north)
            mask &= (source.longitude.values >= west) & (source.longitude.values <= east)
            r, c = np.nonzero(mask)
            if r.size < 3:
                continue
            rows, cols = slice(r.min(), r.max() + 1), slice(c.min(), c.max() + 1)
            tile = source.isel(row=rows, column=cols).assign_coords(in_region=(("row", "column"), mask[rows, cols]))
            tile = tile.assign_attrs(latitude_bounds=(south, north), longitude_bounds=(west, east))
            weights = goes.delaunay_weights(tile, latitude=lat[a], longitude=lon[b])
            result[np.ix_(a, b)] = goes.interpolate(tile, 13, weights).measurement.values[0]
    return result


def compare(disk: xr.Dataset, source: xr.Dataset, *, latitude: np.ndarray, longitude: np.ndarray) -> xr.Dataset:
    """Compare C13 on common geographic targets. Keep the four neighbours for inspection."""
    if source.sizes["time"] != 1 or source.source_sha256.item() != disk.source_sha256.values.item():
        raise ValueError("Select the same single observation for the disk and the window.")
    lat, lon = np.asarray(latitude, dtype=float), np.asarray(longitude, dtype=float)
    for axis, bound in ((lat, 90), (lon, 180)):
        if axis.ndim != 1 or not axis.size or not (np.abs(axis) <= bound).all() or not (np.diff(axis) > 0).all():
            raise ValueError("Use increasing latitude and longitude axes in degrees.")
    x, y = disk.x.values[source.column.values].astype(float), disk.y.values[source.row.values].astype(float)
    height = disk.goes_imager_projection.attrs["perspective_point_height"]
    xm, ym = scan_projection(disk)(*np.meshgrid(lon, lat))
    visible = np.isfinite(xm) & np.isfinite(ym)
    tx, ty = np.where(visible, xm / height, 0), np.where(visible, ym / height, 0)

    # Resolve positions before examining values. Missing neighbours cannot be replaced.
    rows, cols = np.nonzero(source.in_region.values)
    if len(rows) < 5:
        raise ValueError("Choose a window with at least five centres to check for ties at neighbour four.")
    tree = cKDTree(np.column_stack((x[cols], y[rows])))
    distance, indices = tree.query(np.stack((tx, ty), axis=-1), k=5)
    tied = distance[..., 3] == distance[..., 4]
    distance = distance[..., :4]
    r, c = rows[indices[..., :4]], cols[indices[..., :4]]
    direct = distance[..., 0] <= _TOL
    active = np.where(direct[..., None], distance <= _TOL, True)
    active &= (visible & (direct | ~tied))[..., None]
    flags = source.DQF_C13.values[0]
    declared = source.attrs["quality_definitions"][source.group_id.item()]["DQF_C13"]["flag_values"]
    valid = np.isfinite(source.CMI_C13.values[0]) & np.isin(flags, declared) & source.in_region.values
    values = np.where(valid, source.CMI_C13.values[0], np.nan).astype(float)
    out = xr.Dataset(
        coords=dict(zip(_DIMS, (lat, lon), strict=True)),
        attrs={
            "source_sha256": source.source_sha256.item(),
            "grid_id": source.attrs["grid_id"],
            "rows": (int(source.row[0]), int(source.row[-1]), int(source.row[1] - source.row[0])),
            "columns": (int(source.column[0]), int(source.column[-1]), int(source.column[1] - source.column[0])),
            "latitude_bounds": source.attrs["latitude_bounds"],
            "longitude_bounds": source.attrs["longitude_bounds"],
            "distance": "Euclidean in scan angles (rad)",
            "k": 4,
            "field": "CMI_C13",
            "delaunay": "local latitude-longitude tiles, 3 degree margins",
        },
    )
    out["visible"] = (_DIMS, visible)
    out["bilinear"] = (_DIMS, np.where(visible, _bilinear(values, x, y, tx, ty), np.nan))
    out["delaunay"] = (_DIMS, _triangles(source, lat, lon))
    dims = (*_DIMS, "neighbour")
    for name, array in (
        ("source_row", source.row.values[r]),
        ("source_column", source.column.values[c]),
        ("distance", distance),
        ("source_cmi", source.CMI_C13.values[0][r, c]),
        ("source_dqf", flags[r, c]),
    ):
        out[name] = (dims, np.where(active, array, np.nan))
    for name, raw in (("equal", np.ones_like(distance)), ("inverse", 1 / np.maximum(distance, _TOL))):
        weight = np.where(active, raw, 0)
        total = weight.sum(axis=-1, keepdims=True)
        weight /= np.where(total > 0, total, 1)
        out[f"weight_{name}"] = (dims, weight)
        estimate = (np.where(active, values[r, c], 0) * weight).sum(axis=-1)
        out[f"knn_{name}"] = (_DIMS, np.where(active.any(axis=-1), estimate, np.nan))
    for name in ("bilinear", "knn_equal", "knn_inverse", "delaunay"):
        out[name].attrs["units"] = "K"
    out.distance.attrs["units"] = "rad"
    out.source_cmi.attrs["units"] = "K"
    out.target_latitude.attrs["units"] = "degrees_north"
    out.target_longitude.attrs["units"] = "degrees_east"
    return out.assign_coords(time=source.time[0].values)


def _display_grid(disk: xr.Dataset, source: xr.Dataset, fields: xr.Dataset, view: str) -> tuple:
    """Choose display coordinates without changing the arrays used to calculate statistics."""
    height = disk.goes_imager_projection.attrs["perspective_point_height"]
    projection = scan_projection(disk)
    rows, cols = source.row.values, source.column.values
    x, y = disk.x.values[cols].astype(float), disk.y.values[rows].astype(float)
    lat, lon = fields.target_latitude.values, fields.target_longitude.values
    names = ["bilinear", "knn_equal", "knn_inverse", "delaunay"]
    native = source.CMI_C13.values[0]
    if view == "rectilinear":
        # Display the closest retained centre per axis. No averaging of native values.
        tx, ty = projection(*np.meshgrid(lon, lat))
        c, fx = _bracket(x, tx / height)
        r, fy = _bracket(-y, -ty / height)
        near = (fx >= -0.5) & (fx <= 1.5) & (fy >= -0.5) & (fy <= 1.5)
        near &= (fx != 0.5) & (fy != 0.5) & fields.visible.values
        ref = np.where(near, native[r + (fy > 0.5), c + (fx > 0.5)], np.nan)
        dx, dy = (lon[1] - lon[0]) / 2, (lat[1] - lat[0]) / 2
        extent = (lon[0] - dx, lon[-1] + dx, lat[0] - dy, lat[-1] + dy)
        return [ref, *(fields[key].values for key in names)], extent
    if view != "native":
        raise ValueError("Choose view='rectilinear' or view='native'.")
    # Sample the geographic images at screen positions in the native projection.
    # The original panel uses the actual retained array, including its missing values.
    width = 660 if len(x) > 2 * len(y) else 440

    def pixels(axis: np.ndarray, count: int) -> np.ndarray:
        step = (axis[-1] - axis[0]) / (len(axis) - 1)
        return (axis[0] + step * ((np.arange(count) + 0.5) * len(axis) / count - 0.5)) * height

    lon_screen, lat_screen = projection(
        *np.meshgrid(pixels(x, width), pixels(y, round(width * len(y) / len(x)))), inverse=True
    )
    inside = (lat_screen >= lat[0]) & (lat_screen <= lat[-1]) & (lon_screen >= lon[0]) & (lon_screen <= lon[-1])
    i = np.rint(np.interp(lat_screen, lat, np.arange(len(lat)))).astype(int)
    j = np.rint(np.interp(lon_screen, lon, np.arange(len(lon)))).astype(int)
    dx, dy = (cols[1] - cols[0]) / 2, (rows[1] - rows[0]) / 2
    extent = (cols[0] - dx, cols[-1] + dx, rows[-1] + dy, rows[0] - dy)
    return [native, *(np.where(inside, fields[key].values[i, j], np.nan) for key in names)], extent


def plot_comparison(
    disk: xr.Dataset, source: xr.Dataset, fields: xr.Dataset, title: str, *, view: str, limits: tuple
) -> None:
    """Draw the same C13 estimates in the native view or on the rectilinear target grid."""
    panels, extent = _display_grid(disk, source, fields, view)
    panels.append(panels[3] - panels[2])
    geographic = view == "rectilinear"
    labels = [
        "Native · nearest centre" if geographic else "Native centres",
        "Bilinear",
        "KNN · equal",
        "KNN · inverse distance",
        "Delaunay · local",
        "Inverse minus equal",
    ]
    aspect = abs((extent[3] - extent[2]) / (extent[1] - extent[0]))
    wide = aspect < 0.45
    rows, cols = (3, 2) if wide else (2, 3)
    fig, axes = plt.subplots(
        rows, cols, dpi=86, figsize=(13.4, 4.0 + 17 * aspect if wide else 2.75 + 7.8 * aspect), layout="constrained"
    )
    for n, (ax, name, array) in enumerate(zip(axes.flat, labels, panels, strict=True)):
        low, high = (-2, 2) if n == 5 else limits
        cmap = plt.get_cmap("RdBu_r" if n == 5 else IR_CMAP + "_r").with_extremes(bad="#dce5ec")
        image = ax.imshow(
            array,
            extent=extent,
            origin="lower" if geographic else "upper",
            interpolation="nearest",
            cmap=cmap,
            vmin=low,
            vmax=high,
        )
        ax.set_title(name, fontsize=12)
        ax.tick_params(labelsize=8)
        ax.set_xlabel("Longitude (°)" if geographic else "Column", fontsize=9)
        ax.set_ylabel("Latitude (°)" if geographic else "Row", fontsize=9)
        ax.locator_params(nbins=5, axis="x")
        ax.locator_params(nbins=4, axis="y")
        if n == 0:
            temperature = image
    fig.colorbar(
        temperature,
        ax=axes[:, :-1],
        location="bottom",
        label="C13 brightness temperature  (K)",
        shrink=0.85,
        aspect=40,
        extend="both",
        pad=0.04,
    )
    fig.colorbar(
        image, ax=axes[:, -1], location="bottom", label="KNN difference  (K)", shrink=0.85, extend="both", pad=0.04
    )
    step = source.row.values[1] - source.row.values[0]
    time = np.datetime_as_string(source.time.values[0], unit="m").replace("T", " ")
    fig.suptitle(
        f"{title}    /    {view.capitalize()} view    ·    {time} UTC    ·    Native stride {step}",
        fontsize=14,
        weight="bold",
    )
    plt.show()
