"""Independent counts for the pinned original files using netCDF4 in signed mode."""

import csv
import sys
from datetime import datetime

import netCDF4
import numpy as np

from tests.reference import verified_inventory


def source_counts(path, reference):
    with netCDF4.Dataset(path) as ds:
        ds.set_auto_maskandscale(False)
        if ds.id != reference["observation_id"] or ds.dataset_name != path.name:
            raise ValueError(path)
        for band in range(1, 17):
            cmi, dqf = ds[f"CMI_C{band:02d}"], ds[f"DQF_C{band:02d}"]
            if dqf.name not in cmi.ancillary_variables.split() or cmi.dimensions != dqf.dimensions:
                raise ValueError(cmi.name)
            # Count each declared flag separately on the whole array. No production
            # selection, decoding, striping or shared mask calculation.
            x, q = cmi[:], dqf[:]
            if x.shape != (5424, 5424) or q.shape != x.shape:
                raise ValueError(cmi.name)
            flags = set(dqf.flag_values) - {dqf._FillValue}
            cm = x == cmi._FillValue
            qm = np.count_nonzero(q == dqf._FillValue)
            valid = sum(np.count_nonzero(q == f) for f in flags)
            paired = sum(np.count_nonzero((q == f) & ~cm) for f in flags)
            yield [reference["case_id"], band, paired, np.count_nonzero(cm), qm, q.size - qm - valid]


def illumination(path, reference):
    """Independent NOAA fixed-grid ray intersection and Cartopy/Vallado solar position.

    This offline reference uses a private Cartopy 0.26 function only to regenerate
    the table. Compare Earth counts exactly and fractions within 0.0002 absolute
    to allow for the different solar approximations and whole-second reference.
    """
    from cartopy.feature.nightshade import _solar_position

    time = datetime.fromisoformat(reference["observation_utc"])
    lon, lat = _solar_position(time)
    with netCDF4.Dataset(path) as ds:
        p = ds["goes_imager_projection"]
        radius = float(p.semi_major_axis)
        height = float(p.perspective_point_height) + radius
        ratio = (radius / float(p.semi_minor_axis)) ** 2
        angle, dec = np.deg2rad([lon - p.longitude_of_projection_origin, lat])
        x = np.asarray(ds["x"][:], dtype=np.float64)
        y = np.asarray(ds["y"][:], dtype=np.float64)
    east, forward = np.sin(x), np.cos(x)
    earth = lit = 0
    for rows in np.array_split(y, 48):
        north = forward * np.sin(rows[:, None])
        westward = forward * np.cos(rows[:, None])
        a = east**2 + westward**2 + ratio * north**2
        b = -2 * height * westward
        disc = b**2 - 4 * a * (height**2 - radius**2)
        visible = disc >= 0
        ray = (-b - np.sqrt(disc.clip(min=0))) / (2 * a)
        # Ellipsoid surface normal dotted with the vector to the Sun.
        dot = (
            (height - ray * westward) * np.cos(dec) * np.cos(angle)
            + ray * east * np.cos(dec) * np.sin(angle)
            + ratio * ray * north * np.sin(dec)
        )
        earth += int(np.count_nonzero(visible))
        lit += int(np.count_nonzero(visible & (dot > 0)))
    return [reference["case_id"], earth, lit, lit / earth]


if __name__ == "__main__":
    writer = csv.writer(sys.stdout, lineterminator="\n")
    solar = sys.argv[1:] == ["--illumination"]
    if solar:
        writer.writerow(["case_id", "earth_pixel_count", "daylight_pixel_count", "daylight_fraction"])
    else:
        writer.writerow(
            [
                "case_id",
                "band",
                "joint_observed_count",
                "cmi_missing_count",
                "dqf_missing_count",
                "dqf_undeclared_count",
            ]
        )
    for path, reference in verified_inventory().items():
        if solar:
            writer.writerow(illumination(path, reference))
        else:
            writer.writerows(source_counts(path, reference))
        sys.stdout.flush()
