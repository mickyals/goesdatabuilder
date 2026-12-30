"""Plan fixed-grid storage for a bounded inventory of local ABI scans."""

import hashlib
import json
from collections.abc import Mapping
from os import stat_result
from pathlib import Path

import numpy as np
import xarray as xr

from goesdatabuilder.data.goes.multicloud import GOESMultiCloudObservation
from goesdatabuilder.data.goes.multicloudcatalog import GOESMetadataCatalog
from goesdatabuilder.store.datasets.native import _FIELDS, _validate_source

type Inventory = Mapping[str, str | Path | None]


def _fingerprint(value: object) -> str:
    """Use a deterministic serialization of the header properties being compared."""
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), default=lambda v: v.tolist())
    return hashlib.sha256(encoded.encode()).hexdigest()


def _compatibility(raw: xr.Dataset, decoded: xr.Dataset) -> tuple[str, str]:
    """Separate navigation identity from the declarations shared by stored fields."""
    axes = {}
    for name in ("x", "y"):
        axis = decoded[name]
        values = np.asarray(axis.values, dtype="<f8")
        axes[name] = (axis.attrs["axis"], axis.attrs["units"], hashlib.sha256(values.tobytes()).hexdigest())
    projection = raw.goes_imager_projection.attrs
    grid = _fingerprint((axes, {k: v for k, v in projection.items() if k != "long_name"}))
    definitions = {}
    for name in _FIELDS:
        field = raw[name]
        # DQF percentages describe one scan, unlike the flag dictionary.
        attrs = {k: v for k, v in field.attrs.items() if not k.startswith("percent_")}
        # A JSON number alone loses the source precision of the packing.
        for key in ("scale_factor", "add_offset"):
            if key in attrs:
                attrs[key] = (np.asarray(attrs[key]).dtype.str, attrs[key])
        definitions[name] = (field.dims, field.dtype.str, attrs)
    bands = {
        name: (var.dtype.str, var.attrs, var.values)
        for name, var in raw.variables.items()
        if name.startswith(("band_id_", "band_wavelength_"))
    }
    return grid, _fingerprint((grid, definitions, bands))


def _changed(before: stat_result, after: stat_result) -> bool:
    return (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
        after.st_dev,
        after.st_ino,
        after.st_size,
        after.st_mtime_ns,
    )


def plan_native(sources: Inventory, *, expected: dict | None = None) -> dict:
    """Map labeled local files to revisions and each unique revision to a group and slot.

    Use None for an explicitly missing entry. Slot numbers are local to this
    inventory. Supply the saved plan as expected on replay to reject changes
    before any writes. No cadence, gap filling or precedence is inferred.
    """
    inventory = {}
    slots = {}
    owners = {}
    catalog = GOESMetadataCatalog()
    for label, location in sources.items():
        if not isinstance(label, str) or not label:
            raise ValueError("Inventory entries require a nonempty string key")
        if location is None:
            inventory[label] = None
            continue
        path = Path(location)
        before = path.stat()
        with path.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        inventory[label] = digest
        if digest in slots:
            if _changed(before, path.stat()):
                raise ValueError(f"Source changed during planning: {path}")
            continue
        with GOESMultiCloudObservation.open_source(path) as raw:
            decoded = xr.decode_cf(raw)
            _validate_source(raw, decoded)
            record = catalog.inspect_dataset(decoded, source_sha256=digest)
            attrs = record["global_attrs"]
            grid, group = _compatibility(raw, decoded)
            identity = attrs["observation_id"]
            time = attrs["time"].isoformat()
            for key in (
                ("id", identity),
                ("dataset", attrs["dataset_name"]),
                ("scan", attrs["platform_id"], attrs["scene_id"], time),
            ):
                if key in owners:
                    raise ValueError(f"Conflicting source revisions for {owners[key]} and {label}")
                owners[key] = label
            slots[digest] = {
                "observation_id": identity,
                "dataset_name": attrs["dataset_name"],
                "platform_id": attrs["platform_id"],
                "instrument_id": attrs["instrument_id"],
                "scene_id": attrs["scene_id"],
                "time": time,
                "time_bounds": [attrs[k].isoformat() for k in ("time_bounds_start", "time_bounds_end")],
                "issues": record["issues"],
                "grid": grid,
                "group": group,
                "undeclared_extent_units": [a for a in ("x", "y") if "units" not in raw[f"{a}_image_bounds"].attrs],
            }
        if _changed(before, path.stat()):
            raise ValueError(f"Source changed during planning: {path}")
    if not slots:
        raise ValueError("The inventory has no observations")
    groups = {}
    for digest in sorted(slots, key=lambda key: (slots[key]["time"], key)):
        binding = slots[digest]
        members = groups.setdefault(binding["group"], [])
        binding["slot"] = len(members)
        members.append(digest)
    plan = {"format": 1, "inventory": inventory, "slots": slots, "groups": groups}
    if expected is not None and expected != plan:
        raise ValueError("Inventory or slot assignments differ from the frozen plan")
    return plan
