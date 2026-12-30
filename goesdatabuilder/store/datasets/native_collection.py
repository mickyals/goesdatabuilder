"""Plan fixed-grid storage for a bounded inventory of local ABI scans."""

from collections.abc import Mapping
from pathlib import Path

import numpy as np
import xarray as xr

from goesdatabuilder.data.goes.multicloudcatalog import GOESMetadataCatalog
from goesdatabuilder.data.goes.native import NATIVE_FIELDS, fingerprint, grid_id, open_source, source_revision

type Inventory = Mapping[str, str | Path | None]


def _compatibility(raw: xr.Dataset, decoded: xr.Dataset) -> tuple[str, str]:
    """Separate navigation identity from the declarations shared by stored fields."""
    grid = grid_id(raw, decoded)
    definitions = {}
    for name in NATIVE_FIELDS:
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
    return grid, fingerprint((grid, definitions, bands))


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
        with source_revision(path) as (digest, _):
            inventory[label] = digest
            if digest in slots:
                continue
            with open_source(path) as raw:
                decoded, record = catalog.inspect_native(raw, source_sha256=digest)
                grid, group = _compatibility(raw, decoded)
                undeclared = [a for a in ("x", "y") if "units" not in raw[f"{a}_image_bounds"].attrs]
            attrs = record["global_attrs"]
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
                "undeclared_extent_units": undeclared,
            }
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
