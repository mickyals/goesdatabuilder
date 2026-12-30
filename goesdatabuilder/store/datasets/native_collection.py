"""Plan and resume fixed-grid storage for a bounded inventory of local ABI scans."""

import hashlib
import json
import os
from collections.abc import Mapping
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import NamedTuple

import numpy as np
import pandas as pd
import xarray as xr
import zarr

from goesdatabuilder.data.goes.multicloudcatalog import GOESMetadataCatalog, _band_support, _disk_metadata
from goesdatabuilder.data.goes.native import NATIVE_FIELDS, fingerprint, grid_id, open_source, source_revision
from goesdatabuilder.store.zarrstore import ZarrStoreBuilder

from .native import _check_destination, _create_fields, _field_definitions, _metadata, _write_field

type Inventory = Mapping[str, str | Path | None]


class _Header(NamedTuple):
    """Small per-scan inputs retained after the planning handle closes."""

    path: Path
    record: dict
    metadata: xr.Dataset
    fields: dict
    navigation: xr.Dataset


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
    return _plan(sources, expected)


def _plan(sources: Inventory, expected: dict | None, headers: dict[str, _Header] | None = None) -> dict:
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
        with source_revision(path) as (digest, size):
            inventory[label] = digest
            if digest in slots:
                continue
            with open_source(path) as raw:
                decoded, record = catalog.inspect_native(raw, source_sha256=digest)
                grid, group = _compatibility(raw, decoded)
                if headers is not None:
                    record["global_attrs"].update(file_path=str(path.absolute()), file_size_mb=size / (1024**2))
                    metadata, fields = _slot_header(raw, decoded, record)
                    nav = decoded[["t", "x", "y", "goes_imager_projection"]].load()
                    headers[digest] = _Header(path, record, metadata, fields, nav)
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


def _slot_header(raw: xr.Dataset, decoded: xr.Dataset, record: dict) -> tuple[xr.Dataset, dict]:
    """Keep scan-specific declarations off the shared group and science arrays."""
    metadata = _metadata(raw, decoded).load()
    fields = _field_definitions(raw)
    varying = {}
    for name, (_, _, attrs) in fields.items():
        percentages = {k: attrs.pop(k) for k in list(attrs) if k.startswith("percent_")}
        if percentages:
            varying[name] = percentages
    container = "dynamic_algorithm_input_data_container"
    if container in metadata:
        attrs = metadata[container].attrs
        varying[container] = {k: attrs.pop(k) for k in list(attrs) if k.startswith("input_")}
    attrs = record["global_attrs"]
    for name in ("source_sha256", "observation_id", "dataset_name", "inspection_issues"):
        metadata[name] = ("time", np.array([attrs[name]], dtype=object))
    provenance = json.dumps({"global": raw.attrs, "variables": varying}, sort_keys=True, default=lambda v: v.tolist())
    metadata["source_attributes"] = ("time", np.array([provenance], dtype=object))
    return metadata, fields


def _sync(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _seal_tree(root: Path, *, sync: bool = False) -> str:
    """Digest relative keys and stored bytes. Keep immutable headers separate from slot chunks."""

    def fail(error: OSError) -> None:
        raise error

    digest = hashlib.sha256()
    for path, dirs, files in root.walk(on_error=fail):
        dirs.sort()
        if path.name in NATIVE_FIELDS and "c" in dirs:
            dirs.remove("c")
        for name in sorted(files):
            file = path / name
            with file.open("rb") as stream:
                digest.update(file.relative_to(root).as_posix().encode() + b"\0")
                digest.update(hashlib.file_digest(stream, "sha256").digest())
                if sync:
                    os.fsync(stream.fileno())
        if sync:
            _sync(path)
    return digest.hexdigest()


def _slot_digest(group: Path, slot: int, *, sync: bool = False) -> str:
    chunks = {}
    for name in NATIVE_FIELDS:
        root = group / name / "c" / str(slot)
        if not root.is_dir():
            raise ValueError(f"Missing chunks for {name} at slot {slot}")
        chunks[name] = _seal_tree(root, sync=sync)
        if sync:
            _sync(root.parent)
            _sync(root.parent.parent)
    return fingerprint(chunks)


def _write_json(path: Path, value: dict) -> None:
    partial = path.with_suffix(".partial")
    partial.write_text(json.dumps(value, sort_keys=True, indent=2) + "\n")
    _sync(partial)
    partial.replace(path)
    _sync(path.parent)


def _initialize(dest: Path, plan: dict, headers: dict[str, _Header]) -> None:
    """Install the entire empty layout together, before accepting any science writes."""
    _check_destination(dest)
    with TemporaryDirectory(dir=dest.parent, prefix=".native-") as tmp:
        staged = Path(tmp) / "collection"
        for name in ("groups", "catalog", "complete"):
            (staged / name).mkdir(parents=True)
        for group, members in plan["groups"].items():
            path = staged / "groups" / f"{group}.zarr"
            metadata = xr.concat(
                [headers[key].metadata for key in members],
                dim="time",
                coords="minimal",
                data_vars="minimal",
                compat="identical",
                join="exact",
                combine_attrs="identical",
            )
            metadata.attrs = {"grid_id": plan["slots"][members[0]]["grid"], "group_id": group}
            metadata.to_zarr(path, mode="w-", zarr_format=3, consolidated=False)
            with xr.open_zarr(path, decode_cf=False, consolidated=False, chunks=None) as stored:
                xr.testing.assert_equal(metadata, stored)
            with ZarrStoreBuilder.from_existing(path, store={"type": "local"}) as store:
                _create_fields(store, headers[members[0]].fields, len(members))
        state = {"format": 1, "plan": plan, "fields": NATIVE_FIELDS, "layout": _seal_tree(staged / "groups", sync=True)}
        _write_json(staged / "manifest.json", state)
        _check_destination(dest)
        staged.rename(dest)
        _sync(dest.parent)


def _save_catalog(path: Path, record: dict) -> str:
    """Replace unfinished tables, reload all three, and verify their rows before completion."""
    catalog = GOESMetadataCatalog()
    catalog._add_rows([record["global_attrs"]], record["band_statistics"], [record["data_quality"]])
    with TemporaryDirectory(dir=path.parent) as temp:
        catalog.to_csv(temp)
        path.mkdir(exist_ok=True)
        for table in Path(temp).iterdir():
            table.replace(path / table.name)
    loaded = GOESMetadataCatalog.from_csv(path)
    for name in ("observations", "band_statistics", "data_quality"):
        pd.testing.assert_frame_equal(
            getattr(catalog, name), getattr(loaded, name), check_dtype=False, rtol=1e-14, atol=1e-15
        )
    checksum = _seal_tree(path, sync=True)
    _sync(path.parent)
    return checksum


def _write_slot(group: Path, slot: int, digest: str, header: _Header, grid: str) -> None:
    path, record = header.path, header.record
    with source_revision(path) as (actual, _):
        if actual != digest:
            raise ValueError(f"Source SHA-256 changed before writing {path}")
        _disk_metadata(record, header.navigation, grid)
        with open_source(path) as raw, ZarrStoreBuilder.from_existing(group, store={"type": "local"}) as store:
            for stats in record["band_statistics"]:
                band = stats["band"]
                # Keep at most one pair in memory and use it for both support and comparison.
                pair = []
                for prefix in ("CMI", "DQF"):
                    name = f"{prefix}_C{band:02d}"
                    field = raw[name].copy(deep=False).load()
                    _write_field(store, field, slot)
                    stored = store.get_array(name)
                    # Default Zarr reads synthesize zeros for absent chunks. Check the
                    # physical keys even for a recorded all-zero quality field.
                    keys = group / name / "c" / str(slot)
                    _, ny, nx = stored.cdata_shape
                    if not all((keys / str(i) / str(j)).is_file() for i in range(ny) for j in range(nx)):
                        raise ValueError(f"Missing chunk for {name} slot {slot}")
                    if stored.dtype != field.dtype or not np.array_equal(stored[slot], field.values):
                        raise ValueError(f"Packed field verification failed for {name} slot {slot}")
                    pair.append(field)
                stats.update(_band_support(*pair))


def build_native_collection(sources: Inventory, destination: str | Path, *, expected: dict | None = None) -> Path:
    """Create or resume an unpublished, local, single-coordinator native collection.

    Use a dedicated new directory or the same build directory after interruption.
    Every planned source is preserved, independently of scientific eligibility.
    A missing completion record requires a full slot rewrite. A damaged committed
    record or changed frozen inventory stops the build before writing.
    """
    if os.name != "posix":
        raise OSError("Native collection recovery requires a local POSIX directory")
    import fcntl

    if "://" in str(destination) or any("://" in str(path) for path in sources.values()):
        raise ValueError("Expected a local destination")
    dest = Path(destination)
    if dest.is_symlink() or (dest.exists() and not (dest / "manifest.json").is_file()):
        raise ValueError("Expected a new directory or a native collection manifest")
    headers = {}
    plan = _plan(sources, expected, headers)
    if not dest.exists():
        _initialize(dest, plan, headers)
    fd = os.open(dest, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        _resume(dest, plan, headers)
    finally:
        os.close(fd)
    return dest


def _resume(dest: Path, plan: dict, headers: dict[str, _Header]) -> None:
    if any(path.is_symlink() or (path.is_file() and path.stat().st_nlink != 1) for path in dest.rglob("*")):
        raise ValueError("Unexpected link inside native collection")
    if not (dest / "manifest.json").is_file():
        raise ValueError("Expected a native collection manifest")
    manifest = json.loads((dest / "manifest.json").read_text())
    if manifest.get("format") != 1 or manifest.get("fields") != list(NATIVE_FIELDS) or plan != manifest.get("plan"):
        raise ValueError("Inventory or fields differ from the frozen plan")
    if any(not (dest / name).is_dir() for name in ("complete", "groups", "catalog")):
        raise ValueError("Missing collection component")
    if any(p.stem not in plan["slots"] or p.suffix not in {".json", ".partial"} for p in (dest / "complete").iterdir()):
        raise ValueError("Unexpected completion record")
    if _seal_tree(dest / "groups") != manifest["layout"]:
        raise ValueError("Native collection layout or metadata changed")
    pending = []
    for group, members in plan["groups"].items():
        path = dest / "groups" / f"{group}.zarr"
        for slot, digest in enumerate(members):
            marker = dest / "complete" / f"{digest}.json"
            catalog = dest / "catalog" / digest
            binding = {"source_sha256": digest, "group": group, "slot": slot, "layout": manifest["layout"]}
            if marker.exists():
                receipt = json.loads(marker.read_text())
                if receipt != dict(binding, catalog=_seal_tree(catalog), chunks=_slot_digest(path, slot)):
                    raise ValueError(f"Invalid completion evidence for {digest}")
            else:
                pending.append((path, slot, digest, catalog, marker, binding))
    # No existing commitment is touched until the entire inventory has passed preflight.
    with zarr.config.set({"array.write_empty_chunks": True}):
        for path, slot, digest, catalog, marker, binding in pending:
            _write_slot(path, slot, digest, headers[digest], plan["slots"][digest]["grid"])
            chunks = _slot_digest(path, slot, sync=True)
            evidence = _save_catalog(catalog, headers[digest].record)
            _write_json(marker, dict(binding, catalog=evidence, chunks=chunks))
