"""Plan and resume fixed-grid storage for a bounded inventory of local ABI scans."""

import hashlib
import json
import os
import re
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory, mkdtemp
from typing import NamedTuple

import numpy as np
import pandas as pd
import xarray as xr
import zarr

from goesdatabuilder.abi_netcdf import (
    ALL_BANDS,
    NATIVE_FIELDS,
    Bands,
    fields_for,
    fingerprint,
    grid_id,
    normalize_bands,
    open_abi_netcdf,
    source_revision,
)
from goesdatabuilder.observation_catalog import (
    _SUPPORT_RULE,
    _TABLES,
    GOESMetadataCatalog,
    _band_support,
    _disk_metadata,
    inspect_packed_scan,
)

from .encoding import check_shards, normalize_encoding
from .publication_index import IndexWriter
from .write_scan import _check_destination, _create_fields, _field_definitions, _metadata, _write_field

type Inventory = Mapping[str, str | Path | None]

_PREPARATION = {"rule": "abi-full-disk-c07-c16-positive-v1", "support": _SUPPORT_RULE}
_PACKING = ("scale_factor", "add_offset")


class _ScanHeader(NamedTuple):
    """One inspected revision retained after the planning handle closes.

    Representation invariants
    -------------------------
    The catalogue record, field definitions, packed metadata and decoded
    navigation refer to the same source digest. The two datasets are loaded,
    contain no science arrays and remain usable after the source closes.
    """

    path: Path
    record: dict
    metadata: xr.Dataset
    fields: dict
    navigation: xr.Dataset


def _packing_dtypes(fields: dict) -> dict[str, dict[str, str]]:
    """Preserve the source scalar types lost when packing attributes become JSON numbers."""
    return {
        name: {key: np.asarray(attrs[key]).dtype.str for key in _PACKING}
        for name, (_, _, attrs) in fields.items()
        if name.startswith("CMI_")
    }


def _compatibility(raw: xr.Dataset, decoded: xr.Dataset) -> tuple[str, str]:
    """Separate navigation identity from the declarations shared by stored fields."""
    grid = grid_id(raw, decoded)
    definitions = {}
    for name in NATIVE_FIELDS:
        field = raw[name]
        # DQF percentages describe one scan, unlike the flag dictionary.
        attrs = {k: v for k, v in field.attrs.items() if not k.startswith("percent_")}
        # A JSON number alone loses the source precision of the packing.
        for key in _PACKING:
            if key in attrs:
                attrs[key] = (np.asarray(attrs[key]).dtype.str, attrs[key])
        definitions[name] = (field.dims, field.dtype.str, attrs)
    bands = {
        name: (var.dtype.str, var.attrs, var.values)
        for name, var in raw.variables.items()
        if name.startswith(("band_id_", "band_wavelength_"))
    }
    return grid, fingerprint((grid, definitions, bands))


def plan_time_series(
    sources: Inventory, *, bands: Bands = None, encoding: dict | None = None, expected: dict | None = None
) -> dict:
    """Map labelled local files to revisions and assign each revision a group and slot.

    Parameters
    ----------
    sources : mapping
        Local paths by label. Use None for an explicitly missing entry.
    bands : list of int, optional
        CMI and DQF pairs to preserve. Omission selects all sixteen.
    encoding : dict, optional
        Lossless layout and codec settings for the science arrays.
    expected : dict, optional
        Frozen plan to compare on replay. A mismatch raises ValueError.

    Returns
    -------
    dict
        Inventory, ordered groups and revision addresses for this build.
        Slot numbers are local to the plan. No cadence or gaps are inferred.

    Representation invariants
    -------------------------
    The non-missing inventory digests equal the slot keys. Each group is a
    nonempty ordered sequence on one grid. For every member s at (g, k),
    slots[s] points back to (g, k). Aliases share that single address.
    """
    return _plan(sources, expected, bands=bands, encoding=encoding)


def _plan(
    sources: Inventory,
    expected: dict | None,
    headers: dict[str, _ScanHeader] | None = None,
    *,
    bands: Bands = None,
    encoding: dict | None = None,
) -> dict:
    bands = normalize_bands(bands)
    layout = normalize_encoding(encoding)
    inventory = {}
    slots = {}
    owners = {}
    if any(not isinstance(label, str) or not label for label in sources):
        raise ValueError("Inventory entries require a nonempty string key")
    # Retain every label. Choose the same representative path for identical
    # bytes on a reversed restart, including when there are several copies.
    locations = {}
    for label, location in sorted(sources.items()):
        if location is None:
            inventory[label] = None
            continue
        path = Path(location).absolute()
        if path in locations:
            inventory[label] = locations[path]
            continue
        with source_revision(path) as (digest, size):
            inventory[label] = locations[path] = digest
            if digest in slots:
                continue
            with open_abi_netcdf(path) as raw:
                if headers is not None:
                    # The catalogue and packed metadata share the small
                    # scalars and bounds. Load them once before CF decoding.
                    for name, var in raw.variables.items():
                        if name not in NATIVE_FIELDS and var.size <= 2:
                            var.load()
                decoded, record = inspect_packed_scan(raw, source_sha256=digest)
                grid, group = _compatibility(raw, decoded)
                if headers is not None:
                    record["global_attrs"].update(file_path=str(path), file_size_mb=size / (1024**2))
                    metadata, fields = _slot_header(raw, decoded, record)
                    fields = {name: fields[name] for name in fields_for(bands)}
                    record["band_statistics"] = [row for row in record["band_statistics"] if row["band"] in bands]
                    nav = decoded[["t", "x", "y", "goes_imager_projection"]].load()
                    headers[digest] = _ScanHeader(path, record, metadata, fields, nav)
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
    # Omission in existing format-1 plans has the original all-band, Zstd meaning.
    if bands != ALL_BANDS:
        plan["bands"] = bands
    if layout != normalize_encoding(None):
        plan["encoding"] = layout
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


def _seal_tree(root: Path, *, sync: bool = False, capture: dict[str, bytes] | None = None) -> str:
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
                key = file.relative_to(root).as_posix()
                content = hashlib.file_digest(stream, "sha256").digest()
                digest.update(key.encode() + b"\0")
                digest.update(content)
                if capture is not None:
                    capture[key] = content
                if sync:
                    os.fsync(stream.fileno())
        if sync:
            _sync(path)
    return digest.hexdigest()


def _slot_digest(
    group: Path, slot: int, names: list[str], *, sync: bool = False, index: IndexWriter | None = None
) -> str:
    chunks = {}
    fields = {}
    for name in names:
        root = group / name / "c" / str(slot)
        if not root.is_dir():
            raise ValueError(f"Missing chunks for {name} at slot {slot}")
        chunks[name] = _seal_tree(root, sync=sync, capture=fields.setdefault(name, {}) if index else None)
        if sync:
            _sync(root.parent)
            _sync(root.parent.parent)
    if index is not None:
        index.add_slot(group.stem, slot, fields)
    return fingerprint(chunks)


def _write_json(path: Path, value: dict) -> None:
    partial = path.with_suffix(".partial")
    # A previous coordinator may have stopped before the rename. Never
    # truncate an existing file or follow a link at the temporary name.
    partial.unlink(missing_ok=True)
    with partial.open("x") as stream:
        stream.write(json.dumps(value, sort_keys=True, indent=2) + "\n")
    _sync(partial)
    partial.replace(path)
    _sync(path.parent)


def _initialize(dest: Path, plan: dict, headers: dict[str, _ScanHeader]) -> None:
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
            fields = headers[members[0]].fields
            metadata.attrs = {
                "grid_id": plan["slots"][members[0]]["grid"],
                "group_id": group,
                "packing_dtypes": _packing_dtypes(fields),
            }
            # A bounded time selection must not decompress the entire history
            # of a coordinate or all per-scan source declarations.
            for var in metadata.variables.values():
                if "time" in var.dims:
                    var.encoding["chunks"] = tuple(min(128, n) if dim == "time" else n for dim, n in var.sizes.items())
            metadata.to_zarr(path, mode="w-", zarr_format=3, consolidated=False)
            with xr.open_zarr(path, decode_cf=False, consolidated=False, chunks=None) as stored:
                xr.testing.assert_equal(metadata, stored)
            with zarr.storage.LocalStore(path) as store:
                _create_fields(zarr.open_group(store, mode="r+"), fields, len(members), plan.get("encoding"))
        state = {
            "format": 1,
            "plan": plan,
            "fields": fields_for(plan.get("bands")),
            "layout": _seal_tree(staged / "groups", sync=True),
        }
        _write_json(staged / "manifest.json", state)
        _check_destination(dest)
        staged.rename(dest)
        _sync(dest.parent)


def _slot_catalog(record: dict) -> GOESMetadataCatalog:
    catalog = GOESMetadataCatalog()
    catalog._add_rows([record["global_attrs"]], record["band_statistics"], [record["data_quality"]])
    return catalog


def _check_catalog(path: Path, catalog: GOESMetadataCatalog) -> None:
    """Check CSV round trips even when Python runs with assertions disabled."""
    loaded = GOESMetadataCatalog.from_csv(path)
    for name in ("observations", "band_statistics", "data_quality"):
        expected, actual = getattr(catalog, name), getattr(loaded, name)
        if not expected.columns.equals(actual.columns) or not expected.index.equals(actual.index):
            raise ValueError(f"Committed catalogue differs in {name} rows or columns for {path.name}")
        for column, reference in expected.items():
            values = actual[column]
            present = reference.notna()
            same = present.equals(values.notna())
            if same and pd.api.types.is_float_dtype(reference):
                same = np.allclose(reference[present], values[present], rtol=1e-14, atol=1e-15)
            elif same:
                same = reference[present].eq(values[present]).all()
            if not same:
                raise ValueError(f"Committed catalogue differs in {name}.{column} for {path.name}")


def _save_catalog(path: Path, record: dict) -> str:
    """Replace unfinished tables, reload all three, and verify their rows before completion."""
    catalog = _slot_catalog(record)
    # Only a pending slot reaches here. Its receipt commits all three tables
    # together. A killed export must leave no extra directory in the inventory.
    for filename in _TABLES:
        (path / filename).unlink(missing_ok=True)
    catalog.to_csv(path)
    _check_catalog(path, catalog)
    checksum = _seal_tree(path, sync=True)
    _sync(path.parent)
    return checksum


def _check_written_chunks(keys: Path, ny: int, nx: int) -> None:
    """Check one freshly rewritten, still uncommitted LocalStore field."""
    expected = {f"{i}/{j}" for i in range(ny) for j in range(nx)}
    actual = {p.relative_to(keys).as_posix() for p in keys.rglob("*") if p.is_file()}
    if missing := expected - actual:
        raise ValueError(f"Missing chunk {keys / min(missing)}")
    extra = actual - expected
    if not extra:
        return
    # A process exit during LocalStore replacement can leave UUID siblings.
    # Only a known chunk with a successful rewrite can have such a sibling.
    for key in extra:
        match = re.fullmatch(r"([0-9]+/[0-9]+)\.[0-9a-f]{32}\.partial", key)
        if match is None or match[1] not in expected:
            raise ValueError(f"Unexpected object in pending slot {keys / key}")
    # Keep the original relative addresses outside the candidate and its seal.
    generation = keys.parents[4]
    evidence = Path(mkdtemp(prefix=".interrupted-", dir=generation.parent))
    for key in extra:
        source = keys / key
        target = evidence / source.relative_to(generation)
        target.parent.mkdir(parents=True, exist_ok=True)
        source.rename(target)


def _write_slot(group: Path, slot: int, digest: str, header: _ScanHeader, grid: str) -> None:
    path, record = header.path, header.record
    with source_revision(path) as (actual, _):
        if actual != digest:
            raise ValueError(f"Source SHA-256 changed before writing {path}")
        _disk_metadata(record, header.navigation, grid)
        with open_abi_netcdf(path) as raw, zarr.storage.LocalStore(group) as store:
            target = zarr.open_group(store, mode="r+")
            for stats in record["band_statistics"]:
                band = stats["band"]
                # Keep at most one pair in memory and use it for both support and comparison.
                pair = []
                for prefix in ("CMI", "DQF"):
                    name = f"{prefix}_C{band:02d}"
                    field = raw[name].copy(deep=False).load()
                    stored = _write_field(target, field, slot)
                    # Default Zarr reads synthesize zeros for absent chunks. Check the
                    # physical keys even for a recorded all-zero quality field.
                    keys = group / name / "c" / str(slot)
                    _, sy, sx = stored.shards or stored.chunks
                    ny, nx = ((n + step - 1) // step for n, step in zip(field.shape, (sy, sx), strict=True))
                    if not np.array_equal(stored[slot], field.values):
                        raise ValueError(f"Packed field verification failed for {name} slot {slot}")
                    _check_written_chunks(keys, ny, nx)
                    check_shards(keys, stored)
                    pair.append(field)
                stats.update(_band_support(*pair))


def build_time_series(
    sources: Inventory,
    destination: str | Path,
    *,
    bands: Bands = None,
    encoding: dict | None = None,
    expected: dict | None = None,
    prepare: bool = False,
) -> Path:
    """Create or resume an unpublished, local, single-coordinator native collection.

    Parameters
    ----------
    sources : mapping
        Labels mapped to local NetCDF paths or None for known gaps.
    bands : list of int, optional
        Preserve these CMI and DQF pairs and measure their full-disk support.
        Omission selects all sixteen. Use the same selection at publication.
    encoding : dict, optional
        Lossless science layout and codecs. Frozen together with the inventory.
    destination : str or Path
        Dedicated new directory or the same build directory after interruption.
    expected : dict, optional
        Frozen result of plan_time_series. Reject a changed inventory before writing.
    prepare : bool
        Also verify and record membership over the completed native slots.

    Returns
    -------
    pathlib.Path
        The unpublished generation directory.

    Representation invariants
    -------------------------
    Every planned source is preserved, independently of scientific eligibility.
    Each completed address binds the packed fields and catalogue to the same
    revision. A missing completion record requires a full slot rewrite. A
    damaged committed record stops the build before writing.

    With prepare=True, also seal full-disk membership from the completed
    catalogue. This works on an existing native candidate. Unresolved evidence
    blocks preparation and leaves the native observations intact.
    """
    if os.name != "posix":
        raise OSError("Native collection recovery requires a local POSIX directory")
    if "://" in str(destination) or any("://" in str(path) for path in sources.values()):
        raise ValueError("Expected a local destination")
    dest = Path(destination)
    if dest.is_symlink() or (dest.exists() and not (dest / "manifest.json").is_file()):
        raise ValueError("Expected a new directory or a native collection manifest")
    headers = {}
    plan = _plan(sources, expected, headers, bands=bands, encoding=encoding)
    if not dest.exists():
        _initialize(dest, plan, headers)
    with _coordinator(dest):
        if (dest / "verified.json").exists():
            raise ValueError("Verified generations are immutable")
        _resume(dest, plan, headers, prepare=prepare)
    return dest


@contextmanager
def _coordinator(dest: Path) -> Iterator[None]:
    """Exclude simultaneous local writes to a candidate or its publication root."""
    import fcntl

    fd = os.open(dest, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


def _check_plan(plan: dict) -> None:
    """Verify the two directions of the address map before using it as paths."""
    if "bands" in plan and normalize_bands(plan["bands"]) != plan["bands"]:
        raise ValueError("Invalid native bands")
    if "encoding" in plan and normalize_encoding(plan["encoding"]) != plan["encoding"]:
        raise ValueError("Invalid native encoding")
    slots, groups = plan["slots"], plan["groups"]
    if plan.get("format") != 1 or not slots or any(not re.fullmatch("[0-9a-f]{64}", k) for k in (*groups, *slots)):
        raise ValueError("Invalid native group or revision")
    if {k for k in plan["inventory"].values() if k is not None} != set(slots):
        raise ValueError("Invalid native inventory")
    seen = set()
    for group, members in groups.items():
        if not members:
            raise ValueError("Empty native group")
        previous = None
        for index, digest in enumerate(members):
            owner = slots.get(digest)
            if not owner or digest in seen or (owner["group"], owner["slot"]) != (group, index):
                raise ValueError("Invalid inverse native binding")
            if owner["grid"] != slots[members[0]]["grid"]:
                raise ValueError("Inconsistent grid in native group")
            order = owner["time"], digest
            if previous is not None and order <= previous:
                raise ValueError("Invalid native observation order")
            previous = order
            seen.add(digest)
    if seen != set(slots):
        raise ValueError("Missing native binding")


def _preflight(
    dest: Path, expected: dict | None = None, *, index: IndexWriter | None = None
) -> tuple[dict, dict, list]:
    """Check the frozen layout and every existing receipt before writing or reading."""
    if any(path.is_symlink() or (path.is_file() and path.stat().st_nlink != 1) for path in dest.rglob("*")):
        raise ValueError("Unexpected link inside native collection")
    if not (dest / "manifest.json").is_file():
        raise ValueError("Expected a native collection manifest")
    manifest = json.loads((dest / "manifest.json").read_text())
    plan = manifest["plan"]
    if (
        manifest.get("format") != 1
        or manifest.get("fields") != list(fields_for(plan.get("bands")))
        or (expected is not None and plan != expected)
    ):
        raise ValueError("Inventory or fields differ from the frozen plan")
    # On replay keep the planner's processing order. JSON keys may be sorted.
    if expected is not None:
        plan = expected
    _check_plan(plan)
    if any(not (dest / name).is_dir() for name in ("complete", "groups", "catalog")):
        raise ValueError("Missing collection component")
    if any(p.stem not in plan["slots"] or p.suffix not in {".json", ".partial"} for p in (dest / "complete").iterdir()):
        raise ValueError("Unexpected completion record")
    if _seal_tree(dest / "groups", capture=index.layout if index else None) != manifest["layout"]:
        raise ValueError("Native collection layout or metadata changed")
    pending = []
    receipts = {}
    for group, members in plan["groups"].items():
        path = dest / "groups" / f"{group}.zarr"
        for slot, digest in enumerate(members):
            marker = dest / "complete" / f"{digest}.json"
            catalog = dest / "catalog" / digest
            binding = {"source_sha256": digest, "group": group, "slot": slot, "layout": manifest["layout"]}
            if marker.exists():
                receipt = json.loads(marker.read_text())
                if receipt != dict(
                    binding,
                    catalog=_seal_tree(catalog),
                    chunks=_slot_digest(path, slot, manifest["fields"], index=index),
                ):
                    raise ValueError(f"Invalid completion evidence for {digest}")
                receipts[digest] = receipt
            else:
                pending.append((path, slot, digest, catalog, marker, binding))
    return manifest, receipts, pending


def _membership(dest: Path, manifest: dict, receipts: dict) -> dict:
    """Derive one decision per revision from exactly the committed tables."""
    plan = manifest["plan"]
    if receipts.keys() != plan["slots"].keys():
        raise ValueError("Incomplete native collection")
    if {p.name for p in (dest / "catalog").iterdir()} != receipts.keys():
        raise ValueError("Unexpected catalogue inventory")
    catalog = GOESMetadataCatalog._from_slots(dest / "catalog", plan["slots"])
    selection = catalog.full_disk_selection(plan).set_index("source_sha256")
    decisions = selection[["status", "reason"]].to_dict("index")
    if decisions.keys() != receipts.keys():
        raise ValueError("Prepared decisions differ from the committed inventory")
    unresolved = {k: d["reason"] for k, d in decisions.items() if d["status"] not in ("eligible", "excluded")}
    if unresolved:
        raise ValueError(f"Unresolved prepared evidence: {unresolved}")
    return {
        "format": 1,
        "preparation": _PREPARATION
        if "bands" not in plan
        else {"rule": "abi-selected-thermal-positive-v1", "bands": plan["bands"], "support": _SUPPORT_RULE},
        "manifest": fingerprint(manifest),
        "receipts": fingerprint(receipts),
        "decisions": decisions,
    }


def _check_membership(dest: Path, manifest: dict, receipts: dict) -> dict:
    path = dest / "prepared.json"
    if not path.is_file():
        raise ValueError("No prepared membership for this native collection")
    index = _membership(dest, manifest, receipts)
    if json.loads(path.read_text()) != index:
        raise ValueError("Prepared membership or its evidence changed")
    return index["decisions"]


def _resume(dest: Path, plan: dict, headers: dict[str, _ScanHeader], *, prepare: bool) -> None:
    manifest, receipts, pending = _preflight(dest, plan)
    index = dest / "prepared.json"
    if index.exists():
        _check_membership(dest, manifest, receipts)
        return
    # No existing commitment is touched until the entire inventory has passed preflight.
    with zarr.config.set({"array.write_empty_chunks": True}):
        for path, slot, digest, catalog, marker, binding in pending:
            _write_slot(path, slot, digest, headers[digest], plan["slots"][digest]["grid"])
            chunks = _slot_digest(path, slot, manifest["fields"], sync=True)
            evidence = _save_catalog(catalog, headers[digest].record)
            receipts[digest] = dict(binding, catalog=evidence, chunks=chunks)
            _write_json(marker, receipts[digest])
    if prepare:
        _write_json(index, _membership(dest, manifest, receipts))
