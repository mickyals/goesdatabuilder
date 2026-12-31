"""Publish a verified native generation on a bounded local POSIX filesystem."""

import filecmp
import hashlib
import json
import os
import re
from pathlib import Path
from tempfile import TemporaryDirectory

import netCDF4
import numpy as np
import xarray as xr
import zarr
from zarr.abc.store import Store
from zarr.core.sync import sync
from zarr.storage import StorePath

from goesdatabuilder.abi_netcdf import (
    BRIGHTNESS_TEMP_BANDS,
    Bands,
    fields_for,
    source_revision,
)
from goesdatabuilder.observation_catalog import Inventory, _disk_metadata

from .build_time_series import (
    _check_catalog,
    _check_membership,
    _coordinator,
    _packing_dtypes,
    _plan,
    _preflight,
    _ScanHeader,
    _slot_catalog,
    _sync,
    _write_json,
)
from .encoding import normalize_encoding, options
from .publication_index import IndexWriter, Location, read_index
from .write_scan import _rename_time


def _generation(root: Path, name: str, *, must_exist: bool = True) -> Path:
    if os.name != "posix":
        raise OSError("Publication requires a local POSIX directory")
    if not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", name):
        raise ValueError("Expected a single generation name")
    dest = root / "generations" / name
    for directory in (root, dest.parent, dest):
        if directory.is_symlink() or ((must_exist or directory.exists()) and not directory.is_dir()):
            raise ValueError(f"Expected a local directory without links: {directory}")
    return dest.resolve(strict=must_exist)


def _record(dest: Path) -> dict:
    index = dest / "prepared.json"
    if index.is_symlink() or not index.is_file():
        raise ValueError("No prepared membership for this generation")
    return {"format": 1, "generation": dest.name, "prepared_sha256": hashlib.sha256(index.read_bytes()).hexdigest()}


type Publication = str | Path | Store | StorePath


def _store_path(store: Store | StorePath) -> StorePath:
    """Keep the caller's configured backend and optional prefix intact."""
    if isinstance(store, StorePath):
        return store
    if isinstance(store, Store):
        return StorePath(store)
    raise TypeError("Supply a configured Zarr Store or StorePath")


def _current(root: Publication, *, expected_generation: str | None = None) -> tuple[Location, dict | None]:
    """Pin either a sealed Store prefix or one local pointer resolution."""
    if not isinstance(root, str | Path) or "://" in str(root):
        dest = _store_path(root)
        seal = sync((dest / "verified.json").get())
        if seal is None:
            raise ValueError("No sealed generation at this Store prefix")
        record = json.loads(seal.to_bytes())
        if (
            not isinstance(record, dict)
            or record.get("format") != 2
            or "index" not in record
            or "prepared_sha256" not in record
        ):
            raise ValueError("Expected a format 2 Store publication")
        if expected_generation is not None and record.get("generation") != expected_generation:
            raise ValueError("Unexpected Store generation")
        return dest, read_index(dest, record)
    root = Path(root).absolute()
    path = root / "CURRENT.json"
    if path.is_symlink() or not path.is_file():
        raise ValueError("No published collection")
    record = json.loads(path.read_bytes())
    if not isinstance(record, dict):
        raise ValueError("Invalid publication pointer")
    dest = _generation(root, record.get("generation"))
    if expected_generation is not None and dest.name != expected_generation:
        raise ValueError("Unexpected local generation")
    seal = dest / "verified.json"
    if seal.is_symlink() or not seal.is_file() or json.loads(seal.read_bytes()) != record:
        raise ValueError("Published generation differs from its verification record")
    if record.get("format") == 2 and "index" in record:
        return dest, read_index(dest, record)
    if record != _record(dest):
        raise ValueError("Published generation differs from its verification record")
    return dest, None


def _check_chunks(path: Path, group: xr.Dataset, plan: dict) -> None:
    """Missing chunks can decode as genuine zeros. Check their physical addresses."""
    ny, nx = group.sizes["y"], group.sizes["x"]
    layout = normalize_encoding(plan.get("encoding"))
    _, cy, cx = layout["shards"] or layout["chunks"]
    declarations = {}
    keys = {
        f"{k}/{i}/{j}"
        for k in range(group.sizes["time"])
        for i in range((ny + cy - 1) // cy)
        for j in range((nx + cx - 1) // cx)
    }
    for name in fields_for(plan.get("bands")):
        # Ask Zarr for its canonical physical declaration, including dtype-dependent
        # options (Blosc typesize, byte order for one-byte flags and shard index).
        dtype = group[name].dtype
        if dtype not in declarations:
            expected = zarr.create_array(
                store={}, zarr_format=3, shape=group[name].shape, dtype=dtype, fill_value=0, **options(layout)
            )
            declarations[dtype] = json.loads(
                expected.metadata.to_buffer_dict(zarr.core.buffer.default_buffer_prototype())["zarr.json"].to_bytes()
            )
        header = json.loads((path / name / "zarr.json").read_bytes())
        root = path / name / "c"
        if (
            any(
                header.get(k) != declarations[dtype][k]
                for k in ("chunk_grid", "chunk_key_encoding", "fill_value", "codecs")
            )
            or {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()} != keys
        ):
            raise ValueError(f"Unexpected chunk layout for {path.name} {name}")


def _verify_slot(group: xr.Dataset, slot: int, digest: str, header: _ScanHeader, dest: Path) -> bool:
    """Reopen signed NetCDF codes independently of the writer and check every native pair."""
    actual = group.isel(time=slice(slot, slot + 1)).drop_vars(list(header.fields))
    actual.attrs = {}
    if not actual.identical(header.metadata):
        raise ValueError(f"Stored axes, time or metadata differ for {digest}")
    record = header.record
    _disk_metadata(record, header.navigation, group.attrs["grid_id"])
    with source_revision(header.path) as (revision, _), netCDF4.Dataset(header.path, "r") as source:
        if revision != digest:
            raise ValueError(f"Source changed during verification for {digest}")
        source.set_auto_maskandscale(False)
        for stats in record["band_statistics"]:
            band = stats["band"]
            cmi, dqf = source[f"CMI_C{band:02d}"], source[f"DQF_C{band:02d}"]
            pair = []
            for field in (cmi, dqf):
                name = field.name
                shape, dtype, attrs = header.fields[name]
                data = group[name]
                if (
                    data.dims != ("time", "y", "x")
                    or data.shape != (group.sizes["time"], *shape)
                    or data.dtype != dtype
                ):
                    raise ValueError(f"Stored field definition differs for {digest} {name}")
                try:
                    np.testing.assert_equal(data.attrs, _rename_time(attrs), err_msg=name)
                except AssertionError as error:
                    raise ValueError(f"Stored field attributes differ for {digest} {name}") from error
                field.set_var_chunk_cache(size=4 * 1024 * 1024)
                raw = field[:]
                if not np.array_equal(data[slot].values, raw):
                    raise ValueError(f"Stored codes differ from source for {digest} {name}")
                pair.append(raw)
            # Count each declared, non-fill flag independently of the writer's
            # stripe mask. Include exclusions in the same source comparison.
            x, q = pair
            flags = set(dqf.flag_values) - {dqf._FillValue}
            missing = x == cmi._FillValue
            missing_q = np.count_nonzero(q == dqf._FillValue)
            valid = sum(np.count_nonzero(q == f) for f in flags)
            stats.update(
                joint_observed_count=sum(np.count_nonzero((q == f) & ~missing) for f in flags),
                cmi_missing_count=np.count_nonzero(missing),
                dqf_missing_count=missing_q,
                dqf_undeclared_count=q.size - missing_q - valid,
            )
    _check_catalog(dest / "catalog" / digest, _slot_catalog(record))
    return all(
        stats["joint_observed_count"] > 0
        for stats in record["band_statistics"]
        if stats["band"] in BRIGHTNESS_TEMP_BANDS
    )


def publish_generation(
    root: str | Path, generation: str, *, sources: Inventory, bands: Bands = None, encoding: dict | None = None
) -> Path:
    """Verify a prepared generation against its local originals and switch CURRENT.json.

    Build into root/generations/<generation> first. Keep that directory and all
    previously published generations unchanged. The atomic rename is the reader
    transition. A failed directory sync after rename can leave the new pointer
    visible, so inspect it before retrying. No generation is deleted.

    Parameters
    ----------
    root : str or Path
        Local POSIX publication directory with a single coordinator.
    generation : str
        Prepared child name under generations.
    sources : list of paths or mapping
        Same local paths or labelled inventory used for construction, including
        known gaps and excluded scans. Input order may change.
    bands, encoding : optional
        Same build selection and lossless encoding used for the candidate.

    Returns
    -------
    pathlib.Path
        Verified generation directory, retained for existing readers.
    """
    root = Path(root).absolute()
    dest = _generation(root, generation)
    current = root / "CURRENT.json"
    seal = dest / "verified.json"
    with _coordinator(root), _coordinator(dest), TemporaryDirectory(dir=dest.parent, prefix=".index-") as tmp:
        previous = _current(root)[0] if current.exists() or current.is_symlink() else None
        prepared = _record(dest)
        headers = {}
        plan = _plan(sources, None, headers, bands=bands, encoding=encoding)
        # Build the lookup file only when publishing. Capture the very bytes
        # checked against the receipts, including chunks whose contents are zero.
        existing = json.loads(seal.read_bytes()) if seal.exists() else None
        indexed = existing is None or existing.get("format") == 2
        staged = Path(tmp) / "index.bin"
        record = prepared
        with staged.open("xb") as stream:
            writer = IndexWriter(stream) if indexed else None
            manifest, receipts, _ = _preflight(dest, plan, index=writer)
            decisions = _check_membership(dest, manifest, receipts)
            if writer is not None:
                orbits = {key: h.record["global_attrs"].get("orbital_slot") for key, h in headers.items()}
                reference = writer.finish(plan, decisions, orbits, prepared["prepared_sha256"])
                record = dict(prepared, format=2, index=list(reference))
        index = dest / "index.bin"
        if existing is not None:
            if existing != record or (indexed and not filecmp.cmp(staged, index, shallow=False)):
                raise ValueError("Verified generation changed")
        if previous == dest:
            _sync(root)
            return dest
        for key, members in plan["groups"].items():
            path = dest / "groups" / f"{key}.zarr"
            with xr.open_zarr(path, chunks=None, decode_cf=False, consolidated=False) as group:
                grid = plan["slots"][members[0]]["grid"]
                expected = {"group_id": key, "grid_id": grid}
                if "packing_dtypes" in group.attrs:
                    expected["packing_dtypes"] = _packing_dtypes(headers[members[0]].fields)
                if group.attrs != expected or group.sizes["time"] != len(members):
                    raise ValueError(f"Unexpected native group {key}")
                _check_chunks(path, group, plan)
                for slot, digest in enumerate(members):
                    eligible = _verify_slot(group, slot, digest, headers[digest], dest)
                    if eligible != (decisions[digest]["status"] == "eligible"):
                        raise ValueError(f"Prepared selection differs from source support for {digest}")
        if _record(dest) != prepared:
            raise ValueError("Prepared membership changed during verification")
        if existing is None:
            _sync(staged)
            staged.replace(index)
            _write_json(seal, record)
        _sync(dest)
        _sync(dest.parent)
        _sync(root)
        _write_json(current, record)
    return dest
