"""Copy a verified local generation to an exclusive immutable Zarr Store prefix."""

import asyncio
import csv
import filecmp
import json
from collections.abc import Iterator
from itertools import batched, product
from pathlib import Path
from tempfile import TemporaryDirectory

import zarr
from zarr.abc.store import Store
from zarr.core.buffer import default_buffer_prototype
from zarr.core.sync import sync
from zarr.storage import LocalStore, StorePath

from .build_time_series import _check_membership, _check_plan, _preflight
from .publication_index import IndexWriter, _read
from .publish_generation import _current, _record, _store_path


def _checked_keys(dest: Path, seal: dict) -> Iterator[str]:
    """Rebuild the entire index from the sealed local commitments before transfer."""
    if _record(dest)["prepared_sha256"] != seal["prepared_sha256"]:
        raise ValueError("Changed prepared inventory")
    plan = json.loads((dest / "manifest.json").read_bytes())["plan"]
    _check_plan(plan)
    # JSON sorts group names. Restore the planner's order of first observation
    # so physical page offsets match the published index exactly.
    slots = plan["slots"]
    groups = plan["groups"]
    order = sorted(groups, key=lambda g: (slots[groups[g][0]]["time"], groups[g][0]))
    plan["groups"] = {group: groups[group] for group in order}
    with TemporaryDirectory() as tmp:
        staged = Path(tmp) / "index.bin"
        with staged.open("xb") as stream:
            writer = IndexWriter(stream)
            manifest, receipts, _ = _preflight(dest, plan, index=writer)
            decisions = _check_membership(dest, manifest, receipts)
            orbits = {}
            for digest in slots:
                with (dest / "catalog" / digest / "observations.csv").open(newline="") as table:
                    orbits[digest] = next(csv.DictReader(table))["orbital_slot"]
            ref = writer.finish(plan, decisions, orbits, seal["prepared_sha256"])
        if list(ref) != seal["index"] or not filecmp.cmp(staged, dest / "index.bin", shallow=False):
            raise ValueError("Local publication index differs from verified content")

    # Enumerate exactly the declared keys. A recursive copy would include
    # unrelated files and could silently omit a missing chunk.
    def keys() -> Iterator[str]:
        yield from ("manifest.json", "prepared.json", "index.bin")
        for key in writer.layout:
            yield "groups/" + key
        for digest in slots:
            yield f"complete/{digest}.json"
            # The receipt covers the exact CSV inventory. A scan without
            # validation issues has no validation_errors.csv.
            for table in (dest / "catalog" / digest).iterdir():
                yield table.relative_to(dest).as_posix()
        for group in groups:
            for name in manifest["fields"]:
                field = f"groups/{group}.zarr/{name}"
                metadata = json.loads((dest / field / "zarr.json").read_bytes())
                chunks = metadata["chunk_grid"]["configuration"]["chunk_shape"]
                grid = (range((size + step - 1) // step) for size, step in zip(metadata["shape"], chunks, strict=True))
                for t, y, x in product(*grid):
                    yield f"{field}/c/{t}/{y}/{x}"

    return keys()


async def _transfer(dest: Path, prefix: StorePath, keys: Iterator[str], seal: bytes) -> None:
    prototype = default_buffer_prototype()

    async def copy(key: str, data: bytes | None = None) -> None:
        if data is None:
            data = await asyncio.to_thread((dest / key).read_bytes)
        target = prefix / key
        await target.set(prototype.buffer.from_bytes(data))
        stored = await target.get()
        if stored is None or stored.to_bytes() != data:
            raise ValueError(f"Store readback differs for {key}")

    for batch in batched(keys, zarr.config.get("async.concurrency")):
        async with asyncio.TaskGroup() as tasks:
            for key in batch:
                tasks.create_task(copy(key))
    # Require range access to the checked index before making this prefix readable.
    await _read(prefix / "index.bin", json.loads(seal)["index"])
    await copy("verified.json", seal)


def copy_generation(root: str | Path, store: Store | StorePath, *, expected_generation: str | None = None) -> StorePath:
    """Copy the current local format 2 generation and return its pinned StorePath.

    Use an empty prefix reserved for this writer. Store listing checks freshness
    but cannot exclude concurrent writers. Keep the local source immutable and
    the caller's store open. All copied objects are read back before the final
    verification record is installed. Never overwrite or clean up a failed
    prefix. Inspect an ambiguous final write before retrying at a new prefix.

    Parameters
    ----------
    root : str or Path
        Local publication directory containing CURRENT.json.
    store : Store or StorePath
        Writable, listable Zarr destination outside the local publication.
    expected_generation : str, optional
        Reject a different generation before writing the copy.

    Returns
    -------
    zarr.storage.StorePath
        Verified prefix for use with open_goes or open_published_groups.
    """
    root = Path(root).absolute()
    prefix = _store_path(store)
    backend = prefix.store
    if backend.read_only or not backend.supports_writes or not backend.supports_listing:
        raise ValueError("Copy requires a writable Store with listing support")
    if isinstance(backend, LocalStore) and (backend.root / prefix.path).resolve().is_relative_to(root.resolve()):
        raise ValueError("Choose a Store outside the local publication")
    sync(StorePath.open(backend, prefix.path))
    if not sync(backend.is_empty(prefix.path)):
        raise FileExistsError("Expected a fresh, empty Store prefix")
    dest, index = _current(root, expected_generation=expected_generation)
    if index is None:
        raise ValueError("Copy requires an indexed local publication")
    seal = (dest / "verified.json").read_bytes()
    keys = _checked_keys(dest, json.loads(seal))
    sync(_transfer(dest, prefix, keys, seal))
    return prefix
