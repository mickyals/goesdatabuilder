"""Time and integrity indexes for an immutable publication.

The pointer pins the root of one file. Each parent records the byte offset,
length and SHA-256 of each child. A query checks only the pages on its paths.
No file handle is retained in a lazy xarray or Dask task.
"""

import asyncio
import hashlib
import json
import struct
from collections import defaultdict
from collections.abc import AsyncIterator, Iterable, Iterator
from itertools import batched
from pathlib import Path
from typing import BinaryIO

import numpy as np
import pandas as pd
from zarr.abc.buffer import Buffer, BufferPrototype
from zarr.abc.store import ByteRequest, OffsetByteRequest, RangeByteRequest, Store, SuffixByteRequest
from zarr.core.sync import sync
from zarr.storage import LocalStore, StorePath

from goesdatabuilder.abi_netcdf import NATIVE_FIELDS, VALID_ORBITAL_SLOTS

# UTC nanoseconds, original revision, group, physical slot, platform.
_TIME = struct.Struct("<q32s32sQ3s")
_PAGE = 128
_EAST_SWITCH = np.datetime64("2025-04-07T15:10:00", "ns")
type Location = Path | StorePath


def east_platform(time: np.datetime64 | np.ndarray) -> np.ndarray:
    """Apply research precedence to observation instants, independently of storage."""
    return np.where(time < _EAST_SWITCH, "G16", "G19")


def _encode(value: object) -> bytes:
    return json.dumps(value, separators=(",", ":"), sort_keys=True).encode()


def _append(stream: BinaryIO, data: bytes) -> tuple[int, int, str]:
    start = stream.tell()
    stream.write(data)
    return start, len(data), hashlib.sha256(data).hexdigest()


def _local_range(path: Path, offset: int, size: int) -> bytes:
    if path.is_symlink() or not path.is_file():
        raise ValueError("Missing publication index")
    with path.open("rb") as stream:
        stream.seek(offset)
        return stream.read(size)


async def _read(path: Location, ref: list) -> bytes:
    offset, size, expected = ref
    if isinstance(path, Path):
        data = await asyncio.to_thread(_local_range, path, offset, size)
    else:
        value = await path.get(byte_range=RangeByteRequest(offset, offset + size))
        if value is None:
            raise ValueError("Missing publication index")
        data = value.to_bytes()
    if len(data) != size or hashlib.sha256(data).hexdigest() != expected:
        raise ValueError(f"Damaged publication index at offset {offset}")
    return data


def _table(stream: BinaryIO, rows: Iterable[tuple], *, temporal: bool = False) -> tuple:
    """Page ordered records and their inclusive key ranges, including ties across pages."""
    pages = []
    for batch in batched(rows, _PAGE):
        data = b"".join(_TIME.pack(*r) for r in batch) if temporal else _encode(batch)
        pages.append((batch[0][0], batch[-1][0], _append(stream, data)))
    height = 0
    while len(pages) > 1:
        pages = [(b[0][0], b[-1][1], _append(stream, _encode(b))) for b in batched(pages, _PAGE)]
        height += 1
    return height, pages[0][2] if pages else None


async def _entries(
    path: Location,
    table: list,
    lower: int | str | None = None,
    upper: int | str | None = None,
    *,
    temporal: bool = False,
) -> AsyncIterator:
    """Visit the pages overlapping a closed key range, in order."""
    height, ref = table
    if ref is None:
        return
    data = await _read(path, ref)
    if height:
        for first, last, child in json.loads(data):
            if (lower is None or lower <= last) and (upper is None or first <= upper):
                async for row in _entries(path, [height - 1, child], lower, upper, temporal=temporal):
                    yield row
    else:
        for row in _TIME.iter_unpack(data) if temporal else json.loads(data):
            if (lower is None or lower <= row[0]) and (upper is None or row[0] <= upper):
                yield row


def entries(
    path: Location,
    table: list,
    lower: int | str | None = None,
    upper: int | str | None = None,
    *,
    temporal: bool = False,
) -> Iterator:
    """Collect just the requested rows for the synchronous xarray opener."""

    async def selected() -> list:
        return [row async for row in _entries(path, table, lower, upper, temporal=temporal)]

    yield from sync(selected())


async def _lookup(path: Location, table: list, key: int | str) -> list | str:
    row = await anext(_entries(path, table, key, key), None)
    if row is None:
        raise ValueError(f"Missing publication index entry for {key}")
    return row[1]


class IndexWriter:
    """Collect the digests already computed during publication preflight.

    Each physical slot owns one directory of field pages. Each field page
    contains 32 bytes per chunk in row-major order. Only eligible revisions
    enter a timeline. The physical tables retain excluded revisions as well.
    """

    def __init__(self, stream: BinaryIO) -> None:
        self.stream = stream
        self.layout: dict[str, bytes] = {}
        self.proofs: dict[str, list] = defaultdict(list)

    def add_slot(self, group: str, slot: int, fields: dict[str, dict[str, bytes]]) -> None:
        """Write one scan's digests and discard them before the next scan."""
        if len(self.proofs[group]) != slot:
            raise ValueError("Nonsequential physical slot in publication index")
        pages = {}
        for name, chunks in fields.items():
            try:
                width = 1 + max(int(k.split("/")[1]) for k in chunks)
                data = b"".join(chunks[f"{i // width}/{i % width}"] for i in range(len(chunks)))
            except (IndexError, KeyError, ValueError, ZeroDivisionError) as exc:
                raise ValueError(f"Invalid completion evidence for {name} at slot {slot}") from exc
            pages[name] = (width, _append(self.stream, data))
        self.proofs[group].append(_append(self.stream, _encode(pages)))

    def finish(self, plan: dict, decisions: dict, orbits: dict, prepared_sha256: str) -> tuple:
        """Bind the verified layout, decisions and ordered time addresses to one root."""
        metadata = defaultdict(dict)
        for key, digest in self.layout.items():
            directory, name = key.split("/", 1)
            metadata[directory.removesuffix(".zarr")][name] = digest.hex()

        groups = []
        timelines = defaultdict(list)
        templates = {}
        unknown = False
        for group, members in sorted(plan["groups"].items()):
            positions = []
            for slot, digest in enumerate(members):
                binding = plan["slots"][digest]
                eligible = decisions[digest]["status"] == "eligible"
                positions.append((slot, (digest, eligible, self.proofs[group][slot])))
                if not eligible:
                    continue
                orbit = orbits[digest]
                if orbit not in VALID_ORBITAL_SLOTS:
                    unknown = True
                    continue
                templates.setdefault(orbit, group)
                ns = pd.Timestamp(binding["time"]).value
                platform = binding["platform_id"]
                if orbit == "GOES-East" and platform != east_platform(np.datetime64(ns, "ns")):
                    continue
                timelines[orbit].append((ns, bytes.fromhex(digest), bytes.fromhex(group), slot, platform.encode()))
            info = {
                "grid": plan["slots"][members[0]]["grid"],
                "positions": _table(self.stream, positions),
                "metadata": _table(
                    self.stream, sorted((k, v) for k, v in metadata[group].items() if not k.endswith("zarr.json"))
                ),
                "headers": {k: v for k, v in metadata[group].items() if k.endswith("zarr.json")},
            }
            groups.append((group, _append(self.stream, _encode(info))))
        root = {
            "prepared_sha256": prepared_sha256,
            "groups": _table(self.stream, groups),
            "unknown_orbit": unknown,
            "orbits": {
                orbit: (template, _table(self.stream, sorted(timelines[orbit]), temporal=True))
                for orbit, template in templates.items()
            },
        }
        return _append(self.stream, _encode(root))


def read_index(dest: Location, record: dict) -> dict:
    """Verify the root before interpreting any locations or slice bounds."""
    root = json.loads(sync(_read(dest / "index.bin", record["index"])))
    if root["prepared_sha256"] != record["prepared_sha256"]:
        raise ValueError("Publication index refers to another prepared inventory")
    return root


class VerifiedStore(Store):
    """Read only pinned keys and validate the same encoded buffers passed to Zarr.

    Every science chunk must exist, including all-zero flags. An absent
    metadata chunk is allowed only if it was absent at publication.
    """

    supports_writes = False
    supports_deletes = False
    supports_listing = True

    def __init__(self, dest: Location, index: dict, group: str) -> None:
        super().__init__(read_only=True)
        directory = dest / "groups" / f"{group}.zarr"
        self.directory = StorePath(LocalStore(directory, read_only=True)) if isinstance(directory, Path) else directory
        self.index_path = dest / "index.bin"
        ref = sync(_lookup(self.index_path, index["groups"], group))
        self.info = json.loads(sync(_read(self.index_path, ref)))

    def __eq__(self, other: object) -> bool:
        """Do not share Dask keys across different pinned views."""
        return self is other

    async def set(self, key: str, value: Buffer) -> None:
        """Refuse writes even on a writable backing store."""
        raise ValueError("Read-only publication")

    async def delete(self, key: str) -> None:
        """Never remove an object from a publication."""
        raise ValueError("Read-only publication")

    async def exists(self, key: str) -> bool:
        """Check existence through the pinned namespace."""
        return await (self.directory / key).exists()

    def list(self) -> AsyncIterator[str]:
        """List keys relative to this group only."""
        return self.list_prefix("")

    async def list_prefix(self, prefix: str) -> AsyncIterator[str]:
        """Restrict explicit listings to the selected group."""
        base = self.directory.path + "/" if self.directory.path else ""
        async for key in self.directory.store.list_prefix(base + prefix):
            yield key.removeprefix(base)

    async def list_dir(self, prefix: str) -> AsyncIterator[str]:
        """Resolve the fixed set of dataset variables without filesystem discovery."""
        if prefix:
            raise ValueError("Only a native group can be listed")
        for key in self.info["headers"]:
            if "/" in key:
                yield key.split("/")[0]
        yield "zarr.json"

    async def get(
        self, key: str, prototype: BufferPrototype | None = None, byte_range: ByteRequest | None = None
    ) -> Buffer | None:
        """Authenticate the exact buffer consumed by Zarr, including delayed reads."""
        name, _, suffix = key.partition("/")
        if key.endswith("zarr.json"):
            expected = self.info["headers"].get(key)
        elif name in NATIVE_FIELDS and suffix.startswith("c/"):
            _, slot, row, col = suffix.split("/")
            position = await _lookup(self.index_path, self.info["positions"], int(slot))
            width, field = json.loads(await _read(self.index_path, position[2]))[name]
            if not 0 <= int(col) < width or int(row) < 0:
                raise ValueError(f"Invalid chunk address {key}")
            offset = 32 * (int(row) * width + int(col))
            expected = (await _read(self.index_path, field))[offset : offset + 32].hex()
        else:
            row = await anext(_entries(self.index_path, self.info["metadata"], key, key), None)
            expected = row[1] if row else None
        value = await (self.directory / key).get(prototype)
        if value is None and expected is None:
            return None
        if value is None or hashlib.sha256(value.to_bytes()).hexdigest() != expected:
            raise ValueError(f"Missing or changed published object {key}")
        # A sharding codec can request just an index or a compressed range.
        # Authenticate the entire physical object before releasing any bytes.
        match byte_range:
            case RangeByteRequest(start=start, end=end):
                return value[start:end]
            case OffsetByteRequest(offset=start):
                return value[start:]
            case SuffixByteRequest(suffix=size):
                return value[-size:] if size else value[:0]
            case None:
                return value
            case _:
                raise ValueError("Unsupported byte range")

    async def get_partial_values(
        self, prototype: BufferPrototype, key_ranges: Iterable[tuple[str, ByteRequest | None]]
    ) -> list[Buffer | None]:
        """Use the checked path for batched accesses too."""
        return await asyncio.gather(*(self.get(key, prototype, span) for key, span in key_ranges))
