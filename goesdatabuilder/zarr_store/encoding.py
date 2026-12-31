"""Lossless, slot-local Zarr v3 representations for signed ABI codes."""

from copy import deepcopy
from pathlib import Path

import numpy as np
import zarr
from zarr.abc.codec import Codec

_DEFAULT = {
    "chunks": [1, 452, 452],
    "shards": None,
    "filters": [],
    "serializer": {"name": "bytes", "endian": "little"},
    "compressors": [{"name": "zstd", "level": 0, "checksum": False}],
}


def normalize_encoding(value: dict | None) -> dict:
    """Freeze all options, including defaults, before a candidate is allocated."""
    if value is None:
        value = {}
    if not isinstance(value, dict) or value.keys() - _DEFAULT.keys():
        raise ValueError("Expected science encoding with chunks, shards, filters, serializer or compressors")
    result = deepcopy(_DEFAULT | value)
    for key in ("chunks", "shards"):
        shape = result[key]
        if key == "shards" and shape is None:
            continue
        if (
            not isinstance(shape, (list, tuple))
            or len(shape) != 3
            or any(type(n) is not int or n <= 0 for n in shape)
            or shape[0] != 1
        ):
            raise ValueError(f"{key} must be [1, y, x] with positive integers for slot-local recovery")
        result[key] = list(shape)
    if result["shards"] and any(s % c for s, c in zip(result["shards"], result["chunks"], strict=True)):
        raise ValueError("Each shard must contain whole chunks")
    if not isinstance(result["filters"], list) or not isinstance(result["compressors"], list):
        raise ValueError("Expected lists of filters and compressors")
    options(result)
    return result


def options(encoding: dict) -> dict:
    """Only allow reversible operations. Never import arbitrary recipe classes."""

    def codec(spec: dict, allowed: dict) -> Codec:
        if not isinstance(spec, dict) or not isinstance(spec.get("name"), str) or spec["name"] not in allowed:
            raise ValueError(f"Expected a lossless codec from {list(allowed)}")
        name = spec["name"]
        kwargs = {k: v for k, v in spec.items() if k != "name"}
        if name == "bytes" and kwargs.get("endian", "little") not in ("big", "little"):
            raise ValueError("Expected big or little endian")
        if name == "transpose":
            order = kwargs.get("order")
            if not isinstance(order, list) or any(type(i) is not int for i in order) or sorted(order) != [0, 1, 2]:
                raise ValueError("Transpose must permute the three dimensions")
        for key in ("level", "clevel", "blocksize", "typesize"):
            if key in kwargs and type(kwargs[key]) is not int:
                raise ValueError(f"Expected integer {key}")
        if "checksum" in kwargs and type(kwargs["checksum"]) is not bool:
            raise ValueError("Expected boolean checksum")
        try:
            return allowed[name](**kwargs)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Invalid {name} configuration: {exc}") from exc

    codecs = zarr.codecs
    compressors = {
        "zstd": codecs.ZstdCodec,
        "blosc": codecs.BloscCodec,
        "gzip": codecs.GzipCodec,
        "crc32c": codecs.Crc32cCodec,
    }
    return dict(
        chunks=tuple(encoding["chunks"]),
        shards=tuple(encoding["shards"]) if encoding["shards"] else None,
        filters=tuple(codec(spec, {"transpose": codecs.TransposeCodec}) for spec in encoding["filters"]),
        serializer=codec(encoding["serializer"], {"bytes": codecs.BytesCodec}),
        compressors=tuple(codec(spec, compressors) for spec in encoding["compressors"]),
    )


def check_shards(keys: Path, array: zarr.Array) -> None:
    """Reject missing inner chunks even for a genuine all-zero DQF.

    Zarr v3's default indexed sharding stores little-endian (offset, length)
    pairs at the end, followed by CRC32C. The full array read checks the CRC.
    Ignore padding beyond the disk, including partially occupied edge shards.
    """
    if array.shards is None:
        return
    _, sy, sx = array.shards
    _, cy, cx = array.chunks
    _, height, width = array.shape
    rows, cols = sy // cy, sx // cx
    size = rows * cols * 16
    for y in range(0, height, sy):
        for x in range(0, width, sx):
            path = keys / str(y // sy) / str(x // sx)
            with path.open("rb") as stream:
                stream.seek(-size - 4, 2)
                index = np.frombuffer(stream.read(size), dtype="<u8").reshape(rows, cols, 2)
            used = index[: (height - y + cy - 1) // cy, : (width - x + cx - 1) // cx]
            if (used == np.iinfo("uint64").max).any() or (used[..., 1] == 0).any():
                raise ValueError(f"Missing inner chunk in {path}")
