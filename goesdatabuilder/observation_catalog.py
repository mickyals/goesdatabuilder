"""Inspect ABI declarations and measure full-disk support independently of storage."""

import json
import logging
import re
from collections.abc import Iterable, Iterator, Mapping
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime
from functools import partial
from itertools import batched
from multiprocessing import get_context
from os import PathLike
from pathlib import Path
from typing import Any

import netCDF4
import numpy as np
import pandas as pd
import xarray as xr

from . import abi_netcdf
from .abi_netcdf import _validate_source, grid_id, open_abi_netcdf, source_revision, validate_references
from .geographic_selection import daylight_counts

logger = logging.getLogger(__name__)

type Inventory = Mapping[str, str | Path | None] | list[str | Path] | tuple[str | Path, ...]


def _source_paths(sources: Inventory) -> dict[str, Path | None]:
    """Keep explicit labels verbatim. Name list entries by their full local paths."""
    if isinstance(sources, Mapping):
        if any(not isinstance(label, str) or not label.strip() for label in sources):
            raise ValueError("Inventory entries require a nonempty string key")
        entries = sources.items()
    elif isinstance(sources, (list, tuple)):
        entries = ((None, value) for value in sources)
    else:
        raise ValueError("Expected a list of local paths or a labelled mapping")
    result = {}
    for label, value in entries:
        if label is not None and value is None:
            result[label] = None
            continue
        if not isinstance(value, (str, PathLike)) or not str(value).strip() or "://" in str(value):
            raise ValueError(f"Expected a local path for {label or 'each list entry'}")
        path = Path(value).absolute()
        result[label if label is not None else str(path)] = path
    return result


_TIME_COLUMNS = (
    "time_coverage_start",
    "time_coverage_end",
    "date_created",
    "time",
    "time_bounds_start",
    "time_bounds_end",
)
_TABLES = {
    "observations.csv": "_observations",
    "band_statistics.csv": "_band_statistics",
    "global_data_quality.csv": "_data_quality",
    "validation_errors.csv": "_validation_errors",
}
_EXPORTS = _TABLES | {"sources.csv": "_sources"}
_SOURCE_COLUMNS = ["label", "file_path", "source_sha256", "status"]
_REVISION = ("observation_id", "dataset_name", "source_sha256")
_SUPPORT_RULE = "abi-full-disk-joint-v1"
_COUNTS = ("joint_observed_count", "cmi_missing_count", "dqf_missing_count", "dqf_undeclared_count")
_INTEGER_COLUMNS = ("outlier_count", "grid_height", "grid_width", "earth_pixel_count", "daylight_pixel_count", *_COUNTS)


def _decode_source(raw: xr.Dataset) -> xr.Dataset:
    # CF time decoding samples both endpoints before inspection reads the values.
    # Keep only the scalar time and two bounds in memory across these accesses.
    for name, size in (("t", 1), ("time_bounds", 2)):
        if name in raw.variables and raw.variables[name].size == size:
            raw.variables[name].load()
    return xr.decode_cf(raw)


def _band_support(cmi: xr.DataArray, dqf: xr.DataArray) -> dict[str, int]:
    """Count joint support over the full source rectangle in bounded, aligned stripes."""
    counts = dict.fromkeys(_COUNTS, 0)
    # Two source chunk rows on the reference files.
    stripe = 452
    for start in range(0, cmi.sizes["y"], stripe):
        rows = slice(start, start + stripe)
        x, q = cmi.isel(y=rows).values, dqf.isel(y=rows).values
        missing_x = x == cmi.attrs["_FillValue"]
        missing_q = q == dqf.attrs["_FillValue"]
        # For the small ABI vocabularies, direct comparisons avoid a table lookup per pixel.
        declared = np.isin(q, dqf.attrs["flag_values"], kind="sort")
        counts["cmi_missing_count"] += int(np.count_nonzero(missing_x))
        counts["dqf_missing_count"] += int(np.count_nonzero(missing_q))
        counts["dqf_undeclared_count"] += int(np.count_nonzero(~missing_q & ~declared))
        counts["joint_observed_count"] += int(np.count_nonzero(~missing_x & ~missing_q & declared))
    return counts


def _time_issues(attrs: dict) -> list[str]:
    issues = []
    for prefix, label in (("time_coverage", "scan"), ("time_bounds", "coordinate")):
        start, end = attrs.get(f"{prefix}_start"), attrs.get(f"{prefix}_end")
        if pd.isna(start) or pd.isna(end) or start >= end:
            issues.append(f"Missing or non-increasing {label} bounds")
        if pd.isna(attrs.get("time")) or pd.isna(start) or pd.isna(end) or not start <= attrs["time"] <= end:
            issues.append(f"Missing observation time or time outside {label} bounds")
    return issues


def _disk_metadata(record: dict, decoded: xr.Dataset, grid: str) -> None:
    """Attach geometry and rule once, independently of the paired array traversal."""
    source_sha256 = record["global_attrs"]["source_sha256"]
    if not source_sha256 or not re.fullmatch("[0-9a-f]{64}", source_sha256):
        raise ValueError("Full-disk evidence requires a source SHA-256")
    attrs = record["global_attrs"]
    attrs.update(
        grid_id=grid, grid_height=decoded.sizes["y"], grid_width=decoded.sizes["x"], support_rule=_SUPPORT_RULE
    )
    attrs.update(
        daylight_method="usno-geometric-midpoint-v1",
        earth_pixel_count=None,
        daylight_pixel_count=None,
        daylight_fraction=None,
    )
    if not _time_issues(attrs):
        earth, lit = daylight_counts(decoded)
        attrs.update(earth_pixel_count=earth, daylight_pixel_count=lit, daylight_fraction=lit / earth)
    for stats in record["band_statistics"]:
        stats.update(grid_id=grid, support_rule=_SUPPORT_RULE)


def _full_disk_decision(slot: dict, observations: list, bands: list, quality: list, required: list) -> tuple[str, str]:
    """Check one planned revision. Unresolved evidence takes precedence over exclusion."""
    # A separate full-source audit can contain more bands than this build.
    if required != abi_netcdf.ALL_BANDS:
        bands = [row for row in bands if row.get("band") in required]
    if len(observations) != 1 or len(quality) != 1:
        return "unresolved", "Expected one observation and one keyed quality row"
    obs = observations[0]
    for row in (obs, *quality, *bands):
        if any(row.get(key) != slot[key] for key in ("observation_id", "dataset_name")):
            return "unresolved", "Conflicting source identity"
    if any(obs.get(key) != slot[key] for key in ("platform_id", "instrument_id", "scene_id")):
        return "unresolved", "Conflicting instrument or scene"
    if _time_issues(obs) or [obs[k].isoformat() for k in ("time", "time_bounds_start", "time_bounds_end")] != [
        slot["time"],
        *slot["time_bounds"],
    ]:
        return "unresolved", "Invalid or conflicting scan time or bounds"
    if obs.get("support_rule") != _SUPPORT_RULE or obs.get("grid_id") != slot["grid"]:
        return "unresolved", "Missing full-disk measurement or conflicting grid or rule"
    height, width = obs.get("grid_height"), obs.get("grid_width")
    if any(not isinstance(n, int) or n <= 0 for n in (height, width)):
        return "unresolved", "Missing or invalid full-disk dimensions"
    size = height * width
    ids = [b.get("band") for b in bands]
    invalid = [f"C{b:02d}" for b in required if ids.count(b) != 1]
    if invalid or len(ids) != len(required):
        return "unresolved", "Missing, duplicate or unexpected band rows " + ", ".join(invalid)
    excluded = []
    for row in bands:
        band = row["band"]
        if not isinstance(band, int):
            return "unresolved", "Invalid band number"
        if row.get("grid_id") != slot["grid"] or row.get("support_rule") != _SUPPORT_RULE:
            return "unresolved", f"C{band:02d} grid or rule mismatch"
        if row.get("has_cmi") is not True or row.get("has_dqf") is not True:
            return "unresolved", f"C{band:02d} missing CMI or DQF"
        counts = [row.get(key) for key in _COUNTS]
        if any(not isinstance(n, int) or not 0 <= n <= size for n in counts):
            return "unresolved", f"C{band:02d} missing or invalid counts"
        joint, cm, qm, unknown = counts
        # Intersection bounds from the two marginal missing counts.
        if not size - cm - qm - unknown <= joint <= size - max(cm, qm + unknown):
            return "unresolved", f"C{band:02d} inconsistent counts"
        if band in abi_netcdf.BRIGHTNESS_TEMP_BANDS and joint == 0:
            excluded.append(f"C{band:02d}")
    if excluded:
        return "excluded", "No joint support for " + ", ".join(sorted(excluded))
    return "eligible", ""


def discover_goes_files(
    paths: str | PathLike | Iterable[str | PathLike], *, recursive: bool = True, sort: bool = True
) -> list[Path]:
    """Resolve local sources without reading any science arrays.

    Parameters
    ----------
    paths : path-like or iterable of paths
        NetCDF file, newline-delimited list, directory or exported catalogue.
        An observations.csv in a directory takes precedence over discovery.
    recursive : bool, optional
        Descend into subdirectories when discovering .nc files (default True).
    sort : bool, optional
        By default, omit nonmatching filenames and sort by filename coverage
        start. False keeps the input order and includes unmatched names.

    Returns
    -------
    list of pathlib.Path
        Candidate paths. The planner orders observations by decoded time.

    Raises
    ------
    ValueError
        If sorting is requested and no filenames match the ABI pattern.
    """
    if isinstance(paths, (str, PathLike)):
        path = Path(paths)
        if path.is_dir():
            if GOESMetadataCatalog.csv_exists(path):
                paths = GOESMetadataCatalog.files_from_csv(path)
            else:
                paths = path.glob("**/*.nc" if recursive else "*.nc")
        elif path.suffix == ".nc":
            paths = [path]
        else:
            paths = path.read_text().splitlines()
    files = [Path(item) for item in paths]
    if not sort:
        return files
    timed = [(m["start"], f) for f in files if (m := abi_netcdf.GOES_FILENAME_PATTERN.fullmatch(f.name))]
    if not timed:
        raise ValueError("No valid GOES MCMIP filenames")
    return [f for _, f in sorted(timed)]


def inspect_decoded_scan(ds: xr.Dataset, *, source_sha256: str | None = None) -> dict:
    """Inspect a decoded source and return its catalogue record.

    The caller owns the xarray dataset and may supply an independently
    measured lowercase SHA-256 digest. Broken references or invalid identities
    raise ValueError. Reported statistics and quality issues remain separate
    from measured pixel support. No full-disk measurement is performed.
    """
    validate_references(ds)
    return _extract_record(ds, source_sha256)


def inspect_packed_scan(
    raw: xr.Dataset, *, source_sha256: str, measure_full_disk: bool = False
) -> tuple[xr.Dataset, dict]:
    """Validate a packed full-disk source without taking ownership of the file.

    Parameters
    ----------
    raw : xarray.Dataset
        Original fields and packing attributes from open_abi_netcdf.
    source_sha256 : str
        Independently measured lowercase digest of the source file.
    measure_full_disk : bool, optional
        Read all band pairs to measure support and compute daylight geometry.
        The default inspection reads metadata and coordinates only.

    Returns
    -------
    xarray.Dataset, dict
        Decoded view and catalogue record. Load data from the view before
        closing raw. Missing measurements and missing flags remain distinct.
    """
    decoded = _decode_source(raw)
    _validate_source(raw, decoded)
    record = _extract_record(decoded, source_sha256)
    if measure_full_disk:
        _disk_metadata(record, decoded, grid_id(raw, decoded))
        for stats in record["band_statistics"]:
            band = stats["band"]
            stats.update(_band_support(raw[f"CMI_C{band:02d}"], raw[f"DQF_C{band:02d}"]))
    return decoded, record


def _extract_record(ds: xr.Dataset, source_sha256: str | None) -> dict:
    if source_sha256 is not None and not re.fullmatch("[0-9a-f]{64}", source_sha256):
        raise ValueError("Invalid source SHA-256")
    attrs = _extract_global_attrs(ds)
    if not attrs.get("observation_id") or not attrs.get("dataset_name"):
        raise ValueError("Missing observation ID or source dataset name")
    for key, allowed in (
        ("orbital_slot", abi_netcdf.VALID_ORBITAL_SLOTS),
        ("platform_id", abi_netcdf.VALID_PLATFORMS),
        ("scene_id", abi_netcdf.VALID_SCENE_IDS),
    ):
        if attrs.get(key) and attrs[key] not in allowed:
            raise ValueError(f"Invalid {key}: {attrs[key]}")
    attrs["source_sha256"] = source_sha256
    revision = {name: attrs[name] for name in _REVISION}
    bands = _extract_band_statistics(ds)
    issues = [f"Missing outlier count for C{b['band']:02d}" for b in bands if b["outlier_count"] is None]
    if not attrs.get("orbital_slot"):
        issues.append("Missing orbital slot")
    issues.extend(_time_issues(attrs))
    attrs["inspection_issues"] = json.dumps(issues)
    return {
        "global_attrs": attrs,
        "band_statistics": [revision | band for band in bands],
        "data_quality": revision
        | {
            f"{kind.lower()}_errors_percent": float(ds[var].values.item())
            for kind in ("GRB", "L0")
            if (var := f"percent_uncorrectable_{kind}_errors") in ds
        },
        "issues": issues,
    }


def _extract_global_attrs(ds: xr.Dataset) -> dict:
    """Extract one scan and distinguish coverage, observation time and coordinate bounds."""
    metadata = {}

    for source_attr, target_name in abi_netcdf.PROMOTED_ATTRS.items():
        if source_attr in ds.attrs:
            value = ds.attrs[source_attr]
            # Convert numpy types to Python native
            if isinstance(value, (np.integer, np.floating)):
                value = value.item()
            elif isinstance(value, np.ndarray):
                value = value.item() if value.size == 1 else str(value)
            metadata[target_name] = value

    # Global coverage strings are rounded separately from the coordinate bounds.
    for key in ("time_coverage_start", "time_coverage_end", "date_created"):
        metadata[key] = pd.to_datetime(metadata.get(key, pd.NaT), format="ISO8601", errors="coerce", utc=True)
    metadata["time"] = metadata["time_bounds_start"] = metadata["time_bounds_end"] = pd.NaT
    if "t" in ds:
        time = ds["t"]
        if time.ndim or time.dtype.kind != "M":
            raise ValueError("Expected one CF-decoded observation time")
        metadata["time"] = pd.Timestamp(time.values[()], tz="UTC")
        name = time.attrs.get("bounds", time.encoding.get("bounds"))
        if name:
            bounds = ds[name]
            if bounds.shape != (2,) or bounds.dtype.kind != "M":
                raise ValueError("Expected two CF-decoded scan bounds")
            metadata["time_bounds_start"], metadata["time_bounds_end"] = pd.to_datetime(bounds.values, utc=True)
    return metadata


def _extract_band_statistics(ds: xr.Dataset) -> list[dict]:
    """Read reported scalars, retaining absent counts as unknown."""
    band_stats = []

    for band in abi_netcdf.ALL_BANDS:
        band_str = f"C{band:02d}"

        stats = {
            "outlier_count": None,
            "band": band,
        }

        kind, label = (
            ("reflectance_factor", "reflectance")
            if band in abi_netcdf.REFLECTANCE_BANDS
            else ("brightness_temperature", "brightness_temp")
        )
        for metric in ("min", "max", "mean", "std_dev"):
            var_name = f"{metric}_{kind}_{band_str}"
            if var_name in ds:
                stats[f"{metric}_{label}"] = float(ds[var_name].values.item())

        # Outlier count (all bands)
        outlier_var = f"outlier_pixel_count_{band_str}"
        if outlier_var in ds:
            value = ds[outlier_var].values.item()
            stats["outlier_count"] = None if pd.isna(value) else int(value)

        # Check if CMI exists for this band
        cmi_var = f"CMI_{band_str}"
        stats["has_cmi"] = cmi_var in ds
        stats["has_dqf"] = f"DQF_{band_str}" in ds

        band_stats.append(stats)

    return band_stats


def _inspect_file(
    file_path: str | PathLike, *, hash_source: bool, measure_full_disk: bool, engine: str = "netcdf4"
) -> tuple[dict | None, dict | None]:
    """Read and close one file in its owning process. Only metadata crosses the process boundary."""
    file_path = Path(file_path)
    try:
        if not abi_netcdf.GOES_FILENAME_PATTERN.fullmatch(file_path.name):
            raise ValueError("Invalid GOES filename pattern")
        if not file_path.is_file():
            raise ValueError("File not found or not a regular file")
        with (
            source_revision(file_path, hash_source=hash_source or measure_full_disk) as (digest, size),
            open_abi_netcdf(file_path, engine=engine) as raw,
        ):
            if measure_full_disk:
                _, metadata = inspect_packed_scan(raw, source_sha256=digest, measure_full_disk=True)
            else:
                metadata = inspect_decoded_scan(_decode_source(raw), source_sha256=digest)
        metadata["global_attrs"].update(file_path=str(file_path.absolute()), file_size_mb=size / (1024**2))
        return metadata, None
    except Exception as exc:
        return None, {
            "file_path": str(file_path.absolute()),
            "error_message": f"Failed to extract metadata: {exc}",
            "timestamp": pd.Timestamp.now(),
        }


def _scan_records(
    paths: Iterable[str | PathLike], workers: int, *, hash_sources: bool, measure_full_disk: bool
) -> Iterator[tuple[dict | None, dict | None]]:
    """Keep the submission queue bounded and emit results in input order."""
    if type(workers) is not int or workers < 1:
        raise ValueError("workers must be a positive integer")
    inspect = partial(_inspect_file, hash_source=hash_sources, measure_full_disk=measure_full_disk)
    if workers == 1:
        yield from map(inspect, paths)
        return
    # Each worker opens its own NetCDF handles without inheriting the parent's HDF5 state.
    # A complete scan can otherwise retain decompressed chunks from all 32 fields.
    initialize = partial(netCDF4.set_chunk_cache, size=4 * 1024 * 1024)
    with ProcessPoolExecutor(workers, mp_context=get_context("spawn"), initializer=initialize) as pool:
        for batch in batched(paths, 16 * workers):
            yield from pool.map(inspect, batch)


class GOESMetadataCatalog:
    """Hold observation, band, quality and validation tables for a local inventory.

    Representation invariants
    -------------------------
    A keyed metric references an observation by ID, dataset name and source
    digest. Unhashed discovery rows have an unknown digest. Legacy tables
    retain their original keys and cannot be extended with keyed rows.
    Reported statistics never establish measured support. Full-disk selection
    requires exactly one observation, one quality row and one row per band per
    planned revision. Public table access returns copies.
    """

    def __init__(self) -> None:
        """Start with empty tables and no filesystem side effects."""
        self._sources = pd.DataFrame()
        self._observations = pd.DataFrame()
        self._band_statistics = pd.DataFrame()
        self._data_quality = pd.DataFrame()
        self._validation_errors = pd.DataFrame()
        self._pending_errors = []

    @classmethod
    def from_inventory(
        cls, sources: Inventory, *, measure_full_disk: bool = False, workers: int = 1
    ) -> "GOESMetadataCatalog":
        """Inspect a build inventory, keeping all source labels and one record per digest.

        Supply local paths or a mapping from original locators to local copies.
        Only an explicit None records a gap. Keep failed copies in the inventory
        and inspect validation_errors before building. No network access occurs.
        """
        paths = _source_paths(sources)
        catalog = cls()
        files = dict.fromkeys(path for path in paths.values() if path is not None)
        digests = {}
        catalog._collect(_scan_records(files, workers, hash_sources=True, measure_full_disk=measure_full_disk), digests)
        rows = []
        for label, path in paths.items():
            location = str(path) if path is not None else ""
            digest = digests.get(location, "")
            status = "inspected" if digest else "error" if location else "gap"
            rows.append((label, location, digest, status))
        catalog._sources = pd.DataFrame(rows, columns=_SOURCE_COLUMNS)
        return catalog

    def scan_file(
        self,
        file_path: str | PathLike,
        engine: str = "netcdf4",
        *,
        hash_source: bool = False,
        measure_full_disk: bool = False,
    ) -> dict | None:
        """Inspect one local scan without adding its successful record to the tables.

        Return a metadata record, or None after recording the failure in
        validation_errors. Set hash_source to identify the file revision.
        Measuring full-disk support also hashes the file and reads all pairs.
        Use scan_files or scan_directory to accumulate successful records.
        """
        record, error = _inspect_file(
            file_path, engine=engine, hash_source=hash_source, measure_full_disk=measure_full_disk
        )
        if error is not None:
            self._pending_errors.append(error)
        return record

    def scan_files(
        self,
        file_paths: Iterable[str | PathLike],
        *,
        hash_sources: bool = False,
        measure_full_disk: bool = False,
        workers: int = 1,
    ) -> "GOESMetadataCatalog":
        """Append successful records in input order and return this catalogue.

        Invalid inputs appear in validation_errors. By default, inspection
        omits the byte digest and full-disk statistics. Set hash_sources for
        revision identity or measure_full_disk for both digest and support.

        Use workers > 1 to inspect independent files in separate processes.
        The default runs in the calling process. Only the parent adds rows.
        An invalid worker count or an unkeyed legacy catalogue raises ValueError.
        """
        if not self._observations.empty and "source_sha256" not in self._observations:
            raise ValueError("Keep the legacy catalog separate and scan into a new catalog")
        self._collect(
            _scan_records(file_paths, workers, hash_sources=hash_sources, measure_full_disk=measure_full_disk)
        )
        return self

    def _collect(
        self, records: Iterator[tuple[dict | None, dict | None]], digests: dict[str, str] | None = None
    ) -> None:
        """Share batch inspection. Only a newly hashed inventory can establish byte aliases."""
        seen = set()
        observations, bands, quality = [], [], []
        for record, error in records:
            if error is not None:
                self._pending_errors.append(error)
                continue
            attrs = record["global_attrs"]
            if digests is not None:
                digest = attrs["source_sha256"]
                digests[attrs["file_path"]] = digest
                if digest in seen:
                    continue
                seen.add(digest)
            observations.append(attrs)
            bands.extend(record["band_statistics"])
            quality.append(record["data_quality"])
        self._add_rows(observations, bands, quality)
        self._flush_errors()

    def scan_directory(
        self,
        directory: str | PathLike,
        pattern: str = "**/*.nc",
        *,
        hash_sources: bool = False,
        measure_full_disk: bool = False,
        workers: int = 1,
    ) -> "GOESMetadataCatalog":
        """Scan paths matching a directory glob and return this catalogue.

        The default pattern includes nested .nc files. Matching paths with
        invalid filenames appear in validation_errors. Hashing, full-disk
        measurement and worker count follow scan_files. A missing directory
        raises ValueError.
        """
        root = Path(directory)
        if not root.is_dir():
            raise ValueError(f"Directory not found: {root}")
        return self.scan_files(
            sorted(root.glob(pattern)), hash_sources=hash_sources, measure_full_disk=measure_full_disk, workers=workers
        )

    def _add_rows(self, observations: list, band_stats_list: list, data_quality_list: list) -> None:
        # Single concat at end for each dataframe
        if observations:
            new_obs_df = pd.DataFrame(observations)
            new_stats_df = pd.DataFrame(band_stats_list)
            new_dq_df = pd.DataFrame(data_quality_list)
            for frame in (new_obs_df, new_stats_df, new_dq_df):
                frame["source_sha256"] = frame["source_sha256"].astype("str")
                for column in frame.columns.intersection(_INTEGER_COLUMNS):
                    frame[column] = frame[column].astype("Int64")
            self._observations = pd.concat([self._observations, new_obs_df], ignore_index=True)
            self._band_statistics = pd.concat([self._band_statistics, new_stats_df], ignore_index=True)
            self._data_quality = pd.concat([self._data_quality, new_dq_df], ignore_index=True)

    def _flush_errors(self) -> None:
        if self._pending_errors:
            new_errors_df = pd.DataFrame(self._pending_errors)
            self._validation_errors = pd.concat([self._validation_errors, new_errors_df], ignore_index=True)
            self._pending_errors = []

    @staticmethod
    def files_from_csv(output_dir: str | PathLike) -> list[str]:
        """Read only the paths required for observation discovery."""
        path = Path(output_dir) / "observations.csv"
        return pd.read_csv(path, usecols=["file_path"])["file_path"].to_list()

    @staticmethod
    def csv_exists(output_dir: str | PathLike, all_files: bool = False) -> bool:
        """Discover observations by default. Request all four physical tables explicitly."""
        root = Path(output_dir)
        names = _TABLES if all_files else ("observations.csv",)
        return all((root / name).is_file() for name in names)

    def to_csv(self, output_dir: str | PathLike) -> None:
        """Write a catalog snapshot. Omit an empty error table on first export."""
        self._write_csv(Path(output_dir), append=False)

    def append_to_csv(self, output_dir: str | PathLike) -> None:
        """Check every affected header before appending any rows."""
        self._write_csv(Path(output_dir), append=True)

    def _write_csv(self, root: Path, *, append: bool) -> None:
        self._flush_errors()
        root.mkdir(parents=True, exist_ok=True)
        pending = {}
        for filename, attr in _EXPORTS.items():
            frame = getattr(self, attr)
            path = root / filename
            exists = path.is_file() and path.stat().st_size > 0
            if frame.empty:
                if exists and not append and attr != "_validation_errors":
                    raise ValueError(f"Empty snapshot would leave stale {filename}. Choose a new directory")
                if exists and not append:
                    # Do not carry errors from an earlier snapshot into a clean one.
                    pending[path] = pd.read_csv(path, nrows=0), False
                continue
            if exists:
                columns = pd.read_csv(path, nrows=0).columns
                if ("source_sha256" in columns) != ("source_sha256" in frame):
                    raise ValueError(f"Cannot mix legacy and revision-keyed {filename}. Choose a new directory")
                if append:
                    if set(columns) != set(frame.columns):
                        raise ValueError(f"Column mismatch in {filename}")
                    frame = frame[columns]
            pending[path] = frame, append and exists
        for path, (frame, extend) in pending.items():
            frame.to_csv(path, mode="a" if extend else "w", header=not extend, index=False)
            logger.info("Wrote %d rows to %s", len(frame), path)

    @classmethod
    def from_csv(cls, output_dir: str | PathLike) -> "GOESMetadataCatalog":
        """Load available tables, retaining legacy quality rows without inferring identities."""
        root = Path(output_dir)
        catalog = cls()
        for filename, attr in _EXPORTS.items():
            path = root / filename
            if not path.is_file() or (attr == "_validation_errors" and path.stat().st_size == 0):
                continue
            if attr == "_sources":
                # Locators and labels such as "NA" and "001" are exact text.
                catalog._sources = pd.read_csv(path, dtype=str, keep_default_na=False)
                if set(catalog._sources) != set(_SOURCE_COLUMNS) or catalog._sources.label.str.strip().eq("").any():
                    raise ValueError("Invalid source inventory columns or labels")
                continue
            frame = pd.read_csv(
                path,
                dtype={
                    "source_sha256": "str",
                    "grid_id": "str",
                    **dict.fromkeys(_INTEGER_COLUMNS, "Int64"),
                },
            )
            if attr == "_observations":
                for key in _TIME_COLUMNS:
                    if key in frame:
                        frame[key] = pd.to_datetime(frame[key], format="ISO8601", utc=True)
            if attr == "_validation_errors" and "timestamp" in frame:
                frame["timestamp"] = pd.to_datetime(frame["timestamp"], format="ISO8601")
            setattr(catalog, attr, frame)
        if any(
            "source_sha256" in frame
            for frame in (catalog._observations, catalog._band_statistics, catalog._data_quality)
        ):
            if not set(_REVISION).issubset(catalog._observations):
                raise ValueError("Missing source revision columns in catalog observations")
            revisions = pd.MultiIndex.from_frame(catalog._observations[list(_REVISION)])
            for table in (catalog._band_statistics, catalog._data_quality):
                if table.empty:
                    continue
                if not set(_REVISION).issubset(table):
                    raise ValueError("Missing source revision columns in catalog metrics")
                keys = pd.MultiIndex.from_frame(table[list(_REVISION)])
                if not keys.isin(revisions).all():
                    raise ValueError("Catalog metric references an unknown source revision")
        if not catalog._sources.empty:
            sources = catalog._sources
            observed = set(catalog._observations.get("source_sha256", ()))
            failed = set(catalog._validation_errors.get("file_path", ()))
            for row in sources.itertuples():
                if row.status == "gap" and not row.file_path and not row.source_sha256:
                    continue
                if row.status == "error" and row.file_path in failed and not row.source_sha256:
                    continue
                if row.status == "inspected" and row.file_path and row.source_sha256 in observed:
                    continue
                raise ValueError(f"Inconsistent source evidence for {row.label}")
        return catalog

    @classmethod
    def _from_slots(cls, root: Path, revisions: Iterable[str]) -> "GOESMetadataCatalog":
        """Combine committed CSVs by revision, without an append or a second source scan."""
        parts = []
        for digest in revisions:
            part = cls.from_csv(root / digest)
            for table in (part._observations, part._band_statistics, part._data_quality):
                if not table.empty and (
                    "source_sha256" not in table or not table.source_sha256.eq(digest).fillna(False).all()
                ):
                    raise ValueError(f"Unexpected revision inside catalogue for {digest}")
            parts.append(part)
        catalog = cls()
        for attr in _TABLES.values():
            setattr(catalog, attr, pd.concat([getattr(part, attr) for part in parts], ignore_index=True))
        return catalog

    @property
    def sources(self) -> pd.DataFrame:
        """Return the supplied inventory labels, local copies, measured digests and inspection outcomes."""
        return self._sources.copy()

    @property
    def observations(self) -> pd.DataFrame:
        """Return source declarations and measured disk properties."""
        return self._observations.copy()

    @property
    def band_statistics(self) -> pd.DataFrame:
        """Return reported statistics and measured paired support."""
        return self._band_statistics.copy()

    @property
    def validation_errors(self) -> pd.DataFrame:
        """Return the files that could not be inspected and the reasons."""
        self._flush_errors()
        return self._validation_errors.copy()

    @property
    def data_quality(self) -> pd.DataFrame:
        """Return the source transmission quality metrics."""
        return self._data_quality.copy()

    def full_disk_selection(self, plan: dict) -> pd.DataFrame:
        """Report eligibility for each unique revision of a plan_time_series inventory.

        Match evidence by SHA-256, never by CSV order, file path or hour. A
        missing inventory entry has no revision or slot. Keep the plan to track
        those gaps. This report makes no claim about storage completion.
        """
        tables = (self._observations, self._band_statistics, self._data_quality)
        indices = [t.groupby("source_sha256", sort=False).indices if "source_sha256" in t else {} for t in tables]
        decisions = []
        required = abi_netcdf.normalize_bands(plan.get("bands"))
        for digest, slot in plan["slots"].items():
            rows = [
                table.iloc[index[digest]].to_dict("records") if digest in index else []
                for table, index in zip(tables, indices, strict=True)
            ]
            status, reason = _full_disk_decision(slot, *rows, required)
            decisions.append(
                {
                    "source_sha256": digest,
                    "observation_id": slot["observation_id"],
                    "dataset_name": slot["dataset_name"],
                    "time": slot["time"],
                    "grid_id": slot["grid"],
                    "status": status,
                    "reason": reason,
                }
            )
        return pd.DataFrame(decisions).sort_values(["time", "source_sha256"], ignore_index=True)

    def get_files_for_period(
        self, start: datetime = datetime.min, end: datetime = datetime.max, **filters: Any
    ) -> list[str]:
        """Filter on inclusive coverage start in UTC and optional column equalities."""
        if self._observations.empty:
            return []

        # Filter by time
        mask = self._observations["time_coverage_start"].between(
            pd.to_datetime(start, utc=True), pd.to_datetime(end, utc=True)
        )

        # Filter by other columns
        for key, val in filters.items():
            mask &= self._observations[key] == val

        filtered = self._observations[mask]
        return filtered["file_path"].tolist()

    def get_valid_files(self) -> list[str]:
        """List inspected paths irrespective of eligibility."""
        if self._observations.empty:
            return []

        return self._observations["file_path"].tolist()

    def summary(self) -> dict:
        """Summarize the scanned inventory, including failed files."""
        self._flush_errors()
        summary = {
            "total_scanned": len(self._observations) + len(self._validation_errors),
            "valid_files": len(self._observations),
            "invalid_files": len(self._validation_errors),
        }

        if not self._observations.empty:
            for column, key in (
                ("platform_id", "platforms"),
                ("orbital_slot", "orbital_slots"),
                ("scene_id", "scenes"),
            ):
                if column in self._observations:
                    summary[key] = self._observations[column].value_counts().to_dict()

            # Time range
            if {"time_coverage_start", "time_coverage_end"}.issubset(self._observations):
                earliest = self._observations["time_coverage_start"].min()
                latest = self._observations["time_coverage_end"].max()
                summary["time_range"] = (earliest, latest)

            # Total size
            if "file_size_mb" in self._observations.columns:
                total_mb = self._observations["file_size_mb"].sum()
                summary["total_size_gb"] = total_mb / 1024

        return summary

    def __len__(self) -> int:
        """Count successfully inspected observations."""
        return len(self._observations)
