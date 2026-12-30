"""
GOES Metadata Catalog Module.

This module provides the GOESMetadataCatalog class for comprehensive scanning and cataloging
of GOES ABI L2+ NetCDF files. It operates in a lightweight, memory-efficient manner by extracting
only metadata by default. An explicit full-disk scan also measures paired pixel support.

The module implements a complete workflow for:
- File validation using GOES naming conventions and structural requirements
- Sequential file scanning with progress tracking
- Metadata extraction from global attributes, band statistics, and data quality metrics
- CSV-based persistence for incremental catalog building and loading
- Query interface for filtering by time ranges, platforms, and orbital slots
- Comprehensive error handling and validation reporting

Author: GOES Data Builder Team
Version: 1.0.1
"""

import json
import logging
import re
from collections.abc import Iterable
from datetime import datetime
from os import PathLike
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import xarray as xr
from tqdm import tqdm

from goesdatabuilder.utils.config import ConfigDefault, ConfigError, ConfigMixin, get_config

from . import multicloudconstants
from .native import _validate_source, daylight_counts, grid_id, open_source, source_revision, validate_references

logger = logging.getLogger(__name__)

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
        declared = np.isin(q, dqf.attrs["flag_values"])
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


def _full_disk_decision(slot: dict, observations: list, bands: list, quality: list) -> tuple[str, str]:
    """Check one planned revision. Unresolved evidence takes precedence over exclusion."""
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
    invalid = [f"C{b:02d}" for b in multicloudconstants.ALL_BANDS if ids.count(b) != 1]
    if invalid or len(ids) != len(multicloudconstants.ALL_BANDS):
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
        if band in multicloudconstants.BRIGHTNESS_TEMP_BANDS and joint == 0:
            excluded.append(f"C{band:02d}")
    if excluded:
        return "excluded", "No joint support for " + ", ".join(sorted(excluded))
    return "eligible", ""


def _catalog_dir(output_dir: str | PathLike | None) -> Path:
    """Resolve class method defaults without requiring a catalog instance."""
    return Path(get_config()["catalog"]["output_dir"] if output_dir is None else output_dir)


class GOESMetadataCatalog(ConfigMixin):
    """
    Scans GOES files and builds metadata catalog.

    Metadata-only by default. Request measure_full_disk for packed pixel counts.

    Usage:
        catalog = GOESMetadataCatalog()
        catalog.scan_files(glob.glob('/data/GOES18/**/*.nc'))
        catalog.to_csv('./catalog')

        # Later, query the catalog
        df = GOESMetadataCatalog.from_csv('./catalog').observations
        g18_files = df[df['platform_id'] == 'G18']
    """

    ############################################################################################
    # INITIALIZATION
    ############################################################################################

    def __init__(self) -> None:
        """
        Initialize the GOES metadata catalog.

        Creates:
            - Empty DataFrames for observations, band statistics, data quality, and validation errors
            - Output directory if it doesn't exist
            - Internal error tracking list
        """
        # Initialize empty dataframes
        self._observations = pd.DataFrame()
        self._band_statistics = pd.DataFrame()
        self._data_quality = pd.DataFrame()
        self._validation_errors = pd.DataFrame()

        self._pending_errors = []

    ############################################################################################
    # SCANNING
    ############################################################################################

    def scan_file(
        self,
        file_path: str | PathLike,
        engine: str = ConfigDefault("data_access", "engine"),
        *,
        hash_source: bool = False,
        measure_full_disk: bool = False,
    ) -> dict | None:
        """
        Scan a single GOES file and extract metadata.

        Args:
            file_path: Path to the GOES NetCDF file to scan
            hash_source: Also read the file bytes once for SHA-256 revision evidence.
            measure_full_disk: Measure all packed pairs. Implies hashing.

        Returns
        -------
            Dictionary containing extracted metadata with keys:
            - 'global_attrs': Observation-level metadata
            - 'band_statistics': List of band-specific statistics
            - 'data_quality': Data quality metrics
            - 'issues': Missing optional counts and temporal inconsistencies
            Returns None if validation fails or file cannot be processed

        """
        if not isinstance(file_path, Path):
            file_path = Path(file_path)

        # Validate file first
        is_valid, error_msg = self._validate_file(file_path)
        if not is_valid:
            self._log_validation_error(file_path, error_msg)
            return None

        try:
            with source_revision(file_path, hash_source=hash_source or measure_full_disk) as (digest, size):
                with open_source(file_path, engine=engine) as raw:
                    if measure_full_disk:
                        _, metadata = self.inspect_native(raw, source_sha256=digest, measure_full_disk=True)
                    else:
                        metadata = self.inspect_dataset(_decode_source(raw), source_sha256=digest)
            metadata["global_attrs"].update(file_path=str(file_path.absolute()), file_size_mb=size / (1024**2))
            return metadata

        except Exception as e:
            error_msg = f"Failed to extract metadata: {str(e)}"
            self._log_validation_error(file_path, error_msg)
            return None

    def inspect_dataset(self, ds: xr.Dataset, *, source_sha256: str | None = None) -> dict:
        """Inspect a decoded, caller-owned source and any independently measured digest.

        Keep reported issues separate from invalid source identities and broken
        references. The latter cannot safely bind the measurements to a scan.
        """
        validate_references(ds)
        return self._extract_record(ds, source_sha256)

    def inspect_native(
        self, raw: xr.Dataset, *, source_sha256: str, measure_full_disk: bool = False
    ) -> tuple[xr.Dataset, dict]:
        """Validate one caller-owned packed source, returning a lazy decoded view and catalogue record.

        Supply the digest of this file. Consume the view before closing the raw dataset.
        Only a full-disk measurement reads science arrays.
        """
        decoded = _decode_source(raw)
        _validate_source(raw, decoded)
        record = self._extract_record(decoded, source_sha256)
        if measure_full_disk:
            _disk_metadata(record, decoded, grid_id(raw, decoded))
            for stats in record["band_statistics"]:
                band = stats["band"]
                stats.update(_band_support(raw[f"CMI_C{band:02d}"], raw[f"DQF_C{band:02d}"]))
        return decoded, record

    def _extract_record(self, ds: xr.Dataset, source_sha256: str | None) -> dict:
        attrs = self._extract_global_attrs(ds)
        if not attrs.get("observation_id") or not attrs.get("dataset_name"):
            raise ValueError("Missing observation ID or source dataset name")
        valid, message = self._validate_orbital_consistency(attrs)
        if not valid:
            raise ValueError(message)
        attrs["source_sha256"] = source_sha256
        revision = {name: attrs[name] for name in _REVISION}
        bands = self._extract_band_statistics(ds)
        issues = [f"Missing outlier count for C{b['band']:02d}" for b in bands if b["outlier_count"] is None]
        issues.extend(_time_issues(attrs))
        attrs["inspection_issues"] = json.dumps(issues)
        return {
            "global_attrs": attrs,
            "band_statistics": [revision | band for band in bands],
            "data_quality": revision | self._extract_data_quality(ds),
            "issues": issues,
        }

    def scan_files(
        self, file_paths: Iterable[str | PathLike], *, hash_sources: bool = False, measure_full_disk: bool = False
    ) -> "GOESMetadataCatalog":
        """
        Scan multiple GOES files and build the catalog.

        Args:
            file_paths: List of file paths to scan
            hash_sources: Measure the content digest for every file.
            measure_full_disk: Measure all packed pairs. Implies hashing.

        Returns
        -------
            Self (for method chaining)

        Process:
            - Processes files sequentially with progress bar
            - Extracts metadata from valid files
            - Populates internal DataFrames with observations, band stats, and data quality
            - Tracks and logs validation errors
            - Converts time columns to datetime objects

        Performance:
            - Uses single DataFrame concatenation at the end for efficiency
            - Shows real-time progress with valid/invalid counts
        """
        if not self._observations.empty and "source_sha256" not in self._observations:
            raise ValueError("Keep the legacy catalog separate and scan into a new catalog")
        file_paths = [Path(f) for f in file_paths]
        logger.info(f"Scanning {len(file_paths)} files...")

        observations = []
        band_stats_list = []
        data_quality_list = []

        with tqdm(total=len(file_paths), desc="Scanning files") as pbar:
            for file_path in file_paths:
                try:
                    metadata = self.scan_file(file_path, hash_source=hash_sources, measure_full_disk=measure_full_disk)

                    if metadata:
                        observations.append(metadata["global_attrs"])
                        band_stats_list.extend(metadata["band_statistics"])
                        data_quality_list.append(metadata["data_quality"])

                except Exception as e:
                    self._log_validation_error(file_path, str(e))

                pbar.update(1)
                pbar.set_postfix(
                    {"valid": len(observations), "errors": len(self._validation_errors) + len(self._pending_errors)}
                )

        self._add_rows(observations, band_stats_list, data_quality_list)
        self._flush_errors()
        logger.info(f"Scan complete: {len(observations)} valid files, {len(self._validation_errors)} errors")

        return self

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

    def scan_directory(
        self,
        directory: str | PathLike,
        pattern: str = "**/*.nc",
        *,
        hash_sources: bool = False,
        measure_full_disk: bool = False,
    ) -> "GOESMetadataCatalog":
        """
        Scan all GOES files in a directory matching a pattern.

        Args:
            directory: Directory path to search for files
            pattern: Glob pattern for file matching (default: '**/*.nc')
            hash_sources: Measure the content digest for every file.
            measure_full_disk: Measure all packed pairs and daylight. Implies hashing.

        Returns
        -------
            Self (for method chaining)

        Process:
            1. Validate directory exists
            2. Find all files matching the glob pattern
            3. Delegate to scan_files() for processing

        Raises
        ------
            ValueError: If directory doesn't exist
        """
        if directory is None:
            raise ConfigError("directory must be set")

        directory = Path(directory)

        if not directory.exists():
            raise ValueError(f"Directory not found: {directory}")

        # Find files matching pattern
        file_paths = list(directory.glob(pattern))

        if not file_paths:
            logger.warning(f"No files found matching pattern '{pattern}' in {directory}")
            return self

        logger.info(f"Found {len(file_paths)} files in {directory}")

        # Scan the files
        return self.scan_files(file_paths, hash_sources=hash_sources, measure_full_disk=measure_full_disk)

    ############################################################################################
    # VALIDATION
    ############################################################################################

    def _validate_file(self, file_path: Path) -> tuple[bool, str | None]:
        """
        Validate that a file meets GOES file requirements.

        Args:
            file_path: Path to the file to validate

        Returns
        -------
            Tuple of (is_valid, error_message)
            - is_valid: True if file passes all validation checks
            - error_message: Description of validation failure, None if valid

        Validation checks:
            - File exists and is accessible
            - Filename matches GOES ABI L2+ naming convention
            - File is a regular file (not directory)
        """
        # Check file exists
        if not file_path.exists():
            return False, "File not found"

        # Check naming pattern
        match = multicloudconstants.GOES_FILENAME_PATTERN.fullmatch(file_path.name)
        if not match:
            return False, f"Invalid GOES filename pattern: {file_path.name}"

        # Check readable
        if not file_path.is_file():
            return False, "Not a regular file"

        return True, None

    def _validate_orbital_consistency(self, metadata: dict) -> tuple[bool, str | None]:
        """
        Validate orbital metadata consistency.

        Args:
            metadata: Dictionary of extracted global attributes

        Returns
        -------
            Tuple of (is_valid, error_message)

        Validates:
            - orbital_slot is in VALID_ORBITAL_SLOTS
            - platform_id is in VALID_PLATFORMS
            - scene_id is in VALID_SCENE_IDS

        Ensures metadata follows GOES conventions and expected value ranges.
        """
        # Check orbital_slot
        orbital_slot = metadata.get("orbital_slot")
        if orbital_slot and orbital_slot not in multicloudconstants.VALID_ORBITAL_SLOTS:
            return False, f"Invalid orbital_slot: {orbital_slot}"

        # Check platform_id
        platform_id = metadata.get("platform_id")
        if platform_id and platform_id not in multicloudconstants.VALID_PLATFORMS:
            return False, f"Invalid platform_id: {platform_id}"

        # Check scene_id
        scene_id = metadata.get("scene_id")
        if scene_id and scene_id not in multicloudconstants.VALID_SCENE_IDS:
            return False, f"Invalid scene_id: {scene_id}"

        return True, None

    def _flush_errors(self) -> None:
        if self._pending_errors:
            new_errors_df = pd.DataFrame(self._pending_errors)
            self._validation_errors = pd.concat([self._validation_errors, new_errors_df], ignore_index=True)
            self._pending_errors = []

    def _log_validation_error(self, file_path: Path, error_msg: str) -> None:
        """
        Record a validation error for later processing.

        Args:
            file_path: Path to the file that failed validation
            error_msg: Description of the validation error

        Process:
            - Creates error entry with file path, message, and timestamp
            - Adds to pending errors list for batch processing
            - Errors will be flushed to validation_errors DataFrame after scanning
        """
        self._pending_errors.append(
            {
                "file_path": str(file_path.absolute()),
                "error_message": error_msg,
                "timestamp": pd.Timestamp.now(),
            }
        )

    ############################################################################################
    # EXTRACTION (PRIVATE)
    ############################################################################################

    def _extract_global_attrs(self, ds: xr.Dataset) -> dict:
        """
        Extract observation-level metadata from dataset attributes.

        Args:
            ds: Opened xarray Dataset

        Returns
        -------
            Dictionary of extracted metadata with keys defined in PROMOTED_ATTRS

        Process:
            - Maps source attributes to target names using PROMOTED_ATTRS
            - Converts numpy types to Python native types
            - Extracts time coordinate if available
            - Handles datetime conversion with error handling

        Note:
            Global coverage times and decoded coordinate bounds are distinct.
        """
        metadata = {}

        for source_attr, target_name in multicloudconstants.PROMOTED_ATTRS.items():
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

    def _extract_band_statistics(self, ds: xr.Dataset) -> list[dict]:
        """
        Extract statistical information for all 16 ABI bands.

        Args:
            ds: Opened xarray Dataset

        Returns
        -------
            List of 16 dictionaries, one per band (C01-C16)

        For each band, extracts:
            - Band number
            - Reflectance statistics (bands 1-6): min, max, mean, std_dev
            - Brightness temperature statistics (bands 7-16): min, max, mean, std_dev
            - Outlier pixel count
            - Boolean flag indicating if CMI data exists for the band

        Note:
            Bands 1-6 are reflective solar channels
            Bands 7-16 are emissive infrared channels
        """
        band_stats = []

        for band in multicloudconstants.ALL_BANDS:
            band_str = f"C{band:02d}"

            stats = {
                "outlier_count": None,
                "band": band,
            }

            kind, label = (
                ("reflectance_factor", "reflectance")
                if band in multicloudconstants.REFLECTANCE_BANDS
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

    def _extract_data_quality(self, ds: xr.Dataset) -> dict:
        """
        Extract data quality metrics from the dataset.

        Args:
            ds: Opened xarray Dataset

        Returns
        -------
            Dictionary with quality metrics:
            - grb_errors_percent: Percentage of uncorrectable GRB errors
            - l0_errors_percent: Percentage of uncorrectable L0 errors

        Note:
            These metrics indicate data transmission and processing quality.
            Higher values suggest potential data quality issues.
        """
        quality = {}

        if "percent_uncorrectable_GRB_errors" in ds:
            value = ds["percent_uncorrectable_GRB_errors"].values
            quality["grb_errors_percent"] = float(value) if np.isscalar(value) else float(value.item())

        if "percent_uncorrectable_L0_errors" in ds:
            value = ds["percent_uncorrectable_L0_errors"].values
            quality["l0_errors_percent"] = float(value) if np.isscalar(value) else float(value.item())

        return quality

    ############################################################################################
    # PERSISTENCE
    ############################################################################################

    @classmethod
    def files_from_csv(cls, output_dir: str | PathLike | None = None) -> list[str]:
        """Read only the paths required for observation discovery."""
        path = _catalog_dir(output_dir) / "observations.csv"
        return pd.read_csv(path, usecols=["file_path"])["file_path"].to_list()

    @classmethod
    def csv_exists(cls, output_dir: str | PathLike | None = None, all_files: bool = False) -> bool:
        """Discover observations by default. Request all four physical tables explicitly."""
        root = _catalog_dir(output_dir)
        names = _TABLES if all_files else ("observations.csv",)
        return all((root / name).is_file() for name in names)

    def to_csv(self, output_dir: str | PathLike = ConfigDefault("catalog", "output_dir")) -> None:
        """Write a catalog snapshot. Omit an empty error table on first export."""
        self._write_csv(Path(output_dir), append=False)

    def append_to_csv(self, output_dir: str | PathLike = ConfigDefault("catalog", "output_dir")) -> None:
        """Check every affected header before appending any rows."""
        self._write_csv(Path(output_dir), append=True)

    def _write_csv(self, root: Path, *, append: bool) -> None:
        self._flush_errors()
        root.mkdir(parents=True, exist_ok=True)
        pending = {}
        for filename, attr in _TABLES.items():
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
    def from_csv(cls, output_dir: str | PathLike | None = None) -> "GOESMetadataCatalog":
        """Load available tables, retaining legacy quality rows without inferring identities."""
        root = _catalog_dir(output_dir)
        catalog = cls()
        for filename, attr in _TABLES.items():
            path = root / filename
            if not path.is_file() or (attr == "_validation_errors" and path.stat().st_size == 0):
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

    ############################################################################################
    # QUERY
    ############################################################################################

    @property
    def observations(self) -> pd.DataFrame:
        """
        Get a copy of the observations DataFrame.

        Returns
        -------
            DataFrame containing observation-level metadata including:
            - Platform and orbital information
            - Time coverage and file details
            - Scene and observation identifiers

        Note:
            Returns a copy to prevent accidental modification of internal data.
        """
        return self._observations.copy()

    @property
    def band_statistics(self) -> pd.DataFrame:
        """
        Get a copy of the band statistics DataFrame.

        Returns
        -------
            DataFrame containing per-band statistical data:
            - Min/max/mean/std for reflectance or brightness temperature
            - Outlier pixel counts
            - Band availability flags

        Note:
            Returns a copy to prevent accidental modification of internal data.
        """
        return self._band_statistics.copy()

    @property
    def validation_errors(self) -> pd.DataFrame:
        """
        Get a copy of the validation errors DataFrame.

        Returns
        -------
            DataFrame containing files that failed validation:
            - File paths and error messages
            - Timestamps of validation failures

        Note:
            Returns a copy to prevent accidental modification of internal data.
        """
        self._flush_errors()
        return self._validation_errors.copy()

    @property
    def data_quality(self) -> pd.DataFrame:
        """
        Get a copy of the data quality DataFrame.

        Returns
        -------
            DataFrame containing data quality metrics:
            - GRB error percentages
            - L0 error percentages

        Note:
            Returns a copy to prevent accidental modification of internal data.
        """
        return self._data_quality.copy()

    def full_disk_selection(self, plan: dict) -> pd.DataFrame:
        """Report eligibility for each unique revision of a plan_native inventory.

        Match evidence by SHA-256, never by CSV order, file path or hour. A
        missing inventory entry has no revision or slot. Keep the plan to track
        those gaps. This report makes no claim about storage completion.
        """
        tables = (self._observations, self._band_statistics, self._data_quality)
        indices = [t.groupby("source_sha256", sort=False).indices if "source_sha256" in t else {} for t in tables]
        decisions = []
        for digest, slot in plan["slots"].items():
            rows = [
                table.iloc[index[digest]].to_dict("records") if digest in index else []
                for table, index in zip(tables, indices, strict=True)
            ]
            status, reason = _full_disk_decision(slot, *rows)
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
        """
        Get file paths for observations within a time period.

        Args:
            start: Start of time range (inclusive)
            end: End of time range (inclusive)
            **filters: additional filters to apply on the observations dataframe

        Returns
        -------
            List of file paths matching the criteria

        Filtering:
            - Uses time_coverage_start for time matching. Naive query bounds mean UTC.
            - Returns empty list if no matches found
            - Can optionally filter by other columns
                - For example: filters = {"orbital_slot": "GOES-East"} will only match files with the
                  "GOES-East" orbital slot.

        Use case:
            Ideal for finding files for specific time periods
            in data processing workflows.
        """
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

    def get_files_for_platform(self, platform_id: str) -> list[str]:
        """
        Get all file paths for a specific GOES platform.

        Args:
            platform_id: Platform identifier (e.g., 'G16', 'G17', 'G18')

        Returns
        -------
            List of file paths for the specified platform

        Use case:
            Useful for platform-specific data processing
            or when working with data from a single satellite.
        """
        if self._observations.empty:
            return []

        filtered = self._observations[self._observations["platform_id"] == platform_id]
        return filtered["file_path"].tolist()

    def get_valid_files(self) -> list[str]:
        """
        Get file paths for all successfully validated files.

        Returns
        -------
            List of file paths that passed validation

        Note:
            Returns all files in the observations catalog,
            which represents files that successfully passed
            all validation checks.
        """
        if self._observations.empty:
            return []

        return self._observations["file_path"].tolist()

    def get_invalid_files(self) -> pd.DataFrame:
        """
        Get validation error information for failed files.

        Returns
        -------
            DataFrame with validation errors including:
            - File paths that failed validation
            - Error messages explaining failures
            - Timestamps of validation attempts

        Use case:
            Helpful for debugging file issues and
            identifying problematic data files.
        """
        return self.validation_errors

    ############################################################################################
    # SUMMARY
    ############################################################################################

    def summary(self) -> dict:
        """
        Get comprehensive statistics about the catalog.

        Returns
        -------
            Dictionary containing:
            - total_scanned: Total files processed
            - valid_files: Files that passed validation
            - invalid_files: Files that failed validation
            - platforms: Dict of platform_id -> count
            - orbital_slots: Dict of orbital_slot -> count
            - scenes: Dict of scene_id -> count
            - time_range: Tuple of (earliest_time, latest_time)
            - total_size_gb: Total size of all valid files in GB

        Use case:
            Ideal for catalog overview and data quality assessment.
        """
        self._flush_errors()
        summary = {
            "total_scanned": len(self._observations) + len(self._validation_errors),
            "valid_files": len(self._observations),
            "invalid_files": len(self._validation_errors),
        }

        if not self._observations.empty:
            # Platform breakdown
            platform_counts = self._observations["platform_id"].value_counts().to_dict()
            summary["platforms"] = platform_counts

            # Orbital slot breakdown
            slot_counts = self._observations["orbital_slot"].value_counts().to_dict()
            summary["orbital_slots"] = slot_counts

            # Scene breakdown
            scene_counts = self._observations["scene_id"].value_counts().to_dict()
            summary["scenes"] = scene_counts

            # Time range
            if "time_coverage_start" in self._observations.columns:
                earliest = self._observations["time_coverage_start"].min()
                latest = self._observations["time_coverage_end"].max()
                summary["time_range"] = (earliest, latest)

            # Total size
            if "file_size_mb" in self._observations.columns:
                total_mb = self._observations["file_size_mb"].sum()
                summary["total_size_gb"] = total_mb / 1024

        return summary

    def __repr__(self) -> str:
        """
        Return a concise string representation of the catalog.

        Returns
        -------
            String in format: "GOESMetadataCatalog(observations=N, errors=M, time_range=YYYY-MM-DD..YYYY-MM-DD)"

        Includes:
            - Number of valid observations
            - Number of validation errors (if any)
            - Time range of observations (if available)
        """
        n_obs = len(self._observations)
        n_errors = len(self._validation_errors) + len(self._pending_errors)

        parts = [f"observations={n_obs}"]

        if n_errors > 0:
            parts.append(f"errors={n_errors}")

        if not self._observations.empty and "time_coverage_start" in self._observations.columns:
            start = self._observations["time_coverage_start"].min()
            end = self._observations["time_coverage_end"].max()
            parts.append(f"time_range={start.date()}..{end.date()}")

        return f"GOESMetadataCatalog({', '.join(parts)})"

    def __len__(self) -> int:
        """
        Return the number of valid observations in the catalog.

        Returns
        -------
            Count of successfully processed files

        Use case:
            Allows len(catalog) syntax for quick catalog size checks.
        """
        return len(self._observations)
