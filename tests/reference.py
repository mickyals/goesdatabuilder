"""Offline test inputs. Acquisition is deliberately separate from test discovery."""

import csv
import hashlib
import os
from pathlib import Path

FIXTURES = Path(__file__).resolve().parents[1] / "tests/fixtures"
EVIDENCE = FIXTURES / "evidence"
DAYLIGHT = "G16-20240628-18"


def records(path):
    with path.open(newline="") as stream:
        return list(csv.DictReader(stream))


def verify_records():
    """Verify all archived real extracts together with the source manifest."""
    for line in (EVIDENCE / "SHA256SUMS").read_text().splitlines():
        expected, filename = line.split()
        if hashlib.sha256((EVIDENCE / filename).read_bytes()).hexdigest() != expected:
            raise ValueError(f"Reference mismatch for {filename}")


def verified_source():
    """Require an original source with the pinned name, size and digest."""
    verify_records()
    manifest = records(FIXTURES / "goes16-point-checks.csv")
    row = next(r for r in manifest if r["case_id"] == DAYLIGHT)
    audit = next(r for r in records(EVIDENCE / "netcdf-audit.csv") if r["case_id"] == DAYLIGHT)
    source = Path(os.environ["GOES_TEST_SOURCE"])
    _verify_file(source, row, audit)
    return source, row


def verified_inventory():
    """Resolve six pinned originals from a flat or digest-organised directory."""
    verify_records()
    audit = {r["case_id"]: r for r in records(EVIDENCE / "netcdf-audit.csv")}
    directory = Path(os.environ["GOES_TEST_DATA"])
    inventory = {}
    for row in records(FIXTURES / "goes16-point-checks.csv"):
        name = Path(row["url"]).name
        path = directory / row["file_sha256"] / name
        if not path.is_file():
            path = directory / name
        _verify_file(path, row, audit[row["case_id"]])
        inventory[path] = row
    if len(inventory) != 6:
        raise ValueError("Expected six different source revisions")
    return inventory


def _verify_file(source, row, audit):
    if source.name != Path(row["url"]).name or source.stat().st_size != int(audit["size_bytes"]):
        raise ValueError(f"Unexpected source name or size for {row['case_id']}")
    with source.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != row["file_sha256"]:
            raise ValueError(f"Digest mismatch for {row['case_id']}")
