"""Build and query time-indexed GOES observations on their original grid."""

from .abi_netcdf import open_abi_netcdf
from .geographic_selection import read_native_point, select_geographic
from .interpolation import delaunay_weights, interpolate
from .observation_catalog import GOESMetadataCatalog, discover_goes_files, inspect_decoded_scan, inspect_packed_scan
from .recipe import load_recipe
from .zarr_store.build_time_series import build_time_series, plan_time_series
from .zarr_store.copy_generation import copy_generation
from .zarr_store.open_time_series import open_goes, open_native_scan, open_prepared_groups, open_published_groups
from .zarr_store.publish_generation import publish_generation
from .zarr_store.write_scan import write_native_scan

__version__ = "1.0.0"

__all__ = [
    "GOESMetadataCatalog",
    "write_native_scan",
    "build_time_series",
    "copy_generation",
    "discover_goes_files",
    "delaunay_weights",
    "interpolate",
    "inspect_decoded_scan",
    "inspect_packed_scan",
    "load_recipe",
    "open_goes",
    "open_native_scan",
    "open_prepared_groups",
    "open_published_groups",
    "open_abi_netcdf",
    "plan_time_series",
    "publish_generation",
    "read_native_point",
    "select_geographic",
]
