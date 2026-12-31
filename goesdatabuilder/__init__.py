"""GOES Data Builder.

A comprehensive Python package for processing GOES ABI L2+ data from raw NetCDF files
to CF-compliant Zarr stores with full metadata management and regridding capabilities.
"""

from .data.goes.multicloud import GOESMultiCloudObservation
from .data.goes.multicloudcatalog import GOESMetadataCatalog
from .data.goes.native import read_native_point, select_geographic
from .pipelines.goesmulticloudpipeline import GOESPipelineOrchestrator
from .store.datasets import GOESZarrStore
from .store.datasets.native import build_native
from .store.datasets.native_collection import build_native_collection, open_prepared_collection, plan_native
from .store.datasets.publication import open_goes, open_published_collection, publish_collection
from .utils.config import ConfigError, get_config, set_config

__version__ = "1.0.0"
__author__ = "GOES Data Builder Team"
__email__ = "contact@example.com"
__license__ = "MIT"
__description__ = "A comprehensive Python package for processing GOES ABI L2+ data from raw NetCDF files to CF-compliant Zarr stores with full metadata management and regridding capabilities."
__url__ = "https://github.com/mickyals/goesdatabuilder"

__all__ = [
    # Core classes
    "build_native",
    "build_native_collection",
    "open_prepared_collection",
    "open_published_collection",
    "publish_collection",
    "plan_native",
    "read_native_point",
    "open_goes",
    "select_geographic",
    "GOESMultiCloudObservation",
    "GOESMetadataCatalog",
    "GOESPipelineOrchestrator",
    "GOESZarrStore",
    "GeostationaryRegridder",
    "set_config",
    "get_config",
    # Exceptions
    "ConfigError",
    # Package metadata
    "__version__",
    "__author__",
    "__email__",
    "__license__",
    "__description__",
    "__url__",
]


def __getattr__(name: str) -> object:
    """Keep the geographic implementation optional during native ingestion."""
    if name == "GeostationaryRegridder":
        from .regrid.geostationary import GeostationaryRegridder

        return GeostationaryRegridder
    raise AttributeError(name)
