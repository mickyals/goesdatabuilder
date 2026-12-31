"""Resolve a reproducible local build and its optional configured Store destination."""

from dataclasses import dataclass
from pathlib import Path

import xarray as xr
from zarr.storage import StorePath

from .abi_netcdf import normalize_bands
from .observation_catalog import Inventory, _source_paths
from .zarr_store.copy_generation import copy_generation
from .zarr_store.encoding import normalize_encoding
from .zarr_store.open_time_series import open_goes
from .zarr_store.publish_generation import Publication


def _directory_sources(directory: Path) -> dict[str, Path]:
    """Include every .nc candidate, even under duplicate basenames or unexpected filenames."""
    if not directory.is_dir():
        raise ValueError(f"Expected a source directory: {directory}")

    def fail(error: OSError) -> None:
        raise error

    # A catalogue or a filename pattern must not silently shrink this inventory.
    sources = {}
    for parent, _, files in directory.walk(on_error=fail):
        for name in files:
            if name.endswith(".nc"):
                path = parent / name
                sources[path.relative_to(directory).as_posix()] = path
    return sources


@dataclass(frozen=True)
class Recipe:
    """Describe one local generation and the backend used for retrieval.

    Paths are resolved relative to the recipe. Each read band must be built.
    Loading settings does not enumerate the originals or open a store.
    """

    root: Path
    generation: str
    sources: Path | Inventory
    build_bands: list[int]
    read_bands: list[int]
    encoding: dict
    backend: str

    def inventory(self) -> Inventory:
        """Resolve each input label to a local path or None for an explicit gap.

        For a directory, use each nested .nc file's relative path as its label.
        Repeat discovery at publication so a changed inventory can be detected.
        """
        return _directory_sources(self.sources) if isinstance(self.sources, Path) else self.sources

    def _store(self, stores: dict | None) -> Publication:
        if self.backend == "local":
            return self.root
        if not stores or self.backend not in stores or isinstance(stores[self.backend], (str, Path)):
            raise ValueError(f"Supply a configured Zarr Store or StorePath named {self.backend!r}")
        return stores[self.backend]

    def copy(self, *, stores: dict) -> StorePath:
        """Copy the current local generation to the named store and return its StorePath.

        Pass a mapping from backend names to configured Zarr stores or prefixes.
        Reserve an empty destination for this writer. The local generation name
        must match the recipe. The caller owns the supplied store.
        """
        if self.backend == "local":
            raise ValueError("Choose a configured destination backend to copy a generation")
        return copy_generation(self.root, self._store(stores), expected_generation=self.generation)

    def open(self, *, orbital_slot: str, time: slice | None = None, stores: dict | None = None) -> xr.Dataset:
        """Open the named generation as a decoded, lazy orbital time series.

        Use the returned xarray dataset as a context manager. The optional time
        slice is inclusive and uses UTC observation times. For a named backend,
        supply a matching entry in stores and keep it open through computation.
        Only read_bands are exposed. No source directory is required.
        """
        return open_goes(
            self._store(stores),
            orbital_slot=orbital_slot,
            time=time,
            bands=self.read_bands,
            expected_generation=self.generation,
        )


def load_recipe(path: str | Path) -> Recipe:
    """Read a local YAML build recipe and validate its representation.

    Parameters
    ----------
    path : str or Path
        YAML file defining root, generation and a directory, path list or
        labelled sources. Relative paths start at this file's parent
        directory. Use literal null for a gap in a mapping.

    Returns
    -------
    Recipe
        Resolved local paths, sorted build and read bands, backend name
        and lossless encoding with defaults applied.

    Raises
    ------
    ValueError
        If YAML support is unavailable, keys are duplicated or unknown,
        band selections disagree or the representation is unsupported.
        Source availability and publication state are checked at use.
    """
    try:
        import yaml
    except ModuleNotFoundError as exc:
        raise ValueError("YAML recipes require the optional extra goesdatabuilder[yaml]") from exc

    class Loader(yaml.SafeLoader):
        def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict:
            result = {}
            for key, value in node.value:
                label = text(self.construct_object(key, deep=deep))
                if label in result:
                    raise ValueError(f"Duplicate key: {label}")
                if value.tag == "tag:yaml.org,2002:null" and value.value != "null":
                    raise ValueError("Quote dates and numbers, and spell gaps as null")
                result[label] = self.construct_object(value, deep=deep)
            return result

    def text(value: object) -> str:
        if not isinstance(value, str) or not value.strip():
            raise ValueError("Expected a nonempty string. Quote dates and numbers, and spell gaps as null.")
        return value

    path = Path(path).absolute()

    def local(value: object) -> Path:
        if "://" in text(value):
            raise ValueError("Expected a local path")
        return path.parent / value

    try:
        recipe = yaml.load(path.read_text(encoding="utf-8"), Loader=Loader)
    except yaml.YAMLError as exc:
        raise ValueError(f"Invalid YAML mapping in {path}: {exc}") from exc
    required = {"root", "generation", "sources"}
    optional = {"build_bands", "read_bands", "encoding", "backend"}
    if not isinstance(recipe, dict) or not required <= recipe.keys() <= required | optional:
        raise ValueError(
            "Recipe requires exactly root, generation and sources plus optional build_bands, read_bands, encoding and backend"
        )
    node = recipe["sources"]
    if isinstance(node, str):
        sources = local(node)
    elif isinstance(node, list):
        sources = _source_paths([local(item) for item in node])
    elif isinstance(node, dict):
        sources = {label: None if item is None else local(item) for label, item in node.items()}
    else:
        raise ValueError("Expected a source directory, path list or YAML mapping")
    if any(recipe[k] is None for k in optional & recipe.keys()):
        raise ValueError("Omit optional settings to use defaults")
    build = normalize_bands(recipe.get("build_bands"))
    read = normalize_bands(recipe.get("read_bands", build))
    if set(read) - set(build):
        raise ValueError("read_bands must be a subset of build_bands")
    return Recipe(
        local(recipe["root"]),
        text(recipe["generation"]),
        sources,
        build,
        read,
        normalize_encoding(recipe.get("encoding")),
        text(recipe.get("backend", "local")),
    )
