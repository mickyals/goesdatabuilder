"""Build or publish a native GOES time series from a local YAML recipe."""

import argparse
from pathlib import Path

from .zarr_store.build_time_series import Inventory, build_time_series
from .zarr_store.publish_generation import _generation, publish_generation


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


def _recipe(path: Path) -> tuple[Path, str, Inventory]:
    """Read one mapping without losing duplicate labels or mistaking an empty value for a gap."""
    try:
        import yaml
    except ModuleNotFoundError as exc:
        raise ValueError("YAML recipes require the optional extra goesdatabuilder[yaml]") from exc

    def text(node: yaml.Node) -> str:
        if not isinstance(node, yaml.ScalarNode) or node.tag != "tag:yaml.org,2002:str" or not node.value.strip():
            raise ValueError("Expected a nonempty string. Quote dates and numbers, and spell gaps as null.")
        return node.value

    def mapping(node: yaml.Node | None) -> dict[str, yaml.Node]:
        if not isinstance(node, yaml.MappingNode) or node.tag != "tag:yaml.org,2002:map":
            raise ValueError("Expected a YAML mapping")
        result = {}
        for key, value in node.value:
            label = text(key)
            if label in result:
                raise ValueError(f"Duplicate key: {label}")
            result[label] = value
        return result

    def local(node: yaml.Node) -> Path:
        value = text(node)
        if "://" in value:
            raise ValueError("Expected a local path")
        return path.parent / value

    try:
        recipe = mapping(yaml.compose(path.read_text(encoding="utf-8"), Loader=yaml.SafeLoader))
    except yaml.YAMLError as exc:
        raise ValueError(f"Invalid YAML in {path}: {exc}") from exc
    if recipe.keys() != {"root", "generation", "sources"}:
        raise ValueError("Recipe requires exactly root, generation and sources")
    root, name = local(recipe["root"]), text(recipe["generation"])
    node = recipe["sources"]
    if isinstance(node, yaml.ScalarNode):
        sources = _directory_sources(local(node))
    else:
        sources = {}
        for label, item in mapping(node).items():
            gap = item.tag == "tag:yaml.org,2002:null" and item.value == "null"
            sources[label] = None if gap else local(item)
    return root, name, sources


def main(argv: list[str] | None = None) -> None:
    """Run exactly one local construction or publication step."""
    parser = argparse.ArgumentParser(prog="python -m goesdatabuilder", description=__doc__)
    parser.add_argument("command", choices=("build", "publish"), help="prepare a candidate or verify and publish it")
    parser.add_argument("recipe", type=Path, help="YAML with root, generation and sources. Paths are recipe-relative.")
    args = parser.parse_args(argv)
    try:
        root, name, sources = _recipe(args.recipe.absolute())
        if args.command == "build":
            candidate = _generation(root, name, must_exist=False)
            build_time_series(sources, candidate, prepare=True)
            print(f"Prepared {candidate}")
        else:
            published = publish_generation(root, name, sources=sources)
            print(f"Published {published}")
    except (OSError, ValueError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
