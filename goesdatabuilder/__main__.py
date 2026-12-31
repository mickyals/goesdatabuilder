"""Build or publish a native GOES time series from a local YAML recipe."""

import argparse
from pathlib import Path

from .recipe import load_recipe
from .zarr_store.build_time_series import build_time_series
from .zarr_store.publish_generation import _generation, publish_generation


def main(argv: list[str] | None = None) -> None:
    """Run exactly one local construction or publication step."""
    parser = argparse.ArgumentParser(prog="python -m goesdatabuilder", description=__doc__)
    parser.add_argument("command", choices=("build", "publish"), help="prepare a candidate or verify and publish it")
    parser.add_argument("recipe", type=Path, help="YAML with root, generation and sources. Paths are recipe-relative.")
    args = parser.parse_args(argv)
    try:
        recipe = load_recipe(args.recipe)
        root, name, sources = recipe.root, recipe.generation, recipe.inventory()
        options = dict(bands=recipe.build_bands, encoding=recipe.encoding)
        if args.command == "build":
            candidate = _generation(root, name, must_exist=False)
            build_time_series(sources, candidate, prepare=True, **options)
            print(f"Prepared {candidate}")
        else:
            published = publish_generation(root, name, sources=sources, **options)
            print(f"Published {published}")
    except (OSError, ValueError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
