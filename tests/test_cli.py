"""YAML input boundaries and an offline build through the public commands."""

import importlib.util
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from goesdatabuilder import load_recipe, open_goes, select_geographic
from goesdatabuilder.__main__ import main
from tests.reference import DAYLIGHT, verified_source


class OptionalYaml(unittest.TestCase):
    def test_missing_extra(self):
        output = io.StringIO()
        with patch.dict(sys.modules, yaml=None), redirect_stderr(output), self.assertRaises(SystemExit) as caught:
            main(["build", "recipe.yaml"])
        self.assertEqual(caught.exception.code, 2)
        self.assertIn("goesdatabuilder[yaml]", output.getvalue())


@unittest.skipUnless(importlib.util.find_spec("yaml"), "Requires the yaml extra")
class Recipe(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.base = Path(scratch.name)
        self.path = self.base / "recipe.yaml"
        self.root = self.base / "out"
        self.header = "root: out\ngeneration: first\n"

    def rejected(self, command, message):
        output = io.StringIO()
        with redirect_stderr(output), self.assertRaises(SystemExit) as caught:
            main([command, str(self.path)])
        self.assertEqual(caught.exception.code, 2)
        self.assertIn(message, output.getvalue())

    def test_explicit_labels_and_paths(self):
        self.path.write_text(self.header + "sources:\n  '2024-06-28': day.nc\n  gap: null\n  alias: day.nc\n")
        recipe = load_recipe(self.path)
        source = self.base / "day.nc"
        self.assertEqual(
            (recipe.root, recipe.generation, recipe.inventory()),
            (self.root, "first", {"2024-06-28": source, "gap": None, "alias": source}),
        )

    def test_list_keeps_distinct_paths_and_resolves_against_recipe(self):
        self.path.write_text(self.header + "sources: [west/a.nc, east/a.nc, west/a.nc]\n")
        paths = [self.base / name / "a.nc" for name in ("west", "east")]
        self.assertEqual(load_recipe(self.path).inventory(), {str(path): path for path in paths})

    def test_directory_preserves_relative_labels_and_unexpected_names(self):
        scans = self.base / "scans"
        expected = {}
        for label in ("east/duplicate.nc", "west/duplicate.nc", "renamed.nc"):
            path = scans / label
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()
            expected[label] = path
        (scans / "observations.csv").write_text("file_path\n")
        self.path.write_text(self.header + "sources: scans\n")
        recipe = load_recipe(self.path)
        self.assertEqual((recipe.root, recipe.generation, recipe.inventory()), (self.root, "first", expected))

    def test_invalid_recipes_create_nothing(self):
        for body, error in (
            ("sources: {hour: a.nc, hour: null}", "Duplicate key"),
            ("sources: {hour: a.nc}\nroot: other", "Duplicate key"),
            ("sources: {hour: a.nc}\npublish: true", "requires exactly"),
            ("sources: {hour: a.nc, gap: }", "spell gaps"),
            ("sources: {gap: null}", "no observations"),
            ("sources: {hour: missing.nc}", "missing.nc"),
            ("sources: missing-dir", "source directory"),
            ("sources: {hour: 's3://unconfigured/source.nc'}", "local path"),
            ("sources: [one.nc, null]", "nonempty string"),
            ("sources: ['s3://bucket/key']", "local path"),
            ("sources: []", "no observations"),
            ("sources: !!python/object:builtins.dict {}", "mapping"),
            ("sources: {hour: a.nc}\n---\nroot: other", "Invalid YAML"),
        ):
            with self.subTest(body=body):
                self.path.write_text(self.header + body + "\n")
                self.rejected("build", error)
                self.assertFalse(self.root.exists())

    def test_generation_path_checked_before_build(self):
        self.path.write_text("root: out\ngeneration: ../outside\nsources: {day: bad.nc}\n")
        self.rejected("build", "single generation name")
        self.assertFalse(self.root.exists())
        self.root.symlink_to(self.base, target_is_directory=True)
        self.path.write_text(self.header + "sources: {day: bad.nc}\n")
        self.rejected("build", "without links")
        self.assertFalse((self.base / "generations").exists())

    @unittest.skipUnless(
        os.name == "posix" and os.getenv("GOES_TEST_SOURCE"), "Requires the daylight original on POSIX"
    )
    def test_build_resume_publish(self):
        source, ref = verified_source()
        (self.base / "day.nc").symlink_to(source)
        locator = f"s3://noaa-goes16/ABI-L2-MCMIPF/2024/180/18/{source.name}"
        recipe = self.header + f"sources:\n  {DAYLIGHT}: day.nc\n  gap: null\n  '{locator}': day.nc\n"
        self.path.write_text(recipe)
        candidate = self.root / "generations" / "first"
        pointer = self.root / "CURRENT.json"
        with redirect_stdout(io.StringIO()):
            main(["build", str(self.path)])
            self.assertTrue((candidate / "prepared.json").exists())
            self.assertFalse(pointer.exists())
            digest = ref["file_sha256"]
            plan = json.loads((candidate / "manifest.json").read_bytes())["plan"]
            self.assertEqual(plan["inventory"], {DAYLIGHT: digest, locator: digest, "gap": None})
            self.assertEqual(list(plan["slots"]), [digest])
            with patch("goesdatabuilder.zarr_store.build_time_series._write_slot", side_effect=AssertionError):
                main(["build", str(self.path)])
            self.path.write_text(recipe.replace("  gap: null\n", ""))
            self.rejected("publish", "frozen plan")
            self.assertFalse(pointer.exists())
            self.path.write_text(recipe)
            main(["publish", str(self.path)])
            self.rejected("build", "immutable")
        self.assertEqual(json.loads(pointer.read_bytes())["generation"], "first")
        with open_goes(self.root, orbital_slot="GOES-East") as ds:
            point = select_geographic(ds[["CMI_C13", "DQF_C13"]], latitude=43.65, longitude=-79.38).compute()
            self.assertEqual(point.source_sha256.values.tolist(), [digest])
            self.assertEqual(point.observation_id.values.tolist(), [ref["observation_id"]])
            self.assertEqual(point.CMI_C13.item(), float(ref["CMI_C13_K"]))
            self.assertEqual(point.DQF_C13.item(), 0)
