"""Check benchmark accounting independently of any sustained performance claim."""

import importlib.util
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path

import pandas as pd

from goesdatabuilder import load_recipe
from tests.profile_native import compare_pair, report
from tests.reference import DOCS, records


class Profile(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.rows = records(DOCS / "intervals/g16-20240703-176.csv")
        self.events = pd.read_csv(DOCS / "runs/2026-12-31-scan-events.csv")
        self.events = self.events[self.events.configuration == "zstd"]

    def summary(self, events, rows):
        events.to_csv(self.root / "events.csv", index=False)
        with redirect_stdout(StringIO()):
            report(self.root, rows)
        return json.loads((self.root / "summary.json").read_bytes())

    def test_publication_boundary(self):
        result = self.summary(self.events, self.rows[:1])
        self.assertAlmostEqual(result["seconds_per_scan"], 153.653842)
        self.assertAlmostEqual(result["publication_s"], 62.413394)
        self.assertEqual(result["encoded_science_bytes"], 298368899)
        self.assertNotIn("slowest_24_commit", result)
        with self.assertRaisesRegex(ValueError, "publication"):
            self.summary(self.events.iloc[:-1], self.rows[:1])
        # A matching commit/verify pair can still omit an expected revision.
        with self.assertRaisesRegex(ValueError, "commit"):
            self.summary(self.events, self.rows[:2])
        with self.assertRaisesRegex(ValueError, "verification"):
            self.summary(self.events[self.events.stage != "verify"], self.rows[:1])

    def test_distinct_rolling_windows(self):
        # Controlled durations over the real labels. Reverse verification order
        # so matching by position would put the slow verification in the wrong day.
        labels = [row["case_id"] for row in self.rows]
        commit = self.events[self.events.stage == "commit"]
        verify = self.events[self.events.stage == "verify"]
        commits = pd.concat([commit] * 176).assign(case_id=labels, seconds=[4, 3] + [1] * 174)
        checks = pd.concat([verify] * 176).assign(case_id=labels[::-1], seconds=[12] + [1] * 175)
        stages = self.events.set_index("stage", drop=False)
        events = pd.concat([commits, stages.loc[["prepared"]], checks, stages.loc[["published"]]], ignore_index=True)
        events["total_s"] = events.seconds.cumsum()
        result = self.summary(events, self.rows)
        self.assertEqual(result["slowest_24_commit"]["first"], labels[0])
        self.assertEqual(result["slowest_24_commit"]["mean_s"], 29 / 24)
        self.assertEqual(result["slowest_24_commit_and_verify"]["first"], labels[-24])
        self.assertEqual(result["slowest_24_commit_and_verify"]["seconds"], 59)
        self.assertAlmostEqual(result["commit"]["first_24"]["p95_s"], 2.7)
        self.assertEqual(result["commit"]["last_24"]["p95_s"], 1)
        events.loc[[0, 1], "case_id"] = labels[1::-1]
        with self.assertRaisesRegex(ValueError, "order"):
            self.summary(events, self.rows)

    @unittest.skipUnless(importlib.util.find_spec("yaml"), "Requires YAML recipes")
    def test_pair_rejects_wrong_encoding_or_membership(self):
        configs = DOCS.parents[1] / "configs"
        baseline, alternative = self.root / "build", self.root / "blosc-shuffle"
        digest = self.rows[0]["file_sha256"]

        def fixture(root, recipe=None, status="eligible"):
            dest = root / "generations/native"
            dest.mkdir(parents=True, exist_ok=True)
            plan = {"inventory": {self.rows[0]["case_id"]: digest}}
            if recipe:
                plan["encoding"] = load_recipe(configs / recipe).encoding
            manifest = {"plan": plan, "fields": ["CMI_C13", "DQF_C13"]}
            prepared = {"preparation": "same rule", "decisions": {digest: {"status": status}}}
            (dest / "manifest.json").write_text(json.dumps(manifest))
            (dest / "prepared.json").write_text(json.dumps(prepared))

        fixture(baseline)
        fixture(alternative, "blosc-shuffle.yaml")
        with redirect_stdout(StringIO()):
            compare_pair(baseline, alternative)
        fixture(alternative, "blosc-shuffle.yaml", "excluded")
        with self.assertRaisesRegex(ValueError, "membership"):
            compare_pair(baseline, alternative)
        fixture(alternative, "blosc.yaml")
        with self.assertRaisesRegex(ValueError, "encoding"):
            compare_pair(baseline, alternative)
