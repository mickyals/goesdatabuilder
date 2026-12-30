"""BASE-02, BASE-03 and LEGACY on a bounded real geographic target."""

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import xarray as xr

from goesdatabuilder import GeostationaryRegridder, GOESPipelineOrchestrator, GOESZarrStore, build_native
from tests.reference import verified_source

REGION = "GOES-East"
LAT = np.array([43.64, 43.65, 43.66])
LON = np.array([-79.39, -79.38, -79.37])


@unittest.skipUnless(os.environ.get("M01_SOURCE"), "Blocked: provide the verified daylight NetCDF via M01_SOURCE")
class GeographicBaseline(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.source, cls.reference = verified_source()
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.root = Path(tmp.name)
        with xr.open_dataset(cls.source, engine="netcdf4") as ds:
            if ds.attrs["id"] != cls.reference["observation_id"]:
                raise ValueError("Unexpected source ID")
            # Limit triangulation to the archived 5 x 7 Toronto window. Preserve
            # full-length axes so cached source indices address the original fields.
            x, y = ds.x.values.copy(), ds.y.values.copy()
            x[:2542] = x[2549:] = np.nan
            y[:636] = y[641:] = np.nan
            weights = GeostationaryRegridder(
                x,
                y,
                ds.goes_imager_projection.attrs,
                target_lat=LAT,
                target_lon=LON,
                weights_dir=cls.root / "weights",
            )
            if weights.coverage_fraction != 1:
                raise ValueError("The baseline target must be inside the real source window")

    def setUp(self):
        self.dest = self.root / (self._testMethodName + ".zarr")
        self.pipeline = GOESPipelineOrchestrator(
            data_access={"file_source": [str(self.source)]},
            regridding={"load_cached": True, "weights_dir": str(self.root / "weights")},
            goes={"bands": [13, 15]},
            store={"type": "local", "zarr": {"field": {"chunks": [1, 3, 3], "shards": None}}},
            pipeline={"output_path": str(self.root), "logging": {"level": "WARNING"}},
        )
        self.pipeline.initialize_all(self.dest)
        self.addCleanup(self.pipeline._store.close_store)

    def test_geographic(self):
        self.pipeline.process_all(show_progress=False, continue_on_error=False)
        self.pipeline.finalize()
        with self.assertRaises(FileExistsError):
            build_native(self.source, self.dest)
        with self.assertRaisesRegex(ValueError, "outside existing"):
            build_native(self.source, self.dest / "nested")
        with GOESZarrStore.from_existing(self.dest, mode="r") as store:
            self.assertEqual(store.get_observation_count(REGION), 1)
            np.testing.assert_equal(store.get_array(f"{REGION}/lat")[:], LAT)
            np.testing.assert_equal(store.get_array(f"{REGION}/lon")[:], LON)
        with xr.open_zarr(self.dest, group=REGION, consolidated=False, chunks=None) as ds:
            self.assertEqual(dict(ds.sizes), {"time": 1, "lat": 3, "lon": 3})
            self.assertEqual(
                set(ds.data_vars), {"CMI_C13", "CMI_C15", "DQF_C13", "DQF_C15", "platform_id", "scan_mode"}
            )
            self.assertEqual(ds.CMI_C13.dims, ("time", "lat", "lon"))
            self.assertEqual(ds.CMI_C13.attrs["units"], "K")
            self.assertEqual(list(ds.DQF_C13.attrs["flag_values"]), list(range(7)))
            self.assertEqual(
                ds.time.values[0].astype("datetime64[us]"), np.datetime64(self.reference["observation_utc"][:-1])
            )
            point = ds.sel(lat=43.65, lon=-79.38).isel(time=0)
            # Independent reference from the pre-change, regional a002273 run.
            self.assertEqual(point.CMI_C13.item(), 264.4740295410156)
            self.assertEqual(point.CMI_C15.item(), 259.98492431640625)
            self.assertEqual(point.DQF_C13.item(), 0)
            self.assertEqual(point.DQF_C15.item(), 0)

    def test_interrupted_append(self):
        store = self.pipeline._store
        original = store.append_array

        def stop_after_cmi(path, *args, **kwargs):
            result = original(path, *args, **kwargs)
            if path == f"{REGION}/CMI_C13":
                raise InterruptedError("controlled stop after first CMI")
            return result

        with (
            self.assertLogs("goesdatabuilder", "ERROR"),
            patch.object(store, "append_array", stop_after_cmi),
            self.assertRaises(Exception) as failure,
        ):
            self.pipeline.process_all(show_progress=False, continue_on_error=False)
        self.assertIsInstance(failure.exception.__cause__, InterruptedError)
        lengths = {name: array.shape[0] for name, array in store.get_group(REGION).arrays()}
        self.assertEqual(self.pipeline.processed_count, 0)
        self.assertEqual(self.pipeline.processing_state["last_processed_idx"], -1)
        self.assertFalse(list(self.root.rglob("checkpoint*.json")))
        self.assertFalse(list(self.root.rglob("observations.csv")))
        self.assertEqual(self.pipeline.processing_state["failed_indices"], [0])
        self.assertEqual(
            lengths,
            {
                "time": 1,
                "platform_id": 1,
                "scan_mode": 1,
                "lat": 3,
                "lon": 3,
                "CMI_C13": 1,
                "DQF_C13": 0,
                "CMI_C15": 0,
                "DQF_C15": 0,
            },
        )
