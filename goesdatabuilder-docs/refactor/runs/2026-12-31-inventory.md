# Local source inventories and sampling by UTC hour

31 December 2026. Working tree above `ee48c61675db87c75524ac18861b01b2bf224000` on `refactor/native-goes-zarr`. The [collection decision](../GOES-refactor-framework.md#collection-through-time) keeps every distinct supplied observation at its actual time, preserves known gaps in the inventory and leaves any sampling to the analyst.

## Source evidence and construction

Use the [six Toronto originals](../goes16-point-checks.csv) and the [September manifest](../intervals/g16-20240904-176.csv). Check byte counts and SHA-256 as specified in the [protocol](../REAL-DATA.md). Outputs from build tests were disposable. Existing publications remained unchanged.

- The [June control](2026-12-31-aws.md) is G16-20240628-18, ID `3c31e389-8609-4cab-812a-97ddd1dd24d1`. The exact NOAA URI and Toronto URL were associated with the previously byte-matched source. Local alias paths and an explicit gap survived a CSV round trip. One digest yielded one observation, 16 bands and one quality record. The test uses the verified local original, with no new NOAA download. Both URL and S3 key are caller declarations. The catalogue measures the local bytes.
- The second scan was G16-20240628-19, ID `b92f150f-520e-4cc8-b12a-659c8090797a`. Input order 19, 18, 18 yielded physical order 18, 19, with one slot each. A C13 pair build resumed without another field write. A missing source prevented publication. Reordered complete inputs published successfully. Both returned IDs, digests and Toronto values and flags matched their own references.
- The all-band YAML build kept the full NOAA object URI, a second label and a known gap in the frozen manifest. Removing the gap prevented publication. Replay and subsequent publication with the original mapping succeeded. Lists in YAML resolve relative to the recipe. The existing directory and labelled forms remain available.
- Standalone inventory inspection writes optional `sources.csv` for labels, paths, digests and outcomes. A generation reuses `manifest.json` and the existing per-revision catalogue. The physical format, preparation rule, default representation and separate publication step are unchanged.

**Controlled tests.** The two June instants and bounds were shifted only in the planner's in-memory input to test 18:15 and 18:25 within one hour in reverse filename order. The planner retained both in decoded-time order. No altered image was written. The Toronto sample alone cannot verify a real six-scan NOAA hour. Other controls include a changed creation locator, a missing file, a validation error relabelled as a gap, changed bytes in a private copy and an attempted publication with fewer inputs. These cases were tested separately from the unmodified originals.

## September acceptance

The [sampling tests](../../../tests/test_sampling.py) use the recorded UTC instants and independent archive-hour labels. Start the schedule at 4 September 00 UTC and end at 11 September 07 UTC. Take the first available scan within each selected hour for this example. No hourly rule applies to native construction.

| Check | Observed result |
|---|---|
| Entire pinned inventory | 176 UTC labels, 166 timestamps and ten gaps, each at its recorded position |
| Every fourth observation | 42 observations |
| Every fourth hourly position from midnight | 44 positions, with 9 September 04 and 16 UTC empty |
| First observation within 04–08 UTC on 9 September | 06:25:06.662137984 UTC |
| Published subset from 8 September 21 through 9 September 20 UTC | 14 matching IDs and digests, ten gaps, zero science reads for scheduling |

The [retained gap trial](2026-12-30-intervals.md#what-a-gap-looks-like) supplies imagery for 24 hours. At 00:35 the Toronto C13 measurement is missing and DQF is 0 on `07330385-467b-4ed1-bbc2-a2a7385d8dac`. At 04 UTC there is no scan, time or flag. The four-hour example retained the 00:35, 08:05 and 12:05 scans with their IDs, digests and time bounds.

At 08:05:06.644227072 UTC, G16-20240909-08 has ID `6410762a-09a3-479e-9ebc-f14e0567716c`. Rehashed the original and applied [the independent Atlantic check](../../../tests/verify_regions.py) to CMI_C13 and DQF_C13. The mask agreed at 6,097,855 included centres. The rectangle was rows 1171–2711 and columns 1162–5406 inclusive. Flags and missingness matched exactly. Decoded temperatures met the one-source-ULP bound. The full 166-image sequence was not built.

**Failure cases during review.** Direct reindexing of native instants against the hour matched zero of 166 scans. Reindexing a lazy image dataset after assigning nominal hours encountered a string fill type error. With explicit text fills an empty Atlantic image still fetched 80 science objects. The tutorial now resamples timestamps first, selects whole scans and inserts empty cells only after reducing the result. One standalone check converted empty strings to pandas missing values and compared them to Python `None`. Comparing the explicit gap status fixed that check. The analysis guide also now retains the presence coordinate on the returned summary.

## Reproduction

Set the [test fixture variables](../../../tests/README.md#local-fixtures). For this run the original cache was `~/.cache/goesdatabuilder/m01-a002273`, with its Python 3.14 environment. `GOES_TEST_SEPTEMBER_DATA` pointed to `~/.cache/goesdatabuilder/m042/g16-20240904-176` and `GOES_TEST_SEPTEMBER` to `~/.cache/goesdatabuilder/m042/trial-bG2y14BD/publication`. Keep the inputs and existing publications read-only.

```bash
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 DASK_NUM_WORKERS=2 PROJ_NETWORK=OFF
(cd goesdatabuilder-docs/refactor/intervals && sha256sum -c SHA256SUMS)
plan=tests.test_time_series_plan.TimeSeriesPlan
python -B -c 'import netCDF4, unittest; netCDF4.set_chunk_cache(size=4194304); unittest.main(module=None)' -v \
    "$plan.test_provider_aliases_and_known_gap" tests.test_catalog tests.test_cli \
    "$plan.test_stable_slots" "$plan.test_path_list_build_resume_and_publication" \
    tests.test_time_series_plan.PendingChunkKeys
python -B -c 'import netCDF4, unittest; netCDF4.set_chunk_cache(size=4194304); unittest.main(module=None)' -v \
    "$plan.test_two_instants_in_one_hour" "$plan.test_changed_evidence" "$plan.test_resume_preflight" \
    "$plan.test_compatibility" "$plan.test_definition_and_grid_changes" \
    "$plan.test_older_extent_without_units_still_requires_full_axis" \
    tests.test_sampling tests.test_profile_native tests.test_storage_options.Options
python -m ruff check goesdatabuilder tests notebooks/tutorial_maps.py notebooks/01_native_goes.ipynb
python -m ruff format --check goesdatabuilder tests notebooks/tutorial_maps.py
git diff --check
```

**Results.** 21 and 16 focused tests passed, no skips. The interval checksums, Ruff lint and formatting, launcher syntax and whitespace checks passed. The [notebook](../../../notebooks/01_native_goes.ipynb) validated and ran 46 code cells and 13 figures in a fresh kernel with a temporary copy of the [three-scan June publication](2026-12-31-notebook.md). No generated output was written to the checkout. The provider catalogue and Atlantic scheduling guide examples ran against the daylight original and six-source publication, including an empty query. No dependency changes.

**Next action.** Review the API and tests. Keep July at 176 Toronto revisions for [RATE and DRIFT](../native-handoff.md), with fixed 452-pixel chunks and only the compressor varied. Evaluate Atlantic 452 versus 904 separately with one fixed codec. The [acceptance ledger](2026-12-31-representation.csv) remains at 24 of 26. No full performance run, live backend check, archive-wide build, staging or release occurred.
