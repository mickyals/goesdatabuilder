# GOESDataBuilder · Refactor plan and current handoff

**29 December 2026 · M02 GROUP**

## Current handoff

**GROUP passed for all six GOES-16 originals. Work is paused for discussion at the researcher’s request.** See the [run record](runs/2026-12-29-group.md) for the source IDs, bindings, revision digest, commands, failures and limits. The [cumulative ledger](runs/2026-12-29-group.csv) has 11 passing cases and 14 unrun. Only GROUP changed since CATALOG.

| Topic | Current evidence |
|---|---|
| Repository | The sole checkout is `goesdatabuilder-native` on `refactor/native-goes-zarr`. Commit `09c3792ae7acd19d554ddbfcd65a5861fbc6f235` includes the research records, M01 and CATALOG. GROUP changes remain unstaged. Include the new planner, tests and run records when reviewing. |
| Planning | [plan_native](../../README.md#plan-native-groups) reads a bounded inventory. The six revisions map to two grids and three groups of sizes 1, 1 and 4. A reversed listing reproduced every assignment. Repeated bytes share one slot, explicit gaps remain visible and conflicting revisions stop planning. |
| Older sources | The [approved rule](GOES-refactor-framework.md#accepted-decisions--29-december-2026) resolved the older instrument wording and missing extent units after the initial failures. Single-source writes preserved the original declarations and complete axes. The 2017 C01 zero at (641, 3094) remained observed with DQF 2. |
| Verification | All 22 tests passed without skips on Python 3.14.2. The stronger independent slot-order check also passed separately. The fresh-process daylight comparison matched all 941,432,832 signed codes. |
| Limits | The plan assigns addresses within a frozen inventory. It provides no completion or publication guarantee. The older field comparisons used selected pixels. No multi-source store or production data changed. |

**First unfinished case is M02 RESUME.** Discuss whether to rebuild an incomplete slot or reuse independently verified fields. Completed slots must survive replay without field rewrites. The researcher has deferred this choice. RESUME and PUBLISH remain unrun.

## Previous handoff · M02 CATALOG

**CATALOG passed for the six GOES-16 originals.** The [run record](runs/2026-12-29-catalog.md) contains the observation IDs, source checks, settings, implementation digest, commands, failures and limits. The [cumulative ledger](runs/2026-12-29-catalog.csv) contains ten passing cases and 15 unrun. The nine earlier entries retain their M01 evidence. See the [catalogue guide](../data/goes/multicloudcatalog.md) for a working example.

| Topic | Current evidence |
|---|---|
| Repository | `goesdatabuilder-native` is the only checkout. Branch `refactor/native-goes-zarr` starts at `a0022737df95203100331c26f4865531cc52710f`. The original directory was removed after all paths, branches, history, unstaged work, and research records were accounted for. The local `version2` branch remains. New files are untracked. |
| Verification | All 16 tests passed with Python 3.14.2. Independent source inspection, CSV export, rediscovery and reload matched 6 observation rows, 96 band rows and 6 quality rows. The M01 full-disk comparison also passed. |
| Evidence and compatibility | Use `hash_sources=True` to distinguish different bytes with the same declared identity. Legacy quality CSVs have no source key. They remain readable. Rebuild into a fresh directory to obtain keyed metrics. Header checks prevent a mixed-schema append. Interrupted writes remain a risk. |
| Decisions | The [mathematical framework](GOES-refactor-framework.md) includes [accepted decisions](GOES-refactor-framework.md#accepted-decisions--29-december-2026). No scientific filter, automatic conflict resolution, or production cutover was introduced. |

**M02 GROUP was the next case at this point.** Check the older instrument wording and the missing units on `x_image_bounds` and `y_image_bounds` in the 2017 and 2018 originals against the declared radian axes before enabling native writes for those scans. Test two grids, three strict storage groups, stable revision-to-slot assignments, repeated locations, conflicting evidence and gaps. RESUME and PUBLISH follow separately.

## Previous handoff · Baseline and M01

**M01 passed for G16-20240628-18.** The [run record](runs/2026-12-29-m01.md) gives the source IDs, revision and change digest, settings, commands, numerical comparisons, injected failures and limitations. The [run ledger](runs/2026-12-29-m01.csv) has nine passing cases and 16 unrun. The [original ledger](acceptance.csv) remains the template. The [native example](../../README.md#one-native-scan) uses a separate local destination.

| Topic | Current evidence |
|---|---|
| Checkout | Uncommitted changes on `refactor/native-goes-zarr` from `a0022737df95203100331c26f4865531cc52710f`. At the time of M01, the original `version2` checkout and its handoff files were preserved. Include the untracked modules, tests and handoff records when reviewing the diff. |
| Software | All 10 tests passed with the verified original on Python 3.14.2. A fresh process compared 32 fields, all 941,432,832 signed codes, flags, masks, metadata and axes. CMI error stayed within one source ULP. The Toronto point selected (638,2545), C13 2861 with DQF 0. The older signed controls were checked from archived extracts. |
| Legacy risk | The bounded geographic comparison passed. BASE-03 reproduced unequal array lengths after an interrupted append. No recovery fix or production publication was attempted. An injected native failure left no destination. |
| Decisions | See the [researcher’s accepted choices and remaining decisions](GOES-refactor-framework.md#accepted-decisions--29-december-2026). No multi-source eligibility decision, interpolation policy change or production cutover follows from M01. |

**M02 CATALOG was the next case at this point.** The task was to verify all six originals, compare standalone and open-source inspection by revision, then export, rediscover and reload the catalogue. Preserve observations when optional metrics are missing and isolate a broken reference. Existing CSV exports lack a stable quality key. Resolve migration before writing to any existing catalogue. Continue with GROUP, RESUME and PUBLISH in separate disposable outputs.

## Original review handoff · 29 December 2026

**Next behaviour to review** — follow a real observation from its source to the existing geographic output. The first implementation candidate is a native round trip for one scan. The researcher has requested a design and real-data tests. Implementation awaits delegation.

| What is known | Record |
|---|---|
| GOESDataBuilder baseline | [main at a002273](https://github.com/mickyals/goesdatabuilder/tree/a0022737df95203100331c26f4865531cc52710f) with [simplify](https://github.com/mickyals/goesdatabuilder/tree/db789f758547af4deac8d0f2d8604e9c16996dd5) and [testing](https://github.com/mickyals/goesdatabuilder/tree/eb8deb732c4275aa5555f2529cdad635651078f3) as comparison branches. Check the working tree before porting anything. |
| Data | Real GOES-16 ABI-L2-MCMIPF observations from the [University of Toronto THREDDS catalogue](https://redoak.cs.toronto.edu/thredds/catalog/datasets/GOES/catalog.html). See [source checks](REAL-DATA.md). Six sources were independently verified across two grids and three storage groups. See [full-file checks](evidence/netcdf-audit.csv). |
| Software | Static review only. The [25 software cases](acceptance.csv) start unrun. The source audit and arithmetic checks establish independent expectations. No native conversion, recovery, package test suite or benchmark has passed on their strength. |
| First open decision | Confirm which source metadata must round-trip, whether point selection follows the proposed rule and who may change the derived quality policy. See the [decision table](GOES-refactor-framework.md#11-what-requires-a-decision). |

## First review prompt

> Read AGENTS.md and goesdatabuilder-docs/refactor/PLAN.md. Check the actual Git revision, branch and local changes. Review only. Trace G16-20240628-18 and its C13 value at row 638, column 2545 through discovery, catalogue, reading, grid resolution, quality handling and storage. Distinguish what exists from what is proposed. Compare with the 2017 grid and the real mixed C01 flags. Show one property, one statistic and one transformation. For each risk give a code location, evidence, a counterexample, the smallest adequate change and the decision owner. Keep files, production jobs and Git history untouched.

## What transfers from JRT

The [v3-layer0 handoff](https://github.com/mickyals/jax_research_template/blob/f002e8afb38f4d338c5c6faabf2b871e26eba86c/docs/build-map.md#current-handoff) at f002e8a reports work through M08f and calls for [consolidation before M08g](https://github.com/mickyals/jax_research_template/blob/f002e8afb38f4d338c5c6faabf2b871e26eba86c/docs/jrt-v3-design.md#consolidation-before-m08g). It asks who owns the property, the eligible population and the transformation. The following GOES examples use the same questions. They leave the libraries independent.

| Role | Real example | Counterexample or boundary |
|---|---|---|
| Intrinsic property | The source declares C13 in kelvin. Its packed type, conversion, valid range, axes and meaning travel with the field. | A different subset changes the observed maximum. The declared units and bounds stay fixed. |
| Statistic | In the daylight scan the 15 centres inside the test box average 262.459511 K under equal pixel weights. | Including all 35 downloaded pixels gives about 261.730 K. Store a repeated statistic as an ordinary derived quantity with its source, support, retained coordinates, weighting, method and units. |
| Transformation | A scientist might request a departure from a reference temperature. | A supplied constant, a value fitted on eligible scans and a versioned external reference may have identical numbers. Their eligibility, provenance and reuse conditions differ. Preserve the chosen reference across retries. |

When a study withholds data, specify separately which readings may contribute to a statistic, which a consumer may see and which can be scored. Withhold a single pixel, change its value only in a disposable copy and check that no visible result depends on it when the method forbids that dependency. No automatic scaling, quality filtering or climatology is implied by GOES packing.

JRT's [real-image test](https://github.com/mickyals/jax_research_template/blob/f002e8afb38f4d338c5c6faabf2b871e26eba86c/tests/real_data/test_image_batches.py) compares two representations against a separately decoded preview. Here the equivalent check uses a source index, a geographic query and an independently recorded reference. GOES scientific acceptance requires verified real inputs.

## Delivery order

Use a fresh run record for each comparison. The table gives entry conditions and stopping points. The [protocol](REAL-DATA.md) defines the data requirements and the [ledger](acceptance.csv) defines detailed expectations.

| Stage | Work when delegated | Evidence needed to advance |
|---|---|---|
| Baseline | Check project instructions, actual callers and supported environment. Observe a real legacy read. Interrupt a disposable write. | BASE-01 to BASE-03 record real input, config, behaviour, lengths and any mismatch. A reproducible defect is a finding to preserve. |
| M01 · One scan | Use the daylight file. Preserve 16 CMI and 16 DQF fields in native layout. Exercise a point reader independently. | READ, STORE, MEANING, COORDINATES, POINT and LEGACY. Reopen in a new process. A valid reading and a wrong address carrying the same DQF must be distinguished. |
| M02 · Six scans | Plan compatible groups and slots. Tie publication to committed data and catalogue records. | CATALOG, GROUP, RESUME and PUBLISH. Reverse discovery order after a failure. Replay must rewrite zero completed fields. |
| M03 · Queries | Retrieve a series and geographic box across both grids. | SERIES, BOX, DOMAIN and READS. Check named values, actual centres, inclusion masks and transferred bytes. |
| M04 · Throughput | Freeze an additional real interval from the same catalogue and use authorised scratch destinations. | RATE and DRIFT. Matched 24-hour pilot and 168-hour measurement, including day and night. The six references cannot stand in for a time series. |
| Derived work | Characterise quality and geometry early. Require a policy decision before changing published results. Test both input formats once M01 exists. | DQF-01, DQF-02, GRID-01, EQUIV-01, STAT-01 and PAIR-01. Hold the choice of contributors fixed when claiming equivalence. |

**Compatibility and rollback.** Keep existing geographic configuration and reads working. Use a separate native destination. Verify the previous generation remains readable after a failed pilot. Publish only after approval. If a candidate breaks equivalence, leave it unpublished, return readers to the last accepted generation and retain the failing evidence.

## Records and authority

The [root instructions](../../AGENTS.md) define the interaction. The [framework](GOES-refactor-framework.md) owns proposed guarantees. Keep accepted decisions in the existing project design record if present. Otherwise add a dated decision in the framework's decision section with the issue, alternatives, choice, consequences, owner and enforcing case. A proposal stays open until accepted.

This plan owns the current handoff. Update it after delegated work with the most recent evidence path, tested revision, unresolved findings and first unfinished behaviour. Keep prior history. Copy the ledger for a run and record results there. Keep large logs, full scenes, stores and private settings outside Git.

## Original M01 implementation prompt · completed

> Implement M01 only after the baseline and choices governing M01 are settled. Work in an isolated worktree from the agreed base on refactor/native-goes-zarr. Start with G16-20240628-18 and a wrong-index control that fails for the intended reason. Use the complete verified NetCDF, a disposable local destination and the existing geographic reader. Follow the M01 checks and real-data protocol. Report the revision, diff, commands, verified behaviour, limitations and next open case. Leave staging, committing and pushing to me.
