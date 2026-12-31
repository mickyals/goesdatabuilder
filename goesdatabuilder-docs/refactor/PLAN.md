# GOESDataBuilder · Refactor plan and current handoff

**31 December 2026 · Atlantic retrieval, July performance trial and separate PR branch**

## Current handoff

**Agreed goal.** Turn many GOES files into a time-indexed full-disk dataset for analysis and machine learning. Store observations once on the native grid. Expose geographic selection through xarray. Transform only on request. Start with the [researcher's decision](GOES-refactor-framework.md#collection-through-time) and [full-disk admission rule](GOES-refactor-framework.md#prepared-timesteps). Reconsider any abstraction, including recent work, against its callers and the guarantee it protects.

**Branch split.** The researcher delegated committing and pushing both branches and retains PR creation. Use `pr/native-goes-zarr` at `9618c4e2d89bc7b8bdb43a0e679f330a33d86fdd` for the PR into `main`. It has one commit based on `a0022737df95203100331c26f4865531cc52710f` and is checked out in the sibling `goesdatabuilder-pr` worktree. Keep the research history here. The proposed PR moves required test controls into `tests/fixtures` and excludes the research archive, handoffs, benchmark scripts and internal instructions. All 71 files in the staged PR tree matched the reviewed export and the Python package matched the research checkout. Offline discovery passed 26 tests and skipped 70 fixture-dependent tests. Three targeted checks including the verified June original passed separately. The PR worktree passed Ruff, checksum and relative-link checks.

**Performance.** The [June Atlantic comparison](runs/2026-12-31-atlantic.md) passed source checks for both widths. The local median for computing an already selected C13 pair fell from 0.577 s to 0.263 s for 904-pixel chunks. The default stays at 452. The separate July trial started on a fixed source snapshot at 19:18:58 UTC. Inspect the run record and private logs before starting any new work. Preserve running jobs, publications and the interrupted pilot.

**Collection work.** On `refactor/native-goes-zarr` above `ee48c61675db87c75524ac18861b01b2bf224000`, the [collection and sampling checks](runs/2026-12-31-inventory.md) cover lists of local paths, original provider labels, repeated copies, known gaps, a two-scan build and the September sampling control. Python and YAML share the planner. [Catalogue inspection](../observation_catalog.md#keep-original-provider-keys) keeps caller-supplied URIs and local paths. Source acquisition remains separate.

**Benchmark preparation.** The [July launcher](../../tests/profile_week.sh) now compares the default with [byte shuffle](../../configs/blosc-shuffle.yaml), checks matched populations and supports reverse order. The [bounded checks](runs/2026-12-31-july-review.md) cover the real June C13 chunk trade-off and the first July scan. The [protocol](native-handoff.md) distinguishes the slowest 24 commits from the slowest 24 paired commit and verification intervals. The full 176-hour comparison was launched after those checks.

**Earlier review.** The [PR preparation record](runs/2026-12-31-pr.md) covers the local changes above `e62dff7`, the migration and publication references, and the extended catalogue checks. The 88 distinct tests passed in batches. Two inspection workers produced identical tables across all 176 July files. The two-pass mean for header inspection fell from 75.104 to 43.088 seconds under concurrent load. Continue to keep working files, research evidence and existing publications separate. The [July payload study](runs/2026-12-31-compression.md) completed 176 paired round-trips across all 16 bands. Blosc with Zstd level 3 and byte shuffle used 46.30 GiB compared with 51.64 GiB for the default. Median in-memory writes took longer. The default remains unchanged.

**Review point.** On `refactor/native-goes-zarr`, use `git log -1 -- goesdatabuilder-docs/refactor/runs/2026-12-31-aws.md` to locate the review checkpoint. Its M04/M05 parent is `e62dff7a778464d5799b5d29d4aadbe979a55ecf`. The researcher delegated this local commit only. The [build and verification guide](../storage.md) covers construction, verification and store transfer. The [analysis guide](../analysis.md#the-atlantic-region) covers the Atlantic box. The [run record](runs/2026-12-31-representation.md) links the verified sources, settings, failures and checks.

**Population agreed.** [Preserve each distinct supplied observation](GOES-refactor-framework.md#collection-through-time), including several in the same hour. Keep all original locators for identical bytes. Record gaps explicitly. Flag invalid sources and resolve competing revisions before publication. Keep eligibility separate from native preservation. Choose any regular schedule with xarray at analysis time. The hourly Toronto benchmark has a fixed inventory. An [anonymous S3 download](runs/2026-12-31-aws.md) matched the Toronto `G16-20240628-18` original byte for byte. The [listing comparison](runs/2026-12-31-july-review.md#population) found six NOAA keys in that hour and 1,057 in the 176 July hours. Keep the 176 identified Toronto revisions fixed for this benchmark. The S3 input question is separate from copying a verified Zarr generation to a caller-owned store.

**Getting started.** The [xarray tutorial](../../notebooks/01_native_goes.ipynb) follows the three verified 28 June 2024 scans through the catalogue, a separate C01/C13/C15 publication, native selection, interpolation and missingness. Section 9 switches between rectilinear and native views of Toronto, the Atlantic and the full disk. Section 10 samples the Atlantic by UTC hour and checks the September schedule, including its two missing four-hourly positions. The [notebook companion](../../notebooks/tutorial_maps.py) keeps the bilinear and two KNN examples separate from the package API. See the [notebook checks](runs/2026-12-31-notebook.md) for the source controls and comparison limits.

**M04.3 and M04.4.** The researcher chooses build bands, read bands and [physical representation](GOES-refactor-framework.md#researcher-selected-representation) independently in [YAML](../../configs/build.yaml). Full builds keep the 16-pair rule. A partial build measures the selected pairs and requires positive full-disk support for each selected C07–C16. Selected reflective bands can have zero support. Recovery freezes the construction choices. Publication checks the encoded layout and signed fields. The caller binds a named backend for transfer and retrieval. Keep live S3 trials with the receiving team.

**M05.** The researcher chose [explicit bounded Delaunay](GOES-refactor-framework.md#bounded-spatial-interpolation). See [analysis](../analysis.md) for the same operation on decoded NetCDF and native Zarr. Check original contributors, masks, units and source-group flag definitions. Finite flagged values contribute. All positive-weight vertices need complete evidence. Keep the categorical summary separate from instrument codes and computation status.

**Evidence before PR preparation.** [All 85 discovered tests passed](runs/2026-12-31-representation.md#regression-coverage) across batches with no skips. The [ledger](runs/2026-12-31-representation.csv) records 24 passes out of 26. The [derived controls](runs/2026-12-31-representation.md#derived-controls) include actual mixed and unanimous C01 triangles, a C15 direct hit and near-edge failure, changed domains and two full native grids. The [single July scan](runs/2026-12-31-representation.md#july-single-scan-checks) used 298,368,899 encoded science bytes for Zstd and 272,060,822 for Blosc. Both passed source checks. Their timings exceeded 120 s per scan under different loads. No sustained performance result follows from these trials.

**First unfinished comparison.** The active matched end-to-end [July build and publication comparison](native-handoff.md#compare-compression-and-throughput-on-the-july-week) covers 176 expected hours. RATE and DRIFT require the complete run. Keep the existing interrupted pilot and published controls unchanged. The September sequence has ten gaps and remains a separate control. No production switch or release is part of these checks.

### Suggested prompt for a fresh chat

> Read AGENTS.md and the current handoff. Check both branches and the July trial status without restarting or disturbing any job. Validate the two complete publications, reader results and drift evidence before assessing RATE and DRIFT. Keep research evidence on the research branch. The researcher owns PR creation and release decisions.

## Previous handoff · Source precision and paired support

**Revision.** On `refactor/native-goes-zarr`, use `git log -1 -- goesdatabuilder-docs/refactor/runs/2026-12-30-precision.csv` to locate the handoff commit. Its parent is `d0ea71462b31c54c5df5c9204b8bfaba74de4492`. The [run record](runs/2026-12-30-precision.md#reproduction) identifies the tested code by digest. Check the live HEAD and working tree before continuing.

**Construction.** [configs/build.yaml](../../configs/build.yaml) accepts only `root`, `generation` and `sources`. The [YAML commands](../../README.md#build-from-yaml) build or resume a local candidate, then verify and publish separately. The [archived default was rejected](runs/2026-12-30-precision.md#legacy-yaml-check). Use the [migration table](../migration.md#migrating-a-legacy-yaml-file) to distinguish retired options from functionality available in Python. A caller can [copy a verified generation](../storage.md#copy-a-published-generation-to-a-zarr-store) to an empty prefix on a configured Zarr store and open it there. Live S3 checks remain with the colleague supplying the store.

**Reading.** The [precision decision](GOES-refactor-framework.md#source-precision-in-time-series-readers) restores the source scale and offset types before decoding. Earlier groups use the float32 interpretation only when it reproduces the original group identifier. An unmatched group retains the previous decoding. The [run record](runs/2026-12-30-precision.md#reader-and-storage-checks) details the additional metadata reads for older groups.

**Results.** [STAT-01 and PAIR-01 passed](runs/2026-12-30-precision.md#results) on the verified controls. All 98 selected C13 pixels and six reference means matched. The daylight paired difference used only column 4501 and retained the separate measurements and flags at 4502. All 74 tests passed across seven batches without skips after [correcting the store test](runs/2026-12-30-precision.md#reproduction) to distinguish band metadata from imagery. The [ledger](runs/2026-12-30-precision.csv) now has 20 passes and six unrun cases. The earlier failure remains in the YAML record.

**Next discussion.** Start with the [historical quality control](runs/2026-12-30-precision.md#historical-quality-control). On G16-20240628-18, C01 flags (0, 0, 2) under controlled weights (¼, ¼, ½) produced code 1 in the retired classifier. Its documented mixed category was 5. The [current geometry function](../../goesdatabuilder/interpolation.py) returns contributors and weights. The researcher has yet to choose a derived flag and contributor policy. DQF-01, DQF-02, GRID-01 and EQUIV-01 remain open.

**Data and timing.** Use the [existing Python environment and six verified sources](runs/2026-12-30-stores.md#environment-and-commands). Preserve the read-only publication, cached originals and interrupted pilot. Leave RATE and DRIFT until near the end of the refactor, with all [176 July hours](runs/2026-12-30-intervals.md#offline-checks). The separate September series has 166 scans and ten missing hours. Only a [24-hour subset](runs/2026-12-30-intervals.md#what-a-gap-looks-like) was built and published.

### Archived prompt for the previous handoff

> Read AGENTS.md and the current handoff in goesdatabuilder-docs/refactor/PLAN.md first. Check the live branch, HEAD and working tree. Start with review and discussion only. Follow the research commandments, engineering principles, framework, real-data protocol and latest precision ledger. Review the YAML migration table against the old callers at e803ccf and the current CLI. Identify any important construction use case still missing. Keep storage, retrieval and optional interpolation separate.
>
> Trace the G16-20240628-18 C01 mixed and unanimous controls from the original through native Zarr to explicit Delaunay contributors. Separate controlled weights from actual geometry. Compare policies for direct hits, zero weights, missing or invalid measurements, mixed categories and outside-hull targets. Explain what would distinguish NetCDF and Zarr equivalence from mere agreement in array shape. Recommend a small next step, its tests and the decisions I need to make before implementation. Preserve the checkout, jobs, sources and publications. Leave performance and S3 trials deferred. Do not edit, install, download, commit or push during review.

## Previous handoff · YAML construction

**Construction.** Working changes from `d0ea71462b31c54c5df5c9204b8bfaba74de4492` on `refactor/native-goes-zarr`. Use [configs/build.yaml](../../configs/build.yaml) and the [two commands](../../README.md#build-from-yaml) with optional PyYAML. The researcher chose a local build that prepares and a separate explicit publication. The [real scan trial](runs/2026-12-30-yaml.md#commands-and-results) used the G16-20240628-18 original. Both input forms worked. The packaged CLI built the unmodified example in private scratch. Six CLI checks and 22 regression tests passed.

**Open analysis finding.** The [direct mean of the decoded orbital view](runs/2026-12-30-yaml.md#reader-review) exceeded the STAT-01 tolerance in all six windows, despite exact address agreement and individual temperatures within one source ULP. Review source-precision decoding before adopting derived statistics. The [updated ledger](runs/2026-12-30-yaml.csv) records 18 passes, one failed comparison and seven unrun cases. No interpolation or flag policy changed.

**Next work.** Keep RATE and DRIFT deferred until near the end of the refactor. Use all 176 expected July hours then. Keep live S3 checks with the colleague supplying the configured store. Consult the researcher before changing the decoder or choosing a derived quality rule.

## Previous handoff · M04.2

**Configured stores.** Working changes from `c42d9454db3c6ff61120726ba82f7f31d52203d6` on `refactor/native-goes-zarr`. The researcher chose [local verification followed by a copy to a new immutable prefix](GOES-refactor-framework.md#zarr-store-compatibility). Use [copy_generation](../storage.md#copy-a-published-generation-to-a-zarr-store) with the caller's configured Store or StorePath. Open that prefix directly. No cloud driver or service configuration was added. The colleague supplying S3 will carry out the live backend checks.

**Recovery and reads.** All [66 tests passed](runs/2026-12-30-stores.md#environment-and-commands) without skips. A controlled exit before local chunk replacement left temporary files that the prior restart included in a receipt. The [corrected trial](runs/2026-12-30-stores.md#controlled-interruption) preserved the fragment outside the generation and published successfully. The six-source transfer retained all 28,553 keys. Four installed store classes were exercised locally. See the [store observations](runs/2026-12-30-stores.md#store-observations).

**Performance deferred by the researcher.** Leave RATE and DRIFT until near the end of the refactor. Use the [full 176-hour July series](REAL-DATA.md#local-native-throughput) in a fresh root then. The [first pilot stopped](runs/2026-12-30-rate.md#deferred-interval) after 11 of 24 receipts. It was never published. No repeat or week run started. The six-control timings are preliminary. The [last completed ledger](runs/2026-12-30-index.csv) retains 18 passes and eight unrun cases. The [September gap control](runs/2026-12-30-intervals.md#what-a-gap-looks-like) remains separate.

### Start here

Read [AGENTS.md](../../AGENTS.md), the [research commandments](../research-commandments.md), [engineering principles](../engineering.md), [framework](GOES-refactor-framework.md), [protocol](REAL-DATA.md) and [acceptance template](acceptance.csv). Check the live branch, HEAD and local changes. Use the [current environment and tests](runs/2026-12-30-stores.md#environment-and-commands). The next implementation scope remains with the researcher.

## Previous handoff · Interval inputs and local gap trial

**Scope.** Working changes from `c42d9454db3c6ff61120726ba82f7f31d52203d6` on `refactor/native-goes-zarr`. The [two 176-hour GOES-East inventories](REAL-DATA.md#hourly-interval-caches) cover July and September 2024. Keep the originals under `~/.cache/goesdatabuilder/m042/` separate from the six earlier controls. The production package and existing publications are unchanged.

**Verified inputs.** All 342 original files are cached and [both plans passed](runs/2026-12-30-intervals.md#offline-checks). July had 176 observations. September had 166 observations and ten archive gaps. All 16 interrupted transfers completed against the same source validators. Only the 24-hour September subset was built and published.

**Local observations.** The [September trial](runs/2026-12-30-intervals.md#what-a-gap-looks-like) spans all ten absent archive hours. Fourteen scans were prepared and published to a private root. The ten empty queries read no science chunks. The 00:35 observation on 9 September was retained with missing Toronto C13 and flag 0. Two apparent gaps in older CSVs were extraction failures. The [Toronto and Atlantic comparison](runs/2026-12-30-intervals.md#toronto-and-the-atlantic) used two and 80 science chunks respectively on G16-20240628-18.

**Next work.** The researcher wants [Zarr store compatibility](GOES-refactor-framework.md#zarr-store-compatibility) with priority for object storage and S3. Current publication and measurements are local POSIX only. Check recovery and publication against each backend's actual operations, including the local temporary-object failure. Keep construction, verification, publication and retrieval separate. Establish a measured slow interval and matched 24-hour and 168-hour runs before evaluating RATE and DRIFT. The [ledger](runs/2026-12-30-index.csv) retains 18 passes and eight unrun cases.

### Interval checkout instructions

Check [AGENTS.md](../../AGENTS.md), the live branch, HEAD and changes. Read the [research commandments](../research-commandments.md), [engineering principles](../engineering.md), [framework](GOES-refactor-framework.md), [real-data protocol](REAL-DATA.md) and [acceptance template](acceptance.csv). Use the [interval commands](runs/2026-12-30-intervals.md#offline-checks) and [six-source commands](runs/2026-12-30-index.md#commands). Commands in older records refer to their own revisions.

## Previous handoff · M04.1

**M04.1 · Working tree on `refactor/native-goes-zarr` from `c569257c02cc6d62b0befbbf35b9a562e84fc64b`.** The [indexed publication](GOES-refactor-framework.md#indexed-publication) separates building and preparing native scans from sample retrieval. The local publisher captures digests during its existing checks, independently verifies the originals and seals one index with the generation. A [time slice at open](../analysis.md#select-a-native-region-through-time) limits the selected scans before building the lazy arrays. The reader verifies the encoded objects it uses, including delayed reads. Format 1 keeps its full preflight.

**Local checks.** The [six original scans](goes16-point-checks.csv) produced 192 field writes and zero on replay. All 59 tests passed across four batches. The independent packed and decoded audit matched 5,648,596,992 codes and masks across all six originals. Two readers retained their previous generation through the retried switch. Compared with the previous six-scan generation, only `index.bin` and `verified.json` differed. The exact G16-20240628-18 midpoint open read 217,890 Zarr bytes and 118,584 index bytes, plus the pointer and seal. Computing the Toronto C13 pair used two science chunks. Computing an empty point or box used none. Substituting the neighbouring DQF_C01 chunk would turn 2 into 0. It now fails verification. See the [run record](runs/2026-12-30-index.md), [controls](runs/2026-12-30-index.md#failures-and-controls) and [protocol](REAL-DATA.md#indexed-publication-checks).

**Next discussion.** The [ledger](runs/2026-12-30-index.csv) retains 18 passes and eight unrun cases. Agree on the longer verified interval, backend and measurement boundaries before RATE and DRIFT. Report construction, verification, opening, retrieval and reductions separately. The local request counts establish neither archive throughput nor remote performance. No production switch, sampling policy, YAML interface, sharding or codec comparison was part of this trial.

## Previous handoff · M03.5

**M03.5 · Working tree on `refactor/native-goes-zarr` from `e803ccf901ec286956fea2abeae2e7c092121921`.** The [decision](GOES-refactor-framework.md#architectural-consolidation) retires the append pipeline, generic store builder, configuration hierarchy and observation and regridding wrappers. Use the [migration guide](../migration.md) to find the replacement for each operation. The [representation invariants](GOES-refactor-framework.md#representation-invariants) specify what the stored arrays, revision keys, catalogue, planned slots, selections and interpolation contributors must mean.

**Verification passed locally.** All 49 tests passed across the wheel runs, including the prepared tests repeated after two omitted reference CSVs were supplied to the scratch copy. The interrupted build rewrote 96 pending fields, then zero on replay. All 28,552 files matched the earlier six-scan generation. An independent comparison checked 5,648,596,992 codes and masks against the [six verified originals](goes16-point-checks.csv). The [ledger](runs/2026-12-30-consolidation.csv) still has 18 passes and eight unrun cases. See the [run record](runs/2026-12-30-consolidation.md) and [protocol](REAL-DATA.md#architectural-consolidation).

**Distinguishing checks.** The historical reader recovered the original regional product made with the previous writer. A same-shape interpolation trial exposed a coordinate-name collision. Distinct target axes now preserve the source centres. The RGB display now draws the supplied geography, including the northern first row of the Toronto window. See the [failures and corrections](runs/2026-12-30-consolidation.md#failures-and-corrections).

**Next discussion.** Review the interface and evidence before M04. Opening a generation still reads all encoded commitments. Agree on the backend and integrity requirements before measuring RATE or DRIFT on a separate verified interval. Full-file checks for G18 and G19, derived product policy and production release remain open. Multiple incompatible geometries still require separate group views.

## Previous handoff · M03

**M03 passed locally.** Working changes on `refactor/native-goes-zarr` from PUBLISH commit `ba611baa94c2af35e06d90466e5b55bca2e59b55`. SERIES, BOX, DOMAIN and READS passed on the [six originals](goes16-point-checks.csv) and the retained six-scan generation. The [ledger](runs/2026-12-30-queries.csv) has 18 passes and eight unrun cases. See the [run record](runs/2026-12-30-queries.md), [example](../analysis.md#select-a-native-region-through-time), [decision](GOES-refactor-framework.md#orbital-slot-queries) and [protocol](REAL-DATA.md#orbital-slot-and-geographic-queries).

**Reader contract.** `open_goes` opens a pinned slot as a lazy xarray dataset with a common native geometry and per-time platform, revision and group keys. East selects G16 before 7 April 2025 15:10 UTC and G19 thereafter by observation time. The handover check used controlled metadata. All six original files were G16. `select_geographic` accepts points or geographic bounds. Windows expose original row and column labels, two-dimensional latitude and longitude, and an inclusion mask. The original arrays, gaps and flags are preserved.

**Distinguishing checks.** The requested Ontario window contained 100,266 centres out of 109,395 cells. Its first cell was outside the bounds. The Toronto point matched the corresponding slice through time. A reference midpoint first failed because of ellipsoid rounding. Retaining the literal radii fixed the control. Selecting only a measurement and flag originally lost the separate extent variables. The validated image bounds now travel with the scan axes. The [results](runs/2026-12-30-queries.md#regression-checks) cover 34 existing tests and eight new tests in separate runs.

**Next discussion.** Each local open still hashes about 2.16 GB in this six-scan trial. The Toronto point and small box each read about 1.51 MB of science chunks for the six C13 pairs. Discuss the integrity cost and the intended backend before M04 RATE and DRIFT. That work requires a separate verified interval and authorised destinations. Full-file G18 and G19 comparisons, derived interpolation policy and production cutover remain open.

### Earlier M03 checkout instructions

Check [AGENTS.md](../../AGENTS.md), the live branch, HEAD and local changes. Read the [research commandments](../research-commandments.md), [engineering principles](../engineering.md), [framework](GOES-refactor-framework.md), [real-data protocol](REAL-DATA.md) and [acceptance template](acceptance.csv). Use the [existing environment](runs/2026-12-29-group.md#commands-and-settings) and [M03 commands](runs/2026-12-30-queries.md#commands). Keep generation directories unchanged. All source data and scratch runs stay outside Git.

## Previous handoff · M02 PUBLISH

**Scope and revision.** Local POSIX publication on `refactor/native-goes-zarr` from PREPARED commit `2252501a36eacdeae4ca8204d1a21bcc5be6b8b6`. See the [accepted design](GOES-refactor-framework.md#local-publication), [usage](../storage.md#publish-a-local-collection), [protocol](REAL-DATA.md#local-publication-checks), [run record](runs/2026-12-30-publish.md) and [cumulative ledger](runs/2026-12-30-publish.csv). This is a disposable trial. No production destination or remote coordination is involved.

**Reader contract.** Build privately under `generations/<name>`. Publication independently verifies the original sources, all slots, membership and catalogue before it replaces `CURRENT.json`. Each reader resolves that pointer once and uses its generation directory for all related data. Keep verified directories unchanged and accessible. Opening still incurs a full read of encoded commitments.

**PUBLISH passed locally.** All five M02 cases have passed their assigned checks. The cumulative ledger has 14 passes and 12 unrun cases. All 34 tests passed without skips. Fresh readers matched all 32 fields for five full disks in the first generation and six in the second. The [six originals](goes16-point-checks.csv) were reverified after the trial.

**Distinguishing observation.** The first inventory deliberately omitted G16-20240628-18. A partial write, damaged catalogue and process exit immediately before replacement all left the first pointer intact. After the successful switch, old xarray and Dask readers retained 19 UTC at position 1. A new reader saw 18 UTC there. The C13 codes at (638, 2545) were 2298 and 2861 with DQF 0 in both cases.

**Verification correction.** Optimized Python disabled a pandas catalogue comparison. The separate selection check still blocked the false exclusion. The corrected writer and publisher use explicit comparisons, including a one-pixel count difference that leaves eligibility unchanged. Six focused tests passed normally and with optimization. See the [failure record](runs/2026-12-30-publish.md#findings-and-limits).

**Next discussion.** Review M03 SERIES using the two real geometries, three storage groups and the existing point lookup. Keep observation times and gaps, revision keys, quality definitions, selected indices and actual centres visible. Establish how to measure read costs separately from opening and verifying the generation. BOX, DOMAIN and READS remain open. This trial makes no production release decision.

### Earlier PUBLISH checkout instructions

Check [AGENTS.md](../../AGENTS.md), the live branch, HEAD and local changes. Read the [research commandments](../research-commandments.md), [engineering principles](../engineering.md), [framework](GOES-refactor-framework.md), [protocol](REAL-DATA.md) and [acceptance template](acceptance.csv). Use the [existing environment](runs/2026-12-29-group.md#commands-and-settings). Keep source files and [disposable runs](runs/2026-12-30-publish.md#commands) outside Git.

## Previous handoff · M02 PREPARED

**Accepted design.** The researcher chose [prepared membership over native slots](GOES-refactor-framework.md#prepared-membership-over-native-slots). This supersedes the earlier selection-before-allocation proposal below. One local native collection retains every successfully preserved revision, including excluded scans. An index records decisions, reasons and their evidence. The xarray views select only eligible slots. Unresolved required evidence blocks preparation. A damaged completed slot blocks opening and replay.

**Revision and scope.** Working changes on `refactor/native-goes-zarr` from `1a4164a82c0bff092ebdf8036e491128979a5c9c`. See the [example](../storage.md#open-a-prepared-collection), [real-data protocol](REAL-DATA.md#prepared-timestep-checks), [run record](runs/2026-12-30-prepared.md) and [ledger](runs/2026-12-30-prepared.csv). Preparation is local and unpublished. The [six pinned originals](goes16-point-checks.csv) retain their GROUP locations. Test changes to measurements only in disposable copies.

**PREPARED passed.** All six originals were eligible across two grids and three groups. The independent audit matched 5,648,596,992 signed codes and masks per trial, with exact flags and decoded CMI within one source float32 ULP. June 28 had three observations, one in 18:04–18:06 UTC, and none in 05:00–17:59 UTC. The [ledger](runs/2026-12-30-prepared.csv) now has 13 passes and 13 unrun cases.

**Controlled trials.** Removing C07 support from a private copy of G16-20240628-18 yielded five prepared revisions and six native revisions. The 19 UTC scan moved to prepared position 1 while retaining physical slot 2. Removing C01–C06 support from a separate copy of G16-20240628-04 retained all six. Both full comparisons included every physical slot. These controls establish behaviour under injected conditions only.

**Recovery.** A stop during CSV export exposed an extra temporary directory in the catalogue. The corrected writer replaces pending tables within the revision and records completion last. Interruptions after CMI_C01, CSV export and catalogue persistence each recovered with 96 field writes, zero on replay and all 28,551 files identical to the clean build. All 32 tests passed. The [results and limits](runs/2026-12-30-prepared.md#results) include the full verification read on open.

**Next decision after PREPARED.** Discuss M02 PUBLISH separately. Its distinguishing case needs two disposable generations. An interrupted or invalid candidate must leave the previous generation readable. Readers should see one verified set of groups, catalogue, decisions and completion evidence through the switch. Production release, remote coordination, hourly precedence, time regularisation and M03 queries remain outside PREPARED.

### Earlier PREPARED checkout instructions

Use the single `goesdatabuilder-native` checkout. Check [AGENTS.md](../../AGENTS.md), branch, HEAD and local changes. Read the [research commandments](../research-commandments.md), [engineering principles](../engineering.md), [framework](GOES-refactor-framework.md), [protocol](REAL-DATA.md) and [acceptance template](acceptance.csv). The [GROUP environment](runs/2026-12-29-group.md#commands-and-settings) defines the existing interpreter and cache. Verify source bytes before running the [PREPARED comparisons](runs/2026-12-30-prepared.md#commands). Keep all full scenes and scratch destinations outside Git.

## Previous handoff · M02 RESUME and collection design review

**Revision.** The RESUME commit on `refactor/native-goes-zarr` follows the full-disk catalogue milestone `6e5d890fac6fa67f10bf49ba6499d401a7d2a902`. It includes the [audit](../../tests/verify_time_series.py), [restart trials](../../tests/verify_resume.py), run records and collection design review. The [run digest](runs/2026-12-30-resume.md#revision-and-inputs) identifies the code tested before commit. The next implementation remains a proposal for discussion.

Use [build_native_collection](../storage.md#resume-a-native-collection) for a bounded, unpublished local candidate. Consult the [run evidence](runs/2026-12-30-resume.md), [cumulative ledger](runs/2026-12-30-resume.csv) and [acceptance protocol](REAL-DATA.md#whole-timestep-recovery). All six [pinned revisions](goes16-point-checks.csv) retain their original GROUP locations.

**Recovery unit.** An interrupted timestep is rebuilt in full. A verified complete timestep is read for verification and skipped for writes. The preallocated time axis is never evidence of completion. A changed source or inconsistent prior commitment stops the build. The [full-disk rule](GOES-refactor-framework.md#prepared-timesteps) remains separate. Keep recorded C01–C06 even with zero support. Daylight fraction never filters observations.

Both process interruptions targeted G16-20240628-18 in slot 1 of the four-scan group. One stopped after CMI_C01 and the other after catalogue persistence. Each fresh-process restart reversed discovery order, retained three earlier completions and wrote exactly 96 fields. Both completed replays wrote zero fields.

**RESUME passed** with exact matches across all 28,550 files in each recovered directory. The independent audit verified all 5,648,596,992 signed codes against the six originals. All 28 tests passed. Damage to either a completed catalogue or a completed science chunk blocked pending writes. The [ledger](runs/2026-12-30-resume.csv) now has 12 passes and 14 open cases. The candidates remain unpublished.

### Review findings

The seven offline evidence checksums and [RESUME code and test digest](runs/2026-12-30-resume.md#revision-and-inputs) matched. Rechecking the six cached originals and planning in reverse order reproduced groups of 1, 1 and 4 scans. The review exercised the [time control](REAL-DATA.md#observation-time-and-sampling). The test results above come from the earlier run. No acceptance status changed.

| Current path | What the next check must distinguish |
|---|---|
| [`build_native_collection`](../../goesdatabuilder/zarr_store/build_time_series.py) writes every planned revision. [`full_disk_selection`](../../goesdatabuilder/observation_catalog.py) reports decisions independently. [The recovery audit](../../tests/verify_time_series.py) expects all six. | All six originals are eligible. A writer ignoring selection would also return six. Force an exclusion in a separate controlled trial and check the surviving times and addresses. PREPARED. |
| The writer preallocates the time axis and persists catalogue rows before a completion record. | Both an interrupted slot and a complete dark recording can appear to have no usable values. Only verified slots may reach readers. RESUME and PUBLISH. |
| [The catalogue period query](../observation_catalog.md#times-and-queries) selects by coverage start. The native plan uses observation time. | A query from 18:04 to 18:06 UTC includes G16-20240628-18 by observation time only. Keep these conventions explicit. SERIES. |

### Earlier PREPARED proposal · superseded

**Proposed M02 PREPARED only.** Demonstrate a disposable, recoverable local Zarr dataset whose time axes contain exactly the admitted revisions. Keep it unpublished. Follow the [acceptance protocol](REAL-DATA.md#prepared-timestep-checks) and retain RESUME as a regression.

**Decision for the researcher.** I recommend selecting before allocation so a plain `xr.open_zarr` on each prepared group exposes only eligible scans. Keep the originals, full inventory and decision reasons. Build that generation directly with the existing writer. This avoids maintaining two Zarr copies, at the cost of measuring support before writing when trusted evidence is unavailable. An index over all preserved slots would save that initial pass but require a selection-aware reader. Opening such a group directly would also expose excluded times.

1. Freeze the full inventory. Reload the measured, revision-keyed catalogue, call the existing selector and keep one decision with its reason per revision. Keep explicit gaps and duplicate labels in the inventory. Proposed behaviour for unresolved evidence is to stop this candidate and report it for inspection.
2. Assign group slots from the selected revisions in observation-time order. Bind the selection and its evidence to the build across restarts. Reuse the existing planner, field writes, in-write counts and whole-slot recovery. Check the input decisions against the written catalogue. A changed selection or source must not silently resume an old build.
3. Extend the independent audit to reconcile the reopened candidate with the full decision record and originals. Compare the exact selected set, inverse bindings, ordered times and bounds, 32 fields, masks, quality, counts and completion. Repeat the xarray time queries, the [controlled exclusion](REAL-DATA.md#distinguishing-trial-for-prepared) and both interruption points. Record results in a new run and ledger.

**Then M02 PUBLISH.** Test the reader transition separately with two disposable generations. An interrupted or failed candidate must leave the previous generation readable. A successful switch must expose one verified generation consistently, including catalogue and selection. Production release and remote coordination remain open.

**Then M03.** Start with an xarray time interval spanning compatible full disks, then a point series across grids and a geographic box with a membership mask. Check time gaps, changing definitions and bytes read. No resampling is needed for those requests. Before archive-scale work, review incremental extension of the frozen inventory and measure both time-window reads and ingestion costs. Hourly precedence, chunking, sharding and interpolation policy remain undecided.

### Earlier checkout instructions

Use the single `goesdatabuilder-native` checkout on `refactor/native-goes-zarr`. The original directory was retired. The mathematical framework, research guidance, evidence and code live together here. Check the live branch, HEAD and local changes before relying on the snapshot below.

```bash
git status --short --branch
git rev-parse HEAD
git log -3 --oneline
(cd goesdatabuilder-docs/refactor/evidence && sha256sum -c SHA256SUMS)
```

Read [AGENTS.md](../../AGENTS.md), the [research commandments](../research-commandments.md), [engineering principles](../engineering.md), [framework and accepted decisions](GOES-refactor-framework.md#accepted-decisions--29-december-2026), [real-data protocol](REAL-DATA.md) and [acceptance template](acceptance.csv). Use the [GROUP commands](runs/2026-12-29-group.md#commands-and-settings) for the Python 3.14.2 environment, `M02_CACHE`, `M01_SOURCE` and tests. Full scenes, local catalogues and disposable stores live outside Git. A missing required original blocks the affected claim.

Earlier handoffs and prompts below document past decisions. For current work use the scope above and the researcher's live request.

## Previous handoff · Full-disk catalogue selection

The full-disk catalogue now measures all 16 CMI/DQF pairs and estimates daylight. The [run record](runs/2026-12-30-full-disk.md) identifies the uncommitted changes on `refactor/native-goes-zarr` from `7f0f1191936c5a849a894d3777cf30b426643663`. See the [example](../storage.md#measure-full-disk-support-and-daylight), [decision rule](GOES-refactor-framework.md#prepared-timesteps) and [current run ledger](runs/2026-12-30-full-disk.csv). No staging, dependency changes or production publication took place. Earlier run snapshots are unchanged.

**The researcher's 30 December clarification supersedes the earlier all-band positive-count rule.** Work on full ABI-L2-MCMIPF images. Require the 32 matched fields and measured counts for every band. Retain C01–C06 even with zero recorded pairs. Require at least one jointly observed pair for each of C07–C16. Daylight fraction uses the source observation time and Earth-viewing centres. It never gates a scan. The Toronto address and row 681 controls test navigation and missingness only.

| Check | Result and limit |
|---|---|
| Full-disk evidence | The [six verified revisions](goes16-point-checks.csv) were eligible before and after CSV reload. All [96 band counts](runs/2026-12-30-full-disk-counts.csv) matched direct NetCDF4. All [six daylight comparisons](runs/2026-12-30-illumination.csv) matched the Earth counts exactly. The largest absolute difference in fraction was below 0.000018. |
| Controlled changes | On a private copy, setting C01–C06 entirely to fill preserved eligibility under the changed revision. A separate CSV trial with zero joint support on C07 was excluded. Missing evidence remained unresolved. None of the six originals had a whole unsupported band. The [legacy catalogue examples](REAL-DATA.md#legacy-csv-observations) still need original-file verification. |
| Source ownership | Catalogue, planner and native writer now share revision checks and native inspection. The [read audit](runs/2026-12-30-full-disk.md#read-audit) found a single pass through each science field during measurement and none during ordinary catalogue inspection or planning. The GROUP plan digest is unchanged. A point read on the second concatenated scan now uses that scan's ID and filename. The run records the earlier identity and time-diagnostic failures. |
| Regression suite | The [final run](runs/2026-12-30-full-disk.md#verification) passed all 27 tests without skips. The fresh-process single-scan check again matched all 941,432,832 signed codes. |
| Remaining acceptance | 11 prior passes and 15 open cases. PREPARED remains unrun end to end. The selection report cannot prove a stored timestep complete. RESUME and PUBLISH remain open. |

### Next step proposed after catalogue selection

1. **RESUME** is the first unfinished storage behaviour. Use the six verified originals and disposable destinations. The recommendation is to rebuild only an interrupted slot in full and never rewrite a verified complete slot. Confirm the recovery unit before adopting it. Require the same source digest, group, slot, time, bounds, 32 fields, definitions and catalogue binding. Reopen in a new process after interruption between fields and again after catalogue persistence. Reverse discovery order and compare against a clean generation.
2. **PREPARED and PUBLISH** require independent comparison of every selected field and its flags, masks, counts and addresses. A complete all-fill reflective field and an interrupted write must remain distinguishable. Keep the previous generation readable on failure. Defer production release, hourly precedence and chunk or sharding decisions to their own checks.

## Previous handoff · M02 GROUP

The following 29 December discussion prompt and its positive-count rule are historical. Use the current handoff above for today's scope.

### What had passed

| Revision | Verified behaviour | Limit |
|---|---|---|
| `09c3792` · [M01](runs/2026-12-29-m01.md) | One daylight native Zarr round trip. All 941,432,832 signed codes matched. The Toronto C13 reading at (638, 2545) is 2861 with DQF 0. | BASE-03 reproduced a legacy interruption leaving time and C13 one entry ahead of three other fields. Recovery remains open. |
| `09c3792` · [CATALOG](runs/2026-12-29-catalog.md) | Six verified originals round-tripped through CSV with 6 observations, 96 band rows and 6 keyed quality rows. | [Current catalogue columns](../observation_catalog.md#what-a-catalogue-row-can-establish) do not establish domain-specific paired counts. |
| `7d000b0` · [GROUP](runs/2026-12-29-group.md) | [`plan_native`](../storage.md#plan-native-groups) assigned six revisions to two grids and three groups of 1, 1 and 4. Reversal preserved slots. Duplicate bytes shared a slot. Conflicts stopped planning. Both older single-scan stores retained their headers and complete axes. | A plan assigns addresses. It cannot certify completed writes. The older field comparisons covered selected pixels. No multi-source writer or publication has passed. |

**Clean export check · 29 December.** Ran `"$PY" -m unittest discover -v` from a temporary `git archive` export of `7d000b0c1fc6f37e07ff29794bb234351fa1cd35` with the [same six originals and settings](runs/2026-12-29-group.md#commands-and-settings). The import resolved inside the export. All 22 tests passed in 226.175 seconds without skips. The daylight comparison again matched every packed code and stayed within one float32 ULP. The [source-only pair check](REAL-DATA.md#prepared-timestep-checks) is separate from software acceptance.

The [last run ledger](runs/2026-12-29-group.csv) recorded **11 passes and 14 unrun** across 25 cases. The [current template](acceptance.csv) adds **PREPARED** as a separate unrun case. Across the 26 cases, 11 have earlier evidence and 15 remain unrun. Keep the earlier snapshots intact. For the next run copy the current template and carry forward unchanged results by `case_id` with their evidence. PREPARED covers a timestep with 16 band pairs. PAIR-01 covers a derived two-band difference.

### What changed after GROUP

Every prepared timestep must have 16 matched CMI and DQF pairs on the requested domain. The catalogue must supply the evidence for admission. The reopened Zarr must agree with the selected revisions, grid, time and all 32 fields. Preserve original observations, missing values, flags and exclusion reasons independently. A failed write stays incomplete.

Start with the [daylight control](REAL-DATA.md#prepared-timestep-checks). Row 681 has 16 pairs at column 4501 and 15 at 4502. Both cells belong to the same revision. The [legacy CSV examples](REAL-DATA.md#legacy-csv-observations) show why field presence, reported means and row counts cannot decide this question.

### Recommended next discussion

1. **Review the existing paths for parsimony.** Trace one actual scan through discovery, inspection, selection, planning, writing and reading. Use the [caller review](GOES-refactor-framework.md#parsimony-in-the-current-checkout) for both legacy and new code. Identify which functions or classes to keep, share, simplify or retire. Name the failure and regression test before proposing a new abstraction.
2. **Propose the smallest catalogue change for PREPARED.** Specify how to bind measured joint counts to revision, band, grid, domain and rule, how to round-trip them through CSV and how to record unknown or excluded cases. Keep discovery cheap and avoid repeated full-scene reads. The representation and the first prepared output domain still need agreement. A catalogue-only test cannot close PREPARED.
3. **Resolve recovery before implementing RESUME.** The first unfinished native write case is RESUME. Rebuilding the whole interrupted slot is the current recommendation. Reusing independently verified fields is an alternative. The researcher has yet to choose. Either way, replay must rewrite zero completed slots.
4. **Then verify PUBLISH and PREPARED together.** Use disposable generations, interrupt after a field and after catalogue persistence, reverse discovery order, reopen independently and retain the previous generation on failure. Keep publication to production, hourly precedence, stricter DQF filters and changes to interpolation policy outside this decision.

### Suggested new chat prompt

> Read AGENTS.md and the current handoff in goesdatabuilder-docs/refactor/PLAN.md. Check the actual branch, HEAD and local changes. Review and discuss only. Trace G16-20240628-18 at row 681, columns 4501 and 4502 from catalogue evidence to the intended prepared Zarr. Apply the 16-pair rule and distinguish native preservation, prepared eligibility and verified completion. Challenge both legacy and new classes and functions. Show what to reuse, simplify or remove, the smallest adequate change, tests and remaining researcher decisions. Compare whole-slot recovery with verified partial reuse. Leave files, jobs, data and Git history unchanged until implementation is delegated.

## Previous handoff · M02 CATALOG

**CATALOG passed for the six GOES-16 originals.** The [run record](runs/2026-12-29-catalog.md) contains the observation IDs, source checks, settings, implementation digest, commands, failures and limits. The [cumulative ledger](runs/2026-12-29-catalog.csv) contains ten passing cases and 15 unrun. The nine earlier entries retain their M01 evidence. See the [catalogue guide](../observation_catalog.md) for a working example.

| Topic | Current evidence |
|---|---|
| Repository | `goesdatabuilder-native` is the only checkout. Branch `refactor/native-goes-zarr` starts at `a0022737df95203100331c26f4865531cc52710f`. The original directory was removed after all paths, branches, history, unstaged work, and research records were accounted for. The local `version2` branch remains. New files are untracked. |
| Verification | All 16 tests passed with Python 3.14.2. Independent source inspection, CSV export, rediscovery and reload matched 6 observation rows, 96 band rows and 6 quality rows. The M01 full-disk comparison also passed. |
| Evidence and compatibility | Use `hash_sources=True` to distinguish different bytes with the same declared identity. Legacy quality CSVs have no source key. They remain readable. Rebuild into a fresh directory to obtain keyed metrics. Header checks prevent a mixed-schema append. Interrupted writes remain a risk. |
| Decisions | The [mathematical framework](GOES-refactor-framework.md) includes [accepted decisions](GOES-refactor-framework.md#accepted-decisions--29-december-2026). No scientific filter, automatic conflict resolution, or production cutover was introduced. |

**M02 GROUP was the next case at this point.** Check the older instrument wording and the missing units on `x_image_bounds` and `y_image_bounds` in the 2017 and 2018 originals against the declared radian axes before enabling native writes for those scans. Test two grids, three strict storage groups, stable revision-to-slot assignments, repeated locations, conflicting evidence and gaps. RESUME and PUBLISH follow separately.

## Previous handoff · Baseline and M01

**M01 passed for G16-20240628-18.** The [run record](runs/2026-12-29-m01.md) gives the source IDs, revision and change digest, settings, commands, numerical comparisons, injected failures and limitations. The [run ledger](runs/2026-12-29-m01.csv) has nine passing cases and 16 unrun. The [current template](acceptance.csv) includes the later PREPARED case. The [native example](../storage.md#one-native-scan) uses a separate local destination.

| Topic | Current evidence |
|---|---|
| Checkout | Uncommitted changes on `refactor/native-goes-zarr` from `a0022737df95203100331c26f4865531cc52710f`. At the time of M01, the original `version2` checkout and its handoff files were preserved. Include the untracked modules, tests and handoff records when reviewing the diff. |
| Software | All 10 tests passed with the verified original on Python 3.14.2. A fresh process compared 32 fields, all 941,432,832 signed codes, flags, masks, metadata and axes. CMI error stayed within one source ULP. The Toronto point selected (638,2545), C13 2861 with DQF 0. The older signed controls were checked from archived extracts. |
| Legacy risk | The bounded geographic comparison passed. BASE-03 reproduced unequal array lengths after an interrupted append. No recovery fix or production publication was attempted. An injected native failure left no destination. |
| Decisions | See the [researcher’s accepted choices and remaining decisions](GOES-refactor-framework.md#accepted-decisions--29-december-2026). No multi-source eligibility decision, interpolation policy change or production cutover follows from M01. |

**M02 CATALOG was the next case at this point.** The task was to verify all six originals, compare standalone and open-source inspection by revision, then export, rediscover and reload the catalogue. Preserve observations when optional metrics are missing and isolate a broken reference. Existing CSV exports lack a stable quality key. Resolve migration before writing to any existing catalogue. Continue with GROUP, RESUME and PUBLISH in separate disposable outputs.

## Original review handoff · 29 December 2026

**Historical starting point.** The initial task was to follow a real observation from its source to the existing geographic output. The first implementation candidate was a native round trip for one scan.

| What is known | Record |
|---|---|
| GOESDataBuilder baseline | [main at a002273](https://github.com/mickyals/goesdatabuilder/tree/a0022737df95203100331c26f4865531cc52710f) with [simplify](https://github.com/mickyals/goesdatabuilder/tree/db789f758547af4deac8d0f2d8604e9c16996dd5) and [testing](https://github.com/mickyals/goesdatabuilder/tree/eb8deb732c4275aa5555f2529cdad635651078f3) as comparison branches. Check the working tree before porting anything. |
| Data | Real GOES-16 ABI-L2-MCMIPF observations from the [University of Toronto THREDDS catalogue](https://redoak.cs.toronto.edu/thredds/catalog/datasets/GOES/catalog.html). See [source checks](REAL-DATA.md). Six sources were independently verified across two grids and three storage groups. See [full-file checks](evidence/netcdf-audit.csv). |
| Software | The original review started with 25 unrun cases. See the [earliest run copy](runs/2026-12-29-m01.csv) for their definitions. The source audit and arithmetic checks establish independent expectations. No native conversion, recovery, package test suite or benchmark has passed on their strength. |
| First open decision | Confirm which source metadata must round-trip, whether point selection follows the proposed rule and who may change the derived quality policy. See the [decision table](GOES-refactor-framework.md#11-what-requires-a-decision). |

## Original review prompt · historical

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
| M02 · Six scans | Plan compatible groups and slots. Check prepared eligibility and tie publication to committed data and catalogue records. | CATALOG, GROUP, PREPARED, RESUME and PUBLISH. Reverse discovery order after a failure. Replay must rewrite zero completed fields. |
| M03 · Queries | Select time intervals within compatible groups. Retrieve a series and geographic box across both grids. | SERIES, BOX, DOMAIN and READS. Check time, identity, values, centres, inclusion masks and transferred bytes. |
| M03.5 · Consolidation | Retire duplicate paths and make representation invariants explicit. | Preserve historical reads, source fidelity, recovery, verification and selection. Check optional geometry independently. |
| M04 · Throughput | Researcher to run the matched [July comparison](native-handoff.md#compare-compression-and-throughput-on-the-july-week) in fresh destinations. | RATE and DRIFT over 176 expected hours, including day and night. Compare the first and last 24 hours. |
| M05 · Derived work | Apply the approved explicit bounded interpolation and categorical quality policy to both input formats. | DQF-01, DQF-02, GRID-01, EQUIV-01, STAT-01 and PAIR-01. Hold the choice of contributors fixed when claiming equivalence. |

**Compatibility and rollback.** Keep historical geographic stores readable through xarray. Reproduce their old configuration and writer at `e803ccf`. Use a separate native destination. Verify the previous generation remains readable after a failed pilot. Publish to production only after approval. If a candidate breaks equivalence, leave it unpublished, return readers to the last accepted generation and retain the failing evidence.

## Records and authority

The [root instructions](../../AGENTS.md) define the interaction. The [framework](GOES-refactor-framework.md) distinguishes proposed guarantees from accepted decisions. Keep accepted decisions in the existing project design record if present. Otherwise add a dated decision in the framework's decision section with the issue, alternatives, choice, consequences, owner and enforcing case. A proposal stays open until accepted.

This plan owns the current handoff. Update it after delegated work with the most recent evidence path, tested revision, unresolved findings and first unfinished behaviour. Keep prior history. Copy the ledger for a run and record results there. Keep large logs, full scenes, stores and private settings outside Git.

## Original M01 implementation prompt · completed

> Implement M01 only after the baseline and choices governing M01 are settled. Work in an isolated worktree from the agreed base on refactor/native-goes-zarr. Start with G16-20240628-18 and a wrong-index control that fails for the intended reason. Use the complete verified NetCDF, a disposable local destination and the existing geographic reader. Follow the M01 checks and real-data protocol. Report the revision, diff, commands, verified behaviour, limitations and next open case. Leave staging, committing and pushing to me.
