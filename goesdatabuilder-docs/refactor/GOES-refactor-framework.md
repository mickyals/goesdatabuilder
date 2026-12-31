# GOESDataBuilder · A framework for the refactor

**29–30 December 2026 · Design and repository review · GOES-16 ABI-L2-MCMIPF**

## 1. From separate scans to a dataset through time

**The goal is to turn many discrete GOES files into a time-indexed dataset for analysis and machine learning.** Store the full disks once in their original observation geometry. Expose geographic operations through xarray. Transform only when requested. A single scan tests preservation. The research use case spans many scans.

The [researcher's decision](#collection-through-time) defines the direction. The [handoff](PLAN.md#current-handoff) records what works today. The reader, native selector and optional resampler should operate on the same observation. Conversion and geographic selection must work without constructing interpolation weights. A requested derivation should accept either the original NetCDF or the equivalent native Zarr data.

| Public request | Observable answer | Guarantee |
|---|---|---|
| Build and open a time interval | Cloud and Moisture Imagery (CMI) and Data Quality Flags (DQF) on `(time, y, x)` within each compatible group | Recover each revision, observation time, bounds, native codes, masks and meanings. Preserve irregular sampling. |
| Find a point or region through time | Native pixels, actual centres, source addresses and region membership | Resolve the request on each distinct grid. Keep original missingness and flags. |
| Sample at new coordinates | A derived field with target coordinates, method and provenance | Reproduce the contributors and quality policy. Saving another grid is optional. |

### Where the work starts

[Main at a002273](https://github.com/mickyals/goesdatabuilder/tree/a0022737df95203100331c26f4865531cc52710f) is the comparison baseline. [Simplify at db789f7](https://github.com/mickyals/goesdatabuilder/tree/db789f758547af4deac8d0f2d8604e9c16996dd5) was four commits ahead. [Testing at eb8deb7](https://github.com/mickyals/goesdatabuilder/tree/eb8deb732c4275aa5555f2529cdad635651078f3) was seven ahead and nine behind main. Compare the actual working branch before adopting a change. No branch merge is implied.

### The first decision

Keep the existing regridded reader working. Introduce an explicit native output into a separate destination. Treat any corrected derived quality policy as a separately identified product change. This allows a native pilot without rewriting the historical archive.

**Evidence boundary.** Real GOES-16 observations from the [University of Toronto THREDDS catalogue](https://redoak.cs.toronto.edu/thredds/catalog/datasets/GOES/catalog.html) supply the numerical checks. The source audit is separate from software acceptance. The original audit ran no pipeline, benchmark or production build. The [M01 run record](runs/2026-12-29-m01.md) documents the subsequent software checks.

## 2. Give each observation an address

**The smallest observation is one field value at one native pixel in one scan revision.** That is one row in a table of individual readings. Pivot the fields into columns and the row key becomes (s, i, j). Both views address the same cells. The arrays can stay in their original layout.

Let s identify a source revision, f a named field and (i, j) its zero-based row and column. Let G(s) identify the native grid and E(s, f) the field definition, including its packing rules. The observation domain Ω contains the addresses represented in the source. V(s, f) is the field’s value space. D describes the dataset.

`D = (C, R, K, M)     a = (s, f, i, j) ∈ Ω     x(a) ∈ V(s, f)`

| Part of D | GOES interpretation | Consequence for the library |
|---|---|---|
| C · Collections | Scans, revisions, fields, grids and indices | A filename or a time slot can change without changing the observation. |
| R · Relations | The scan uses a grid. The CMI field has an associated DQF field. | Preserve each reference and its target. |
| K · Constraints | Every committed address resolves to the intended source once. | Detect duplicates, conflicting revisions and partial writes. |
| M · Meaning | Units, projection, scan angles, encoding, time convention and flag vocabulary | A matching integer or shape alone proves very little. |

### Three independent comparisons

1. **Same source?** Compare the declared observation ID and revision with platform, product, sector, interval and source evidence. Use a content digest when available. A conflicting revision at the same time requires a decision before writing.
2. **Same grid?** Compare decoded x and y axes in order, their units, axis roles and projection parameters including ellipsoid, height, sweep and origin. This controls address reuse.
3. **Same field definition?** Compare dtype and signedness, fill, scale, offset, valid range, units, cell methods and flag definitions. This controls which arrays may share static metadata.

Grouping the six reference files by grid and field definitions yields **two grids and three storage groups**. The 2018 and 2024 scenes share geometry. Their DQF definitions cover codes 0–3 and 0–4 respectively. A point lookup can reuse its indices while the writer keeps their encodings separate.

## 3. Test storage and navigation independently

**Two readers can agree on the same wrong answer.** Check stored codes without navigation. Then check navigation against an independently established address.

Map source revision s to group g and slot k through B. Keep the inverse. The packed NetCDF code N and Zarr code Z must match for every field and pixel.

`B(s) = (g, k)     ⇒     Z[g, f, k, i, j] = N[s, f, i, j]`

Compare masks, flags, coordinates and metadata separately. Require decoded values within one unit in the last place (ULP) of the decoded source type. Preserve the declared missing marker separately from the storage fill value. This covers the declared science data and metadata. Byte reconstruction of the original NetCDF container requires keeping that file.

### Resolve the query before reading the value

Let p be the requested latitude and longitude. Let L(G, p) return the native address selected on grid G, or an explicit out-of-domain result. The requested location, actual pixel centre and stored indices are distinct values. A point lookup reads x(s, f, i, j) at (i, j) = L(G(s), p).

| Same 2017 scan and query | Row, column | Actual longitude | C13 | DQF |
|---|---|---|---|---|
| Resolve on the 2017 grid | 641, 3094 | 79.38979° W | 273.092 K | 0 |
| Reuse the 2024 address | 638, 2545 | 93.87467° W | 259.488 K | 0 |

The request is 43.65° N, 79.38° W in Toronto, Ontario, Canada. Both grids are 5,424 × 5,424. The projection origins are 89.5° W and 75° W respectively. The flag describes the retrieved pixel. Checking its location exposes the error.

**Accepted selection rule.** Confirm visibility and coverage before snapping. Project to native scan coordinates and choose the nearest centre on each axis, respecting descending y. Report an exact tie as ambiguous. Keep the selected quality flag even when another pixel looks better. The two-step check also catches swapped row and column indices.

### When the output has a new address

A target pixel u can have several native contributors r. For a linear interpolator with valid inputs and weights w summing to one, the estimate and its quality have different rules. Let S(u) contain the contributing source addresses under the chosen policy.

`CMI'(u) = Σ w[r] CMI(r)      DQF'(u) = policy({(r, DQF(r), w[r]) | r ∈ S(u)})`

The sum runs over S(u). Keep the target grid and method with the result so the correspondence can be reproduced.

## 4. A quality flag is a category

**The main branch’s flag rule can assign a category that no contributing pixel had.** This is the first regression test I would write for the derived product.

On main, [the DQF classifier](https://github.com/mickyals/goesdatabuilder/blob/a0022737df95203100331c26f4865531cc52710f/goesdatabuilder/regrid/geostationary.py#L932-L987) uses proximity to an integer as evidence of uniform source quality. The [flag definitions](https://github.com/mickyals/goesdatabuilder/blob/a0022737df95203100331c26f4865531cc52710f/goesdatabuilder/data/goes/multicloudconstants.py#L120-L145) reserve derived code 5 for mixed quality. In the 2024 daylight scan, read C01 at (402, 2151), (401, 2152) and (401, 2151), in that order. Apply these controlled weights to their recorded flags.

`w = (1/4, 1/4, 1/2)     d = (0, 0, 2)     w · d = 1`

| Source codes | Weighted value | Integer rule | Declared mixed-quality rule |
|---|---|---|---|
| 0, 0, 0 | 0 | 0 | 0 · unanimous |
| 0, 0, 2 | 1 | 1 | 5 · mixed |
| 2, 0, 0 | 0.5 | 5 | 5 · mixed |

**Real control.** The packed C01 readings are 2653, 3130 and 3239. The flags are 0, 0 and 2. Replace the last pixel with (402, 2152) and all three flags become 0. The test fixes the weights to isolate classification. It makes no claim about a production triangulation or frequency.

In the last row, the same three flags are reordered under fixed weights. In a separate arithmetic check, four of 24 mixed triples over 0, 1 and 2 yield integer weighted means. Arithmetic alone cannot pass the pipeline check.

### Review both branches before porting

Main [dispatches CMI and DQF separately](https://github.com/mickyals/goesdatabuilder/blob/a0022737df95203100331c26f4865531cc52710f/goesdatabuilder/pipelines/goesmulticloudpipeline.py#L429-L446). The [simplify loop](https://github.com/mickyals/goesdatabuilder/blob/db789f758547af4deac8d0f2d8604e9c16996dd5/goesdatabuilder/pipelines/goesmulticloudpipeline.py#L396-L417) sends both through [the continuous method](https://github.com/mickyals/goesdatabuilder/blob/db789f758547af4deac8d0f2d8604e9c16996dd5/goesdatabuilder/regrid/geostationary.py#L780-L811). Test the dispatcher and the categorical rule independently.

**Recommendation.** Native output copies the original codes and their vocabulary. For a revised derived product, compare the contributing categories themselves. Define contributor support, missing values, direct hits and out-of-domain precedence explicitly. Preserve historical reads and record the policy version on new outputs. A scientific decision is required before changing published semantics.

## 5. What to keep and where to intervene

**Start with the required behaviour and its callers.** The links below describe the baseline at `a002273`. The suggested changes are candidates for review. Retaining a behaviour leaves its implementation open to consolidation or removal.

| Component | Source observation | Smallest change to evaluate |
|---|---|---|
| [Observation](https://github.com/mickyals/goesdatabuilder/blob/a0022737df95203100331c26f4865531cc52710f/goesdatabuilder/data/goes/multicloud.py#L135-L152) | Indexing builds a subset. The lazy [open path](https://github.com/mickyals/goesdatabuilder/blob/a0022737df95203100331c26f4865531cc52710f/goesdatabuilder/data/goes/multicloud.py#L308-L334) calls open_mfdataset over that object’s files. | Keep the public collection. Give native ingestion an explicit one-file open and close boundary. Count actual opens. |
| [Catalogue](https://github.com/mickyals/goesdatabuilder/blob/a0022737df95203100331c26f4865531cc52710f/goesdatabuilder/data/goes/multicloudcatalog.py#L111-L144) | scan_file opens the source and extracts several tables. | Share metadata extraction from an open dataset. Keep path-based scanning for inventory. |
| [Orchestration](https://github.com/mickyals/goesdatabuilder/blob/a0022737df95203100331c26f4865531cc52710f/goesdatabuilder/pipelines/goesmulticloudpipeline.py#L308-L375) | Both setup and store creation depend on a regridder. | Select the product before initialisation. The native path never constructs weights or a geographic mesh. |
| [Geometry](https://github.com/mickyals/goesdatabuilder/blob/a0022737df95203100331c26f4865531cc52710f/goesdatabuilder/regrid/geostationary.py#L860-L870) | For xarray inputs, equal shape short-circuits CMI and [DQF](https://github.com/mickyals/goesdatabuilder/blob/a0022737df95203100331c26f4865531cc52710f/goesdatabuilder/regrid/geostationary.py#L1076-L1087). [Cache checks](https://github.com/mickyals/goesdatabuilder/blob/a0022737df95203100331c26f4865531cc52710f/goesdatabuilder/regrid/geostationary.py#L710-L737) compare target sizes. | Require positive evidence of grid identity. Bind reusable weights to source, target and method. Reject unverified reuse. |
| [GOES store](https://github.com/mickyals/goesdatabuilder/blob/a0022737df95203100331c26f4865531cc52710f/goesdatabuilder/store/datasets/goesmulticloudzarr.py#L344-L423) | Geographic arrays use time, lat and lon. | Retain this layout for existing users. Give native arrays time, y and x with field-specific metadata. |
| [Storage primitives](https://github.com/mickyals/goesdatabuilder/blob/a0022737df95203100331c26f4865531cc52710f/goesdatabuilder/store/zarrstore.py#L620-L644) | The general store already supports a selected write. | Use that operation with a planned slot. Verify the active backend before changing the storage abstraction. |

### A contract for each operation

`O = (preconditions, computation, guarantees, output schema rule)`

A point selector needs a geolocated grid and a query. It resolves a native address or reports why none exists. Its result carries the source key, indices and coordinates. The same selector can follow either reader if both supply the required geometry. A reader returning only an array of temperatures cannot meet this contract.

### What the other branches offer

Port relevant [reader lifetime tests](https://github.com/mickyals/goesdatabuilder/blob/eb8deb732c4275aa5555f2529cdad635651078f3/goesdatabuilder_tests/data/goes/test_multicloud.py#L381-L408) and [selection-write tests](https://github.com/mickyals/goesdatabuilder/blob/eb8deb732c4275aa5555f2529cdad635651078f3/goesdatabuilder_tests/store/test_zarrstore.py#L1031-L1055) after checking signatures. The [pipeline test file](https://github.com/mickyals/goesdatabuilder/blob/eb8deb732c4275aa5555f2529cdad635651078f3/goesdatabuilder_tests/pipelines/test_goesmulticloudpipeline.py) on testing has zero lines. Build the interruption check explicitly. The visible [main workflow](https://github.com/mickyals/goesdatabuilder/blob/a0022737df95203100331c26f4865531cc52710f/.github/workflows/pre-commit.yml) invokes pre-commit. Its presence supplies no end-to-end evidence.

## 6. Specify a request before choosing an operator

**“Give me C13 at this location” can refer to a measured native pixel or an interpolated value.** An API can make the distinction visible with one product choice and a documented selection rule.

Write the question as P = (Q, E, F, K, μ). This describes what the user expects, including cases that need no statistical learning.

| Part | Example for a point series over the six scans |
|---|---|
| Q · Requested answers | One result per requested source revision, field and location. Retain observation time. |
| E · Evidence | The eligible scan revision, its native grid, CMI, matching DQF and definitions. |
| F · Quantity | The decoded native C13 value at the selected pixel centre. An interpolated point is a different request. |
| K · Constraints | Resolve each grid independently. Return the actual centre. Distinguish missing measurement, absent source and outside coverage. |
| μ · Population | Return the requested records. For a summary, declare which records count and how time or area is weighted. |

### Use the same question to compare paths

Let q be the point request, N the source and Z the converted dataset. Read the original source and the converted group independently. After resolving the slot back to the source, the answers must agree on identity, coordinates, validity, quality and units, with the declared numerical tolerance.

`q_N(s, p, f) ≃ q_Z(B(s), p, f)`

For the 28 June 2024 daylight case, the source time is 18:05:06.934811 UTC. At row 638, column 2545 the C13 packed code is 2861, the temperature rounds to 265.438 K and the quality code is 0. A swap of the indices returns 288.237 K with the same quality code. Reject it.

**A box has a different answer domain.** A native rectangular read can contain extra pixels. Return an inclusion mask for centres inside the requested geographic bounds. The reference box contains 23 centres in the 2017 grid and 15 in the other grid. The source data remain unchanged.

**Composition check.** Cropping before interpolation can change a value near the boundary if a required source vertex is discarded. Compare a cropped full result with a result computed from a subset that retains every contributor. A faster read is equivalent only if the contributor set and weights survive.

### Prepared timesteps

**A default build requires all 16 matched CMI and DQF pairs on the native full disk.** On 30 December the researcher clarified the 29 December decision. Keep C01–C06 even when an entire reflective band has no observed pairs. The full array, declared fill codes, masks and flags are part of the record. The other ten bands retain the positive support requirement. This decision leaves the geographic reader unchanged.

**31 December 2026 · Researcher decision.** The researcher can independently select build bands S and retrieval bands R. Default S is all 16 and default R is S. Require a nonempty R contained in S. For a partial build, record S and the distinct preparation rule `abi-selected-thermal-positive-v1`. Measure only S and assess thermal support only within S. Reopening a subset never recalculates membership. A separately measured complete source catalogue can also answer the subset question.

Let s be a source revision and A its entire ordered native rectangle, including fill around the limb. Let B(s,b) mean that both fields exist and the CMI references its own DQF with the required grid, time, band and flag declarations. Counts must be measured on that same revision for every selected band. Unknown observations, duplicate evidence and missing fields require resolution before applying the numerical test.

```text
P(s,b,A) = {p ∈ A | CMI(s,b,p) is non-fill and DQF(s,b,p) is non-fill and declared}
n(s,b,A) = |P(s,b,A)|
eligible(s,S) ⇔ (∀ b ∈ S, B(s,b) and n(s,b,A) is known)
              and (∀ b ∈ S ∩ {7,…,16}, n(s,b,A) ≥ 1)
```

A zero measurement counts. A measured count of zero is distinct from a missing count. Keep every declared DQF category with its meaning. Different bands can meet the support requirement at different addresses. A derived quantity such as [PAIR-01](#a-test-that-distinguishes-two-execution-orders) must still intersect the supports its calculation requires. Further quality filters or imputation require a scientific decision.

**Daylight fraction** describes illumination independently of the measurements. For the catalogue implementation, E is the subset of centres whose viewing rays meet the source ellipsoid. Evaluate the geometric solar zenith angle Z at the decoded observation time t. Give each centre equal weight.

```text
daylight_fraction(s) = |{p ∈ E : cos Z(p,t) > 0}| / |E|
cos Z = sin(latitude) sin(declination) + cos(latitude) cos(declination) cos(longitude − subsolar_longitude)
```

The terminator is the zero contour. Its orientation and the illuminated side change during the day and across seasons. This is a midpoint estimate without atmospheric refraction or per-line timing. It measures a pixel fraction, independent of cloud, brightness, validity and geographic surface area. Record the method and both counts. No daylight threshold controls admission. See the [measurement and independent check](runs/2026-12-30-full-disk.md#solar-geometry).

| Check | Evidence required | Failure behaviour |
|---|---|---|
| Catalogue | Resolve one revision, one keyed quality record and exactly one result per band for the same grid and full-disk rule. Separate measured counts from reported source statistics. | Missing, ambiguous or stale evidence is unresolved. Recheck the verified original before admission. Keep the reason and affected band. |
| Selection | Retain all six reflective pairs, including recorded fill. Require positive joint counts for C07–C16. | A confirmed zero for an emissive band excludes the timestep from this prepared selection. Keep the native evidence and catalogue entry. |
| Completion | Bind all 32 fields, observation time and bounds, grid, revision and required catalogue rows to one slot. Verify complete writes independently of the pixel values. | An interrupted or inconsistent slot stays incomplete. Repair it against the same plan. Never reclassify a failed write as scientific exclusion. |
| Publication | Independently reopen the candidate, reconcile every selected revision and timestep with the catalogue and check all pairs on the output domain. | Any missing, extra, duplicated, shifted or unverified binding blocks publication. Keep the last accepted generation readable. |

A jointly observed cell proves some support. It cannot prove that every block was written. Conversely, a faithfully stored all-fill band can satisfy native preservation while failing prepared selection. The [real-data protocol](REAL-DATA.md#prepared-timestep-checks) distinguishes these cases. The [catalogue guide](../observation_catalog.md#what-a-catalogue-row-can-establish) describes the evidence columns. The [local recovery protocol](#what-must-survive-a-restart) protects native slots. Prepared output and publication still require separate checks.

## 7. Plan identity before writing

**A partially written scan can look like a real observation.** On main, [metadata is appended first](https://github.com/mickyals/goesdatabuilder/blob/a0022737df95203100331c26f4865531cc52710f/goesdatabuilder/pipelines/goesmulticloudpipeline.py#L417-L475), then each field is appended separately. A failure after CMI and before its DQF can leave different array lengths. [Checkpoint continuation](https://github.com/mickyals/goesdatabuilder/blob/a0022737df95203100331c26f4865531cc52710f/goesdatabuilder/pipelines/goesmulticloudpipeline.py#L786-L800) resumes by position. Test this as a failure scenario. No production corruption is asserted.

The [simplify branch](https://github.com/mickyals/goesdatabuilder/blob/db789f758547af4deac8d0f2d8604e9c16996dd5/goesdatabuilder/pipelines/goesmulticloudpipeline.py#L305-L388) offers selected writes and preallocation. Its [time search](https://github.com/mickyals/goesdatabuilder/blob/db789f758547af4deac8d0f2d8604e9c16996dd5/goesdatabuilder/store/datasets/goesmulticloudzarr.py#L442-L465) reads the time vector. Its [emptiness test](https://github.com/mickyals/goesdatabuilder/blob/db789f758547af4deac8d0f2d8604e9c16996dd5/goesdatabuilder/store/zarrstore.py#L518-L529) can compare a selection with fill values. A legitimate all-fill field and an incomplete write can look identical.

### A minimal protocol for a bounded backfill

1. **Plan.** Freeze the input inventory, field set and product definition. Assign each source revision one compatible group and slot. Retain a reverse mapping and reject collisions before writing.
2. **Write.** Preallocate by group. A single coordinator owns each slot. Use bounded work for independent fields. Store the correct indices, time bounds, masks and required catalogue records.
3. **Complete.** Mark a slot complete only after the required data and metadata are durable and checked. Persist completion separately from scientific values. Do not infer completion from zero, fill or a timestamp.
4. **Publish.** Keep incomplete groups outside the advertised inventory. Publish the complete generation through a verified manifest or equivalent backend mechanism. Keep the old generation readable.

### What must survive a restart?

The future behaviour depends on the frozen plan, source evidence and verified completion records. The next filename in the discovery order is incidental. A reader must be able to distinguish an absent scan, a committed missing value, a valid zero and an unfinished write.

**30 December 2026 · Whole-timestep recovery.** The researcher delegated the recommended whole-slot restart for the bounded native build. Keep preallocated time, geometry and definitions immutable. Keep varying declarations with each slot. Complete each slot only after comparing all its signed fields to its own source, reloading its catalogue and synchronising the local data. A completion record binds source, group, slot, shared layout, science chunks and catalogue. Write the record last by atomic rename.

On a new invocation recheck the plan and all earlier commitments before writing a pending field. A pending slot may contain any prefix of the science data or even its entire catalogue. Rebuild the whole slot, since partial reuse would need its own trustworthy evidence for each field. Damaged completed data or inconsistent shared metadata halt the build. Preserve the evidence for investigation. The [local trial](runs/2026-12-30-resume.md) covers process interruption. Coordinated multi-writer operation, object-store semantics and reader publication remain separate questions.

### Two acceptance laws

`resume(interrupted build) ≃ clean build`

`replay(completed source, same contract) ⇒ 0 field rewrites`

Compare declared content and source bindings, allowing differences in run logs. Interrupt after the first field and after catalogue persistence. Restart in a fresh process with the input listing reversed. A changed revision must fail before any competing write. Concurrent coordinators require a separate ownership protocol.

## 8. Keep the public interface small

Use xarray for research. Each operation receives explicit inputs. The [code map](../migration.md#choose-the-operation) locates the operation and its source file. The [catalogue](../observation_catalog.md) owns tabular evidence. An xarray dataset owns its coordinates, data and open-file lifetime.

### Representation invariants

A representation invariant describes which stored or in-memory states are valid. Require the relevant invariant at the boundary where a representation is created or consumed. Use explicit errors on invalid persistent state, including under optimized Python.

| Representation | Required relationship | Distinguishing control |
|---|---|---|
| Packed scan | Every CMI references its own DQF. Each signed field has the original dtype, dimensions in file order, packing, fill and resolvable coordinate references. | A transposed square disk or C13 linked to DQF_C15. |
| Catalogue | A keyed metric refers to an existing (observation ID, dataset name, digest). An unknown digest can support discovery. A prepared decision needs unambiguous evidence for its exact revision and all requested pairs. | Change a metric key, duplicate a row or remove a measured count. |
| Plan | The image of the nonempty inventory entries equals the set of source digests. Each nonempty group shares one geometry and field definition per variable. The sequence of (time, digest) keys in each group is increasing. | Reverse a real group and repair the inverse indices. The permutation remains invertible but violates temporal order. |
| Physical slot | For every source revision s and B(s) = (g,k), groups[g][k] = s. The inverse holds for every physical slot. No write may broadcast, cast, transpose or use a negative slot. | Change a single inverse entry or write slot −1. |
| Completion | Each receipt binds the source, address, layout, all physical chunks and the revision's three committed catalogue tables. An interrupted write with no receipt is pending. | Remove an all-zero chunk or interrupt after a measurement and before its flag. |
| Prepared view | Decisions cover exactly the completed inventory. One ordered index per group selects the same revisions in all arrays and coordinates. | Excluding one middle observation changes prepared positions and leaves physical addresses intact. |
| Published view | A single pointer names one verified index. All lookups, including delayed reads, use its pinned generation. Within an orbital view each time carries its own original identity, bounds, platform and definition reference. | The 2018 and 2024 sources have different DQF vocabularies. The view must never attach the earlier dictionary to the later observation. |
| Geographic selection | Window labels are source addresses. Centres and the inclusion mask match those labels. Only geography determines membership in the region. | An included missing C15 still carries DQF 3. A masked corner lies outside the requested bounds. |
| Explicit Delaunay target | Each interior target u has three source addresses and weights summing to one. The weighted source coordinates reproduce u in the selected plane. Outside the hull the addresses and weights are absent. | A target with the source shape can have completely different coordinates. |

For the last row, barycentric interpolation in a local latitude and longitude plane satisfies

```text
sum_r w(u,r) = 1
sum_r w(u,r) C_G(r) = u
```

This determines geometry. It does not select a policy for missing science values or assign a new flag category. See the [bounded example](../analysis.md).

### A compatibility rule for configuration

The original pilot kept existing geographic calls while the native product was under development. The [consolidation decision](#architectural-consolidation) supersedes that interface requirement. Old settings must never silently select a different processing method. Preserve access to historical products through their stored definitions. Supply explicit inputs to current operations.

### What earns a new abstraction?

A class must own meaningful state, a resource lifetime or a constraint that would otherwise be difficult to uphold. Keep stateless checks and transformations as functions. The catalogue owns interrelated tables and records failures. The internal scan header holds the small pieces of inspected evidence that must survive closing a NetCDF handle. xarray and Zarr already represent datasets and storage arrays.

### Parsimony in the current checkout

| Responsibility | Owner and reason |
|---|---|
| Discovery and inspection | [Observation catalogue](../../goesdatabuilder/observation_catalog.py) and [ABI NetCDF checks](../../goesdatabuilder/abi_netcdf.py). Path discovery is cheap. A packed source can be inspected while the caller owns its handle. |
| Preservation | [Write a scan](../../goesdatabuilder/zarr_store/write_scan.py) supplies the same array schema and selected writes for single-source checks and [time series builds](../../goesdatabuilder/zarr_store/build_time_series.py). The single-scan path preserves its direct, one-open audit contract. |
| Independent verification | [Publication](../../goesdatabuilder/zarr_store/publish_generation.py) reads signed codes independently via netCDF4. The extra source comparison protects against a self-consistent writer error. It is distinct from rechecking an already published generation on open. |
| Reading | [Open a time series](../../goesdatabuilder/zarr_store/open_time_series.py) shares prepared group selection with the orbital view. [Geographic selection](../../goesdatabuilder/geographic_selection.py) resolves one native address for both the single-scan record and xarray series. |
| Optional analysis | [Interpolation](../../goesdatabuilder/interpolation.py), [plotting](../../goesdatabuilder/plotting.py) and [recipes](../../goesdatabuilder/composites.py) are independent consumers. None is needed to open an orbital dataset. |

Keep the independent NetCDF comparisons in the tests. Do not share the production selector or eligibility calculation with its reference.

## 9. Apply the framework beyond storage

**Can a scientist compute a band difference without creating a Zarr store?** Use this as a design check for the wider library. It exercises the reader, catalogue, navigation and recipe boundaries with a quantity that the native conversion never computes.

### Worked example · a two-band difference

At (638, 2545) in G16-20240628-18 the packed values are 2861 and 2734. Each band has its own scale and offset. Decode them separately to obtain 265.43796 K and 260.21927 K. Both quality codes are 0. Their difference is 5.21869 K.

`ΔT(s, i, j) = C13(s, i, j) − C15(s, i, j)     [K]`

| Responsibility | What the operation needs | What can change independently |
|---|---|---|
| Inspect | Prove the bands exist, have compatible units and share a scan and grid. | Catalogue location and discovery order |
| Bind and select | Resolve the point once. Read each value, mask and flag at the same address. | NetCDF or native Zarr, chunk layout and cache |
| Compute | Decode each band once. Subtract in kelvin only where both are eligible. | Reader, destination and execution backend |
| Return or persist | Supply a result with its source key, actual centre, units, validity and recipe definition. | A single answer, a series or a stored field |

### A test that distinguishes two execution orders

Read row 681, columns 4501 and 4502 in that file. C13 reads 240.85663 K and 238.45993 K, both with flag 0. C15 reads 235.20374 K at 4501 and is missing at 4502 with flag 3.

A mean of paired differences uses only column 4501 and gives **5.65289 K**. Subtracting means over each band’s available values gives **4.45454 K**. The sets of eligible pixels differ. A rewrite may interchange these operations only if it preserves the requested population and weights.

**For each refactor proposal**, record the request, required evidence, output key, preserved meaning, permitted change, smallest counterexample and responsible decision-maker. Apply this review to a real caller before adding a shared abstraction. Check PAIR-01 separately from native storage.

## 10. Sequence the refactor by what can be proved

**Use real archive data for every scientific acceptance claim.** Real windows make small tests repeatable. Full sources are required for round trips. A missing input blocks its case. Controlled faults and synthetic arithmetic are supplementary.

| Stage | Required evidence | Scope boundary |
|---|---|---|
| Baseline | Record revision and local changes. Characterise a legacy reader, a partial append and a mixed quality flag. | No writes to a live destination. |
| M01 · One scan | Verify G16-20240628-18, write 16 CMI and 16 DQF arrays, reopen in plain xarray, check codes and navigation independently. | Keep legacy reads working. Skip the regridder and geographic mesh. |
| M02 · Six scans | Verify grouping, catalogue round trip, the 16-pair rule for prepared data, conflict handling, interruption and replay. | Only verified complete slots can be published. Preserve native gaps and missingness. |
| M03 · Queries | Check observation-time intervals, point series and box masks. Inspect transferred ranges and bytes for these reads. | Correct output alone cannot establish efficient access. |
| M04 · Throughput | Near the end of the refactor, measure the full 176-hour July series, including day and night. | Require real backend evidence before forecasting archive cost. |
| Derived product | Resolve categorical rules, invalid contributors, same-shape grids and cached weights. Reproduce a labelled derived output. | Keep historic data available. Choose any replacement policy explicitly. |

### Measure before tuning

**30 December 2026 · Researcher decision.** Defer RATE and DRIFT until near the end of the refactor. Use the full [176-hour July inventory](REAL-DATA.md#hourly-interval-caches) in place of the proposed pilot and 168-hour sequence. Retain the September series as a separate control for missing hours. No partial run establishes sustained performance.

The six reference files use 226 × 226 NetCDF chunks. A candidate 452 × 452 inner chunk covers four source chunks and fits 12 times on each 5,424-pixel axis. Test one spatial shard per timestamp and field. Compare the same inputs, semantics, worker count and backend while changing one factor.

Measure end-to-end wall time through finalisation per committed observation. Report the local and authorised S3-compatible results separately. The prior target is 60 seconds, with a sustained mean at most 120 seconds. Compare the first and last day’s median and p95, memory, open handles, retries, requests and bytes. The earlier regridded pilot and six source checks cannot establish native throughput.

## 11. What requires a decision

**The first review can settle the product boundary while leaving production cutover open.** The table separates a proposed starting choice from evidence that could change it.

| Decision | Starting recommendation | Revisit when |
|---|---|---|
| What must round-trip? | Preserve native science fields, masks, geometry, source time, bounds, definitions and declared provenance. Retain originals. | A downstream user needs other header attributes, variables or exact file reconstruction. |
| How should conflicting revisions be handled? | Flag the conflict. Keep completed generations intact. | The owner selects an explicit precedence or version-retention rule. |
| What is a point value? | Select the nearest native centre on each scan axis and return its actual location. | A user needs geodesic distance, interpolation, footprint overlap or a different tie rule. |
| How do we report derived quality? | Test the documented mixed rule separately from current outputs. | A reviewed policy defines valid support, direct hits, missing inputs and historical comparability. |
| When can consumers switch? | Pilot a separate destination and compare independent reads. | Recovery, reader compatibility and real workload evidence pass. Retain a rollback path. |

### Accepted decisions · 29 December 2026

The researcher accepted the architectural review on the version2 checkout at a002273 and delegated implementation beginning with the baseline and M01. The researcher retains scientific, evaluation and release authority.

| Issue and alternative | Decision and consequence | Enforcing cases |
|---|---|---|
| Native preservation versus geographic interpolation | Offer explicit one-source native conversion to a separate destination. Preserve signed CMI and DQF codes, missingness, calibration, coordinate references, geometry, source times, bounds and provenance. Keep originals. Existing geographic calls retain their meaning. | READ, STORE, MEANING, COORDINATES, LEGACY |
| Omitted image bound units in the 2017 and 2018 headers | The researcher approved using each axis’s declared radians only when its full ordered set of centres and both image edges agree within the existing float32 tolerance. Reject conflicting units. Preserve the omitted attributes and the original full instrument name. | GROUP, COORDINATES, POINT |
| Identification by path or time | Keep candidate locations, source revisions and selection distinct. Record source evidence, flag conflicts before writing and preserve alternatives. Report temporal inconsistencies without substituting filename time. Use stable revision keys for metrics. | CATALOG, GROUP, SERIES |
| Whole-scan rejection for optional metrics or limited support | Record inspection issues separately from eligibility. Preserve available measurements. A missing optional count remains missing. Size and duration alone cannot decide eligibility. | CATALOG, DOMAIN |
| Field presence alone versus [prepared timestep eligibility](#prepared-timesteps) | Require all selected CMI and DQF pairs per included timestep with catalogue evidence and independent Zarr verification. Preserve excluded revisions and reasons. The admission rule leaves native preservation unchanged. | PREPARED, RESUME, PUBLISH |
| Native centre versus interpolation | Check visibility and coverage before choosing the nearest centre on each native scan axis. Return the actual centre, address and original quality. Report an ambiguous tie until a tie-break policy is chosen. | POINT, SERIES, DOMAIN |
| Positional appends and fill-based restart | Use planned locations, verified completion independent of science values and a separate publication decision. Protect previous generations and require zero rewrites on completed-source replay. | GROUP, RESUME, PUBLISH |
| Replacing historical derived quality | Characterise existing behaviour. Require a versioned, researcher-approved contributor policy before changing geographic outputs. Preserve contributors and method for summaries and differences. | GRID-01, DQF-01, DQF-02, EQUIV-01, PAIR-01, STAT-01 |

**30 December clarification.** All 32 fields remain mandatory. Zero joint support in C01–C06 is allowed even for a completely dark recording. Daylight fraction is descriptive. The [full-disk definition](#prepared-timesteps) above specifies the implemented convention.

### Collection through time

**30 December 2026 · Researcher decision.** Native preservation, geographic selection and optional interpolation are the three core capabilities. The common user-facing data model is xarray. The primary unit of use is a collection through time. Apply parsimony to legacy and newly written code alike. No particular accessor, wrapper, interpolation algorithm or second persistent archive is required by this decision.

For a compatible group `g`, let `s_k` be the revision at slot `k` and `t(s_k)` its decoded observation time. The [storage correspondence](#3-test-storage-and-navigation-independently) requires

```text
B(s_k) = (g, k)     time_g[k] = t(s_k)     Z[g, f, k, i, j] = N[s_k, f, i, j]
```

- **Time.** Each slot carries its scan bounds and revision. Adjacent slots can be hours or months apart. An absent scan, a missing pixel, an excluded revision and an interrupted write have different meanings. The [time control](REAL-DATA.md#observation-time-and-sampling) distinguishes coverage start from observation time. Test GROUP, PREPARED and SERIES.
- **Space.** A collection can span several groups. An identical array shape does not establish geographic alignment. A change in flag definitions can also require a separate group on the same grid. Resolve native locations per geometry. Return a native window with a centre-inclusion mask for a geographic box. Test POINT, SERIES, BOX, DOMAIN and READS.
- **Research choices.** Request a common spatial grid explicitly when needed. Nearest neighbour, bilinear interpolation in native coordinates and linear interpolation on a Delaunay triangulation are candidates with different contributors. Treat DQF categorically. Regularising time, filling gaps, filtering flags and fitting normalisation also require explicit choices. Test GRID-01, DQF-02 and EQUIV-01 for spatial derivations.

**31 December 2026 · Researcher decision.** Preserve every distinct supplied observation. Catalogue every discovered source location and associate its exact provider locator with the verified revision. Two identical copies retain both locations and share one physical slot. Keep distinct scans in the same hour. Report conflicts and validation failures. Scientific eligibility is a separate decision over the preserved data.

The [inventory catalogue](../observation_catalog.md#keep-original-provider-keys) accepts the same mapping or local path list as planning, construction and publication. Labels can be complete provider URIs. A plain list labels inputs by their full local paths. Keep acquisition evidence for remote keys and known gaps. An unavailable local copy cannot establish an archive gap. Reordering a list must preserve revision addresses. Replacing a revision or removing an explicit gap must fail a frozen comparison.

**Sampling.** Native time stays irregular. Use ordinary [xarray selection](../analysis.md#sample-by-utc-hour) for a requested regular view. Retain actual observation time and source identity alongside each nominal position. Leave an empty position without a scan, measurement or flag. Never select a replacement observation separately for each field or pixel. The [September control](REAL-DATA.md#hourly-interval-caches) tests all 176 expected UTC hours, 166 observation instants and ten gaps. Taking the first observation within an hour is an example research choice.

The [East platform handover](#orbital-slot-queries) is settled. Handling anomalous times, resolving competing revisions, incremental extension and production cutover remain open. The researcher retains authority over scientific meaning, architecture and release.

### Prepared membership over native slots

**30 December 2026 · Researcher decision.** Keep a single native collection with revision-keyed prepared membership. Selecting before allocation would give a directly openable prepared Zarr group but would leave excluded observations outside that collection and require prior support measurements. The accepted design measures during the native write, retains excluded observations in their original slots and exposes the selection through ordinary xarray datasets. PREPARED and RESUME enforce this contract. PUBLISH governs the eventual reader transition.

Let `S_g` be the ordered revisions of group `g` and `E(s)` the [full-disk decision](#prepared-timesteps). After verifying completion of the **entire** inventory, take the increasing sequence of physical slots `I_g = [k for k in range(len(S_g)) if E(S_g[k])]`. A prepared position `j` addresses the native slot `I_g[j]`. Its time, bounds, identity, codes, masks and flags all follow that same index. An empty selection retains an empty time axis on the group's own grid.

For example, removing the 18 UTC revision from the prepared view of the four compatible scans leaves physical positions `[0, 2, 3]`. The 19 UTC observation occupies prepared position 1 and physical slot 2. Its original source digest resolves both addresses. Explicit inventory gaps have no slot. Repeated labels for identical bytes share one slot and one decision.

The [collection builder](../../goesdatabuilder/zarr_store/build_time_series.py) records the rule version, manifest and receipt fingerprints, and one decision with its reason per revision in `prepared.json`. A confirmed zero on an emissive band excludes only that revision. An unresolved decision blocks the candidate and reports the revision and issue. A failed write remains pending. An existing index must agree with the verified commitments and a fresh selection over the committed catalogue. An independent comparison includes every source, including excluded revisions. The [opening example](../storage.md#open-a-prepared-collection) applies to an unpublished, stable local candidate.

### Local publication

**30 December 2026 · Researcher decision.** Preserve each verified generation in its own directory. The [local publisher](../../goesdatabuilder/zarr_store/publish_generation.py) switches one file, `CURRENT.json`, for the entire inventory. Readers resolve it once. A stable physical path matters because xarray can read a time coordinate long before it reads the corresponding imagery.

For a generation `G`, record its name, the record format and the SHA-256 of its exact `prepared.json`. The prepared index already binds its decisions, rule, manifest and slot receipts. Each receipt binds the catalogue and encoded chunks. Preserve these relationships through the switch.

1. Build or resume `generations/G` privately with preparation requested. No timestamp, group listing or presence of the prepared index advertises a generation.
2. With exclusive local coordination on the publication root and candidate, compare the original inventory, layout, completion evidence and membership. Reopen all native slots, including exclusions. Check source identity, time and bounds, axes, field declarations, physical chunks, signed codes, full-disk counts and catalogue. Stop on disagreement.
3. Write `verified.json` in the generation and synchronise it and the directory entries. This closes the generation to further builds. Write and synchronise the temporary pointer beside `CURRENT.json`, atomically replace the pointer, then synchronise the root. A failure before replacement leaves the previous pointer unchanged. A failure after replacement may leave the new generation visible. Recheck the pointer on retry.
4. Each reader checks the pointer against that directory's verification record. Format 1 rechecks the prepared index and commitments. Format 2 checks the [publication index](#indexed-publication) and verifies objects on access. All lazy reads and catalogue lookups follow that one generation. Retain older directories for previously opened readers.

For example, inserting G16-20240628-18 into a previously explicit gap moves G16-20240628-19 from physical slot 1 to slot 2. At (638, 2545) both DQF_C13 values are zero. A reader mixing a cached 19 UTC time with the new slot 1 would report 265.44 K where the source gives 230.84 K. The [publication trial](REAL-DATA.md#local-publication-checks) distinguishes the two readers.

This guarantee assumes trusted, cooperating processes on one local POSIX filesystem. Verification protects against incomplete or inconsistent data. External edits, directory reuse, power loss, distributed locks, retention policies and production cutover require separate controls.

### Orbital slot queries

**30 December 2026 · Researcher decision.** Organise the research view by the source's orbital slot. Preserve the platform and revision of each observation. Keep original compatible storage groups underneath a single decoded xarray dataset. This avoids a new stored copy and a second catalogue of field definitions. See the [example](../analysis.md#select-a-native-region-through-time) and [M03 controls](REAL-DATA.md#orbital-slot-and-geographic-queries).

For a pinned generation, let `S` be its prepared revisions, `o(s)` the declared slot, `p(s)` the platform and `t(s)` the UTC observation instant. Select in increasing observation time. Never assign the period of a missing scan to either neighbour.

```text
H = 2025-04-07T15:10:00Z
East(t) = G16 for t < H, G19 for t >= H
S(q) = { s in S | o(s) = q and (q != GOES-East or p(s) = East(t(s))) }
```

This is the researcher's precedence rule for the [NOAA transition](https://ospo.noaa.gov/data/messages/2025/04/MSG_20250407_1510.html). It leaves both revisions in storage. A period without the designated platform stays empty. The same slot can have different platforms, and a single satellite can move between slots. In particular G16-20170228-00 belongs to Test. The other five references belong to East. Do not infer the grid origin from the nominal spacecraft location. The daylight file reports a subpoint longitude of −75.2° and a projection origin of −75°.

**SERIES.** Require one verified geometry and compatible decoded quantities in the selected view. Keep the source axes ordered. Resolve a point once with `L(G, p)` from [section 3](#resolve-the-query-before-reading-the-value). Index all selected times with that address. Keep exact observation times, scan bounds and source keys. Resolve the original packing, valid range and flag dictionary by generation, group and field. Differences in the 2018 and 2024 DQF declarations preclude one common flag vocabulary. An incompatible geometry or physical quantity requires separate views.

**BOX and DOMAIN.** Let `C_G(i,j) = (latitude, longitude)` be the inverse projection of a native centre and `B` the requested closed geographic rectangle. Keep the minimal native rectangle containing all centres for which `M(i,j) = [C_G(i,j) in B]`. Row and column labels retain the original indices. The mask, latitude and longitude use those two dimensions and are independent of time. For a crossing of the antimeridian, use longitudes on either side of the wrap. A box without centres has two empty spatial axes. Mask outside measurements and flags in the returned view only. Inside the region, keep each quantity's own missingness and flag. A point lookup reports geometry failures separately. No alternate pixel is substituted.

**READS.** Keep verification of the published generation separate from reading a subset. Count encoded objects and ranges at the store boundary, decoded result bytes, index pages and any full integrity pass separately. Spatial selection never builds interpolation weights. A regular geographic target, contributor choices and derived flag policy remain separate decisions.

### Architectural consolidation

**30 December 2026 · Researcher decision.** Preserve useful scientific processing, historical read access and traceability. Existing classes and calling conventions may be removed. Judge both old and new code against the address model, the [representation invariants](#representation-invariants) and actual callers.

The [migration guide](../migration.md) records the removed interfaces. The operational choices are a plain xarray research interface, direct Zarr slot writes, explicit paths and an independent publication check. One historical store was generated from the verified daylight scan before removing its writer. The [comparison](runs/2026-12-30-consolidation.md) covers the historical target cell and the distinct native cell. Missing orbital metadata is reported at inspection and the orbital reader refuses ambiguous routing. That diagnostic leaves the full-disk support rule unchanged.

Configuration no longer supplies band declarations, orbital routing or append policy. The source controls measurement meaning. Optional recipes provide interpretation. Plotting uses the selected flag definition. The old categorical classifier is retired. Future derived output still needs an approved policy and the assigned acceptance checks. M04 and production cutover remain separate decisions.

### Source precision in time-series readers

**30 December 2026 · Researcher decision.** Restore the declared numeric type of each CMI scale and offset before xarray applies CF decoding. The reference product uses separate float32 multiplication and addition. A cast after both operations cannot recover every original decoded value. The accumulation type for a requested statistic is a separate research choice. Keep the existing pixel and aggregate tolerances.

New time-series groups bind the per-field types in `packing_dtypes` in the group header. The publisher checks those types against the original declarations. The declarations participate in the existing group identity and the header is covered by the existing layout and publication checks. No new science object, index format or change to flag meaning is required.

For an earlier group lacking that attribute, reverse the time-reference renaming in memory and check the float32 interpretation against the original group identity, including the band declarations and navigation. Use that interpretation only on an exact match. Otherwise retain the previous xarray decode. The older branch reads additional band metadata. Never rewrite the published generation or silently convert a declared float64 measurement to float32. Keep signed access with `decode_cf=False`. Standalone and historical geographic stores remain unchanged.

### YAML construction

**30 December 2026 · Researcher decision.** Use optional PyYAML for [an explicit local build recipe](../../configs/build.yaml). The three inputs are a publication root, a generation name and sources. A directory requests all local `.nc` candidates under it. A list requests the supplied local paths. A mapping gives each file or known gap an explicit label. Resolve paths relative to the recipe. Never turn an unreadable file, blank value or duplicate label into a gap.

The [commands](../../goesdatabuilder/__main__.py) translate the recipe to the existing inventory. The builder plans, writes or resumes and prepares. A separate publish command independently verifies the candidate and switches the local pointer. The inventory must still match the stored plan. Only the Python caller binds a configured Zarr Store. The recipe supplies no measurement declarations, eligibility rules, geographic selections or interpolation settings.

### Researcher-selected representation

**31 December 2026 · M04.3 and M04.4.** The researcher controls the [representation](../configs/configuration.md#choose-the-representation). The library verifies the preservation guarantees. The recipe selects a backend by name for transfer and retrieval. The caller supplies the authenticated Store. Construction, recovery and the pointer switch remain local POSIX operations.

Freeze the selected pairs, science chunks, optional spatial shards, filters, byte serializer and compressors with the inventory. Absence of these optional plan entries means the original 16 pairs and default representation. Bind all physical headers to the layout digest. The independent publisher checks the encoded declarations against the requested representation and compares every signed code with its original. Each physical object belongs to one timestep. A multi-time shard or chunk could overwrite a committed observation during recovery and is rejected. Shards contain whole chunks. Require all in-domain inner chunks, even for all-zero fields. Hash each physical shard. Read and check its entire encoded buffer before returning any requested subrange. Count repeated reads in the comparison.

### Bounded spatial interpolation

**31 December 2026 · M05.** Apply [bounded latitude-longitude Delaunay](../analysis.md) explicitly to decoded native windows. Bind weights to ordered row and column labels, original geometry, bounds, inclusion mask, target axes, method, addresses and coefficients. Preserve geometric direct hits and exclude zero-weight vertices before considering missingness. Use the same active support for the estimate and the categorical assessment. Retain finite measurements with any declared flag including 2. Require complete paired support for an estimate. Never impute, redistribute weights around missing values or interpolate flags numerically. Resolve the flag vocabulary by source group. Use float64 for accumulation. Return the source evidence, per-time provenance, original unanimous code if available, categorical summary and separate computation status. Keep this result separate from native publication.

### Indexed publication

**M04.1 · Scope.** Separate building, publishing and retrieving a sample. Keep the full checks on completion, recovery and publication. Construction can end at a prepared candidate without opening an orbital view. A [local format 2 publication](../../goesdatabuilder/zarr_store/publication_index.py) captures hashes during the existing preflight and writes a single `index.bin` without another read of the science chunks. The publisher still verifies every physical slot against the originals, including excluded revisions, before installing the index, verification record and pointer in that order.

**Temporal index.** For each slot q, store exactly the [research selection](#orbital-slot-queries) S(q). Each ordered record contains the UTC observation instant in signed nanoseconds, revision digest, group digest, physical time position and platform. The physical position always addresses the same revision in the group. Order by instant and revision digest, retaining equal times. Digest order settles presentation only. For a closed interval [a,b], return every matching record, including ties at either bound. No rounding to a nominal hour or filling gaps. The opened Zarr times and revision keys must match those records before returning the xarray view.

**Integrity index.** Bind each physical position to its revision, eligibility and per-field digest pages. For a science chunk at (group, position, field, i, j), compare the SHA-256 of the encoded buffer supplied to the decoder to entry i × width + j of that field's page. Require a physical chunk even for all-zero flags. Verify the addressed Zarr headers and metadata chunks as well. A missing metadata chunk is permissible only when absent at publication. Parent pages commit to each child's offset, length and digest. The sealed pointer pins the root and the original prepared-inventory digest. Preserve the same generation through delayed reads.

For G16-20240628-18 the temporal lookup gives physical position 1. At Toronto, the native row and column (638, 2545) select chunk (1, 1, 5) in both C13 arrays. At (401, 2151), a missing DQF_C01 chunk could otherwise appear as a genuine zero in place of 2. See the [fault controls](REAL-DATA.md#indexed-publication-checks).

**Costs and limits.** With fixed page capacity the temporal search costs O(log N + K) for N records and K matches. Opening the complete coordinate costs at least O(N). Account separately for group headers, metadata, integrity paths, decoding, array construction and requested pixels. A reduction over K scans must inspect its input unless a suitable aggregate already exists. No such aggregate is stored. An empty interval has no science input. Publication is a whole-generation operation. The indexed reader checks objects used by a request. A direct CSV or filesystem read is outside the checked Zarr path. An independent full audit remains necessary to detect damage to unrequested objects.

### Zarr store compatibility

**30 December 2026 · Researcher decision.** Build and verify with the [local POSIX protocol](#local-publication), then [copy one sealed generation](../storage.md#copy-a-published-generation-to-a-zarr-store) to an exclusive, fresh prefix. The caller supplies a configured Zarr Store or StorePath, including for S3. Keep storage credentials and driver selection with the caller. A local publication root resolves its pointer once. A supplied store identifies one immutable generation directly.

**Copy contract.** Recheck the prepared digest, slot receipts, catalogue and complete publication index locally. Reconstruct the index in original slot order using the sealed orbital declarations. Copy the recorded metadata, all physical slots including exclusions, catalogue, receipts, manifest, preparation record and index. Require byte equality after each write and a successful checked index range read. Install the verification record last. A failed data transfer cannot advertise a generation. A lost response after the last write is ambiguous. Preserve the prefix and inspect its record before retrying. Require an exclusive writer and immutable published objects from the destination owner. An emptiness check provides no distributed lock.

**Read contract.** The same verified Zarr view reads the indexed local or supplied generation. Check requested index ranges against their parents and whole encoded objects against their own digests before decoding. Preserve the original physical coordinates and prepared selection, including delayed reads. Expose a pinned StorePath for direct catalogue access. The caller retains ownership of the backing store. The local historical format 1 path remains unchanged. Live S3 operation remains unverified.

Separate the responsibilities of the store from those of the collection. Read and write Zarr objects using the backend's supported operations. Decide how to coordinate writers, bind an immutable generation and switch readers using the capabilities available at that destination. Read-only stores can serve existing generations. If a destination cannot provide safe publication, report that limitation before advertising a candidate. A local path, directory listing, lock, rename, file descriptor or temporary suffix cannot define completion for every store.

**Recovery control.** The installed Zarr 3.5.0 `LocalStore` writes through a temporary filename ending in `.partial` before replacement. An abrupt exit can leave that file beside a chunk. Check a pending slot against its exact expected keys before committing it. Preserve evidence of unexpected objects and never sweep a published prefix by suffix. On object stores, exercise interrupted uploads, failed or ambiguous writes, retries and competing publication attempts using the backend's actual failure modes. Require the last verified generation to stay readable, including delayed reads. Keep physical layout and request counts separate for each backend.

**Enforcement.** Repeat STORE, RESUME, PREPARED, PUBLISH and READS with the applicable operations on each backend. Record local RATE and DRIFT separately from transfer, readback and remote retrieval. Keep sample retrieval independent of construction. Revisit the integrity layout for range or shard access before adopting either.

### Evidence and provenance

This design applies sections 3–6, 9–10, 14–15 and 20 of the JRT mathematical framework to GOESDataBuilder. The general abstractions guide the tests. The library remains independently usable. The 28 December native Zarr plan and review supply the M01–M04 scope and reference observations.

The six reference scans are from the [GOES-16 ABI-L2-MCMIPF catalogue](https://redoak.cs.toronto.edu/thredds/catalog/datasets/GOES/GOES16/ABI-L2-MCMIPF/catalog.html). The query point is in Toronto, Ontario, Canada. The sparse sample does not establish archive gaps. The handoff includes a manifest, real windows and verification records.

### Technical references

[NOAA fixed-grid navigation](https://www.star.nesdis.noaa.gov/atmospheric-composition-training/satellite_data_goes_imager_projection.php) · [CF 1.13, section 3.5 on flags](https://cfconventions.org/Data/cf-conventions/cf-conventions-1.13/cf-conventions.html#flags) · [xarray decoding and masking](https://docs.xarray.dev/en/stable/generated/xarray.open_zarr.html) · [Zarr sharding](https://zarr.readthedocs.io/en/stable/user-guide/performance/#sharding).

**Review method.** Trace a source revision to a native address and a derived result. Agree on what is preserved and what is recomputed. The [plan](PLAN.md#delivery-order) links each stage to the [acceptance cases](acceptance.csv).

## 12. Separate properties, statistics and methods

**Which part of an answer belongs to the source, and which part did the researcher choose?** The [JRT v3-layer0 handoff](https://github.com/mickyals/jax_research_template/blob/f002e8afb38f4d338c5c6faabf2b871e26eba86c/docs/build-map.md#current-handoff) at f002e8a asks this before M08g. One real scan makes the distinction testable in GOESDataBuilder.

### One C13 reading, three responsibilities

| Role | Example from 28 June 2024 at 18:05 UTC | What a change must preserve |
|---|---|---|
| Declared property | C13 is brightness temperature in kelvin. The grid, packing and flag meanings are source declarations. | A crop can change the observed maximum. It cannot redefine the field. |
| Computed statistic | The mean of the 15 eligible centres is 262.459511 K with equal pixel weights. | Record the source revision, support, retained coordinates, weights, method and units. |
| Selected transformation | Subtract that same-scan mean from the native C13 value at (638, 2545). | Record what supplied the reference and when it may be reused. A departure is a derived value. |

`265.43795776 K − 262.45951131 K = 2.97844645 K`

The box includes centres between 43.60° and 43.70° N and between 79.45° and 79.30° W, inclusive. The downloaded 5 × 7 window includes a one-pixel border. Averaging all 35 pixels gives 261.729681 K. Check the selected keys as well as the result.

### When a statistic becomes data

A saved mean can be an ordinary observation keyed by scan, field, region and method. Give it a value space, units and provenance. A supplied constant, an estimate fitted on permitted scans and an externally bound climatology can coincide numerically. Only their documented origins tell a future reader where each may be used.

### What was checked

All six original NetCDF files matched the earlier SHA-256 digests. The 1,338 packed codes read from the archive windows matched direct file reads. These comparisons establish reference values for the software tests.

**Handoff.** Follow the [JRT design discussion](https://github.com/mickyals/jax_research_template/blob/f002e8afb38f4d338c5c6faabf2b871e26eba86c/docs/jrt-v3-design.md#consolidation-before-m08g) as a review method. The GOES plan keeps implementation independent. Of 223 real pixel addresses, 98 lie inside the six boxes. No scientific policy for production follows automatically from this example.
