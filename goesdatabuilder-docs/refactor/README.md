# GOESDataBuilder · Refactor handoff

Start with the [current handoff](PLAN.md#current-handoff). The mathematical framework, engineering guidance, evidence and implementation are in this repository. Run the [offline evidence check](REAL-DATA.md#reproduce-the-input-check) from its root. Keep full NetCDF files and disposable outputs outside Git.

## Where to find each decision

| Question | Authoritative record |
|---|---|
| Who owns scope and scientific choices? | [Root agent instructions](../../AGENTS.md) |
| How should a claim be tested? | [Research commandments](../research-commandments.md) and [engineering principles](../engineering.md) |
| What should a researcher get from many separate files? | [Time-indexed collections, native selection and optional transformations](GOES-refactor-framework.md#collection-through-time) |
| What behaviour should survive a refactor? | [Mathematical framework and repository review](GOES-refactor-framework.md) |
| How should a new chat begin? | [Current handoff and next checks](PLAN.md#current-handoff) |
| Which existing classes or functions should we reconsider first? | [Parsimony in the current checkout](GOES-refactor-framework.md#parsimony-in-the-current-checkout) |
| When can a timestep enter the prepared dataset? | [The full-disk rule](GOES-refactor-framework.md#prepared-timesteps) and [independent checks](REAL-DATA.md#prepared-timestep-checks) |
| Which real inputs and reference measurements apply? | [Test protocol](REAL-DATA.md), [six original sources](goes16-point-checks.csv) and linked evidence |
| What would falsify each proposed behaviour? | [Acceptance cases](acceptance.csv). Make a run copy to record results. |

## What the collection and its derived results must preserve

| Information | Intended location | Scope and checks |
|---|---|---|
| Observation ID, source version, original filename, platform, instrument, scene, mode, creation time and content evidence | Catalogue and group/slot mapping | One record per source revision. Preserve actual scan start, end and observation time separately. |
| Projection variable, x/y vectors, angular units, axis order and band definitions | Native science group | Static only after compatibility checks. Resolve coordinate, grid, bounds and ancillary references. |
| CMI and DQF, signedness, packing, valid range, units, fill semantics, flags and cell methods | Native arrays and attributes | Preserve each field’s own conventions. Test raw integers and ordinary decoded reads. |
| Native band statistics and source error rates | Catalogue keyed by source and band where relevant | Optional metrics can be missing. Keep the observation itself. Derived summaries need their own identity. |
| Paired CMI and DQF counts over the full disk | Catalogue evidence keyed by revision, band, grid and rule | Require 16 pairs. C01–C06 may have zero joint support. Check the reopened result independently. |
| Daylight fraction | Observation row with method, Earth and daylight pixel counts | Use the source ellipsoid and observation time. Preserve dark recordings. |
| Method, source and target grids, contributing source keys, flag policy and version | Derived product provenance | A change produces a distinguishable derived result. A native field never acquires an interpolation flag. |
| Build generation, required fields, slot ownership, completeness, attempts and publication | Build record separate from the science values | Incomplete state cannot masquerade as missing data. The catalogue and committed fields must agree. |
