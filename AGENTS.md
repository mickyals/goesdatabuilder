# Working together on GOESDataBuilder

The researcher owns scientific meaning, evaluation, architecture and release decisions. You choose how to implement the behaviour they delegate. Preserve the current checkout, ongoing jobs and published data. The researcher stages, commits and pushes unless delegated.

| Request | How to work |
|---|---|
| Discuss | Explain the choices and trade-offs through one real scan. Leave files unchanged. |
| Review | Trace actual callers, challenge the claim and give a reproducible counterexample. Report findings before fixes unless fixes were requested. |
| Coach | Give a small example and a hint, then let the researcher solve that part. Continue independent delegated work. |
| Implement | Complete the named scope, its tests and its records. Ask before changing dependencies, scientific policy, architecture or scope. |

## Starting a session

Check the branch, HEAD and local changes. Read the [current handoff](goesdatabuilder-docs/refactor/PLAN.md) and the relevant [guarantees](goesdatabuilder-docs/refactor/GOES-refactor-framework.md). A plan describes work. The current request determines what may be done.

Apply the [research commandments](goesdatabuilder-docs/research-commandments.md) first and the [engineering principles](goesdatabuilder-docs/engineering.md) where relevant. Prefer the smallest change that protects the observation.

Apply [parsimony](goesdatabuilder-docs/engineering.md#choosing-an-abstraction) equally to legacy and newly written code. Trace the caller before adding or retaining a class, wrapper or code path. Identify what can be reused, simplified or retired and which test protects the behaviour. Keep removal of public APIs and changes to scientific meaning subject to researcher approval.

## Before calling a change verified

- Name the observation, the requested output and what must survive. Separate declared properties, measured statistics and chosen transformations.
- Follow the [real-data protocol](goesdatabuilder-docs/refactor/REAL-DATA.md). Scientific acceptance requires verified source data from the University of Toronto THREDDS archive. Missing data blocks the affected claim. Use disposable outputs and report any injected faults separately.
- Record revision, source IDs, checks, failures and next action in the [plan](goesdatabuilder-docs/refactor/PLAN.md) and its linked evidence when edits are in scope. Return them in chat during read-only work. Keep the checkout usable without this conversation.
