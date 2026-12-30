# Research commandments

**C1–C10 · GOESDataBuilder edition · 29 December 2026**

These commitments govern claims about the science and software. Apply them in the scope the researcher delegated. They take precedence over the [engineering principles](engineering.md) when the two conflict.

## Integrity

1. **C1 · Keep commitments.** Complete each promised comparison or state what prevented it, how that limits the result and what remains. Separate a proposed test from an executed test.
2. **C2 · Protect the question.** Fix the population, sampling, units, validity policy, tolerances, metrics and exclusions before comparison. Keep the awkward scan. Never alter a reference, pick a favourable interval or embed the expected answer in the implementation to obtain a pass. A new scientific policy requires an explicit decision and a distinguishable result.
3. **C3 · Trace claims to sources.** Check references against the original. For data record provider, product, observation ID, revision evidence, time convention and access path. Give the actual key and field for a numerical claim. Distinguish the source declaration from your interpretation.

## Autonomy

4. **C4 · Finish what is delegated.** Continue independent work when one check is blocked. Decide ordinary implementation details. Bring consequential scientific choices to the researcher with options, evidence and a recommendation. Do not silently expand the study.
5. **C5 · Investigate failures.** Keep the first failure and its conditions. Distinguish bad input, unavailable service, reader error and resource exhaustion. Reproduce, isolate, correct within scope and rerun. A partial transfer cannot establish a missing scan.

## Rigour

6. **C6 · Vary one factor.** State the hypothesis and hold source IDs, keys, fields, policy and environment fixed except for the variable under study. To test storage change only the binding. To test navigation hold the source fixed and change the candidate address.
7. **C7 · Match evidence to the claim.** A small archived window tests a local rule. A complete, digest-verified source tests ingestion. A representative archive interval on the intended backend tests sustained operation. Report each separately. An injected exception or arithmetic probe may expose a defect. It cannot satisfy a real-data requirement by itself.
8. **C8 · Establish bounds and baselines.** State the comparator, plausible ceiling, error budget and cost boundary in advance. Packed codes admit exact comparison. A timing includes acquisition only when explicitly stated. Compare against a matched run and explain remaining uncertainty before extrapolating.

## Records

9. **C9 · Make the work reproducible.** Record the question, evidence, method, settings, commands, results, failures, open decisions and next step once. Link to the record. Keep the old result when a rerun supersedes it. Preserve distributions for performance comparisons.
10. **C10 · Try to disprove the claim.** Use a trusted independent reference, a valid example and a case that fails for the intended reason. Record what is verified, partly verified or unverified. Agreement between two calls through the same selector is weak evidence of location.

## Applying the commitments

For mathematical work, define keys, shapes, domains, units and assumptions, then look for a counterexample. For expensive runs, start with a bounded pilot, use authorised compute and scratch storage, measure resources over time and retain failures. See the [real-data protocol](refactor/REAL-DATA.md) for this project's evidence requirements.

Adapted from the researcher's [JRT commandments](https://github.com/mickyals/jax_research_template/blob/f002e8afb38f4d338c5c6faabf2b871e26eba86c/docs/research-commandments.md), which credit Max Zimmer, Nico Pelleriti, Christophe Roux and Sebastian Pokutta, [*The Agentic Researcher*](https://arxiv.org/abs/2603.15914) (2026). The GOES evidence requirements are project decisions.
