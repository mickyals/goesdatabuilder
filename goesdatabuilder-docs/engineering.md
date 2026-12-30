# Engineering principles

**E1–E15 · GOESDataBuilder edition · 29 December 2026**

Use the [research commandments](research-commandments.md) to judge a scientific claim. Use these principles to decide how to protect it. The numbering keeps links to the JRT handbook useful.

## Understand the change

1. **E1 · Give each fact one home.** The source manifest owns reference identifiers and file digests. The plan owns current progress. The framework states guarantees. Link these records rather than maintaining competing versions.
2. **E2 · Trace both sides.** Follow the caller, configuration defaults, implementation, stored representation and reader. Check compatibility with an actual downstream use before replacing a public interface.
3. **E3 · Locate state and failure.** Identify who owns each open file, array, cached weight, slot and publication record. Ask how a defect is detected, who would be affected by deletion and when ordering or concurrent access matters.
4. **E4 · Resolve meaningful ambiguity.** State the plausible interpretations, consequences and smallest distinguishing example. If two meanings produce different scientific answers, let the researcher choose. Continue work independent of that choice.
5. **E5 · Respect scope.** Preserve local work, historical products and running builds. Keep a diagnostic change confined to its example. Avoid unrelated renaming, migration or new defaults.

## Design and verify

6. **E6 · Describe behaviour first.** State required inputs, output identity, units, guarantees and what failure leaves unchanged. Separate a source property from a reduction and from the policy using it. Declarations can rule out impossible inputs. Check actual observations separately.
7. **E7 · Review adversarially.** Inspect the diff against the guarantee. Try swapped axes, a shifted grid with identical shape, a genuine zero, conflicting revisions and a stopped write where relevant. Keep a passing control.
8. **E8 · Use an independent reference.** Compare stored codes by index before testing navigation. Compare a public lookup with a previously checked source address. Avoid using the candidate implementation to produce its own expected values.
9. **E9 · Protect boundaries.** Treat URLs, metadata, paths and archives as untrusted inputs. Validate identity and sizes. Keep credentials and full scenes outside Git. Publish only verified complete outputs. A reader must never infer completion from scientific fill.

## Dependencies and communication

10. **E10 · Reuse the declared environment.** Record known-good versions and platform. Ask before adding or changing dependencies or installing new tools. A dependency used by an independent audit need not enter the package.
11. **E11 · Show the correspondence.** Use a short table, example or diagram when it makes ownership or address changes clearer. Include units, axes and an actual source key.
12. **E12 · Clarify with a concrete choice.** Give the user the smallest example with different outcomes. For example, a native centre and an interpolated point answer different requests. Explain the implications and recommend a path.

## Maintaining the test suite

13. **E13 · Give every check a defect.** Identify a failure the existing suite would miss. Strengthen an existing case where possible. Require the real input and report any mutation separately. A rejected invalid input must leave the valid state readable.

## Handing work to another developer

14. **E14 · Make the checkout sufficient.** A new contributor should locate the last run, reproduce the reference, see what remains open and find the first unfinished behaviour without chat history. Record missing prerequisites and check the handoff from a clean checkout before claiming reproducibility.

## Choosing an abstraction

15. **E15 · Practise parsimony across the whole codebase.** Apply the same test to every legacy class, new class, helper and proposed layer. Name the real caller, the invariant it needs and the smallest example that would break if the code disappeared. Before generalising, try a second real input with a different grid, field definition or layout.

For a change under review, follow the request through configuration, data access, storage and the reader. Compare keeping, simplifying, sharing and removing the relevant code.

- Prefer an existing operation or a small function. A class should own identifiable state, a lifetime or an invariant that its callers would otherwise manage inconsistently.
- When two paths implement the same rule, give it one owner. Keep separate rules where the science differs. Preserve an independent test oracle even when production code is shared.
- Count extra source reads, stored copies and places that must agree as costs alongside code size. A short wrapper can still hide a second full-disk read.
- Name the behaviour and regression check before retiring a path. Check documented uses and external compatibility. Propose removals outside the delegated scope for review.

See the [GOES caller review](refactor/GOES-refactor-framework.md#parsimony-in-the-current-checkout) for concrete examples.

Adapted from the researcher's [JRT engineering principles](https://github.com/mickyals/jax_research_template/blob/f002e8afb38f4d338c5c6faabf2b871e26eba86c/docs/engineering.md). That document credits [acidgreenservers](https://gist.github.com/acidgreenservers/001185d63e5cd65f9fbe6f7a1c70a200) for the earlier engineering guidance. The GOES examples and test requirements here apply to this refactor.
