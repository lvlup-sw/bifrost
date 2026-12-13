# Keep collection plans as the supported durable workflow syntax

**Decision for [#547](https://github.com/lvlup-sw/bifrost/issues/547), 2026-12-12. Decline adoption of the imperative method.** Keep the compiler and examples in opt-in test projects for reproducibility. No public authoring package, host switch, change to the durable runtime or migration follows from this decision.

## Why

The [paired study](../research/2026-12-12-imperative-comparison.md) demonstrates that an async-shaped declaration can compile to the existing portable graph. The invoice makes the value crossing a wait visible. The payment method puts a human approval inside the business branch it affects. The same coordinator can recover the run in both cases.

That benefit comes with a second language to maintain. C# accepts many programs the workflow compiler has to refuse. The prototype needs explicit keys, named reducers and a versioned receipt slot. It accepts only one signal wait in the persisted invoice shape. An ordinary second reminder exceeds the subset. The method classes took more lines in both examples. The in-memory compiler took longer on both targets. Runtime measurements show no consistent advantage.

Two independent conditions preclude adoption. The local runner fails on a timed approval where PostgreSQL selects rejection, in both authoring forms. And no human comparison has established easier edits or understandable recovery from errors. The underlying approval defect needs a separate runtime fix. Do not conceal it with an extra compiler edge.

## Alternatives and consequences

- Keep the guarded private method for experiments. It retained C# navigation and rename and blocked accidental body entry. Arguments and type initializers can still execute. The emitted state machine has no operational role.
- Keep a design-only file as a fallback if method IL is unacceptable. It removed the body from the application and lost ordinary C# tooling in the tested workspace.
- Continue using the existing plan for production. Preserve the stable graph, activation and compatibility rules. A second executor, a persisted CLR frame and a new storage protocol are outside this decision.

## Improvements independent of the method

1. Show both conflicting operations when a durable key collides. Give the same corrective advice for duplicate terminals and repeated jobs.
2. Give named reducer groups typed completion and validation for failure, cancellation, supersession and operator review. Keep business cases separate from worker failures.
3. Expose the producing key, schema, reader and clearing edges of retained values in tooling. Warn when a cancellation leaves a sensitive receipt on the last committed state.
4. Document which edits change the graph digest and which still require a new executable activation. Include a local and PostgreSQL approval-timeout example once their behavior agrees.

Reopen the decision only with passing timeout parity, a safely modeled second reminder, tested diagnostics for the expanded subset and counterbalanced human edit results. Require a separate public API and packaging decision before shipping. Repeat any kernel performance comparison only when both consumers demonstrably run the same eligible path.
