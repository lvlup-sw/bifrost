---
name: api-audit
description: "Audit Bifrost's whole public API, package by package, against the Framework Design Guidelines and the high-signal dimensions in docs/architecture/api-review-checklist.md, then file one tracking issue. Run before each minor release, or when asked to 'audit the public API', 'run the API audit' or /api-audit. For a single PR's API diff, use the checklist directly."
metadata:
  author: bifrost
  version: 0.1.0
  category: review
  pairs-with: design-invariants
---

# Bifrost whole-surface API audit

The PR review starts from the `PublicAPI.Unshipped.txt` diff, so unchanged surface only ever gets the mechanical checks. This audit reads the whole surface. It exists because of [#441](https://github.com/lvlup-sw/bifrost/issues/441): twelve defects passed a member-by-member review and surfaced only when someone wrote the getting-started code.

## Inputs

- `docs/architecture/api-review-checklist.md`: the rule ids (D*, N*, T*, P*, X*, U*, R*), their sources and their skip-when clauses.
- Every `src/*/PublicAPI/net10.0/PublicAPI.Shipped.txt` and `PublicAPI.Unshipped.txt`, less the lines Unshipped marks `*REMOVED*`.
- `tests/Bifrost.Scenarios/GettingStarted/`: one compiled getting-started scenario per package.

## Procedure

1. **Mechanical first.** Run `dotnet build bifrost.slnx` (CA Design and Naming rules, RS0016/RS0017/RS0026/RS0027) and `dotnet run --project tests/Bifrost.Architecture.Tests` (checks 9.1 to 9.11). Fix or report failures before any judgment; never re-review what they enforce.
2. **Scenario per package.** For each packable package in `eng/release/roster.json`, open its scenario. If it has none, write one before reviewing: the main thing a new user does with the package, compiled, and run in a test when it needs no external service. Then follow every value through it (checklist T2), count every registration it needed (R1, R2), and note every argument the caller had to repeat or derive by hand (P2, P3). This step finds what the baselines cannot show.
3. **Walk the baseline.** Read the package's current API in chapter order of the checklist. For each line, name the BCL, Microsoft.Extensions or ecosystem API it mirrors. Spend judgment only on lines the mechanical step cannot see: swappable arguments (P1), derivable inputs (P2), names that promise more than the member does (N1), capabilities missing until first use (X1), typed values taken only as strings (P6).
4. **Record each finding** as `rule id | package | baseline line | what a caller hits | proposed shape`. Use the skip-when clause before recording; a finding that matches one is not a finding.
5. **File one tracking issue** titled `API audit before vX.Y`, grouped by package, with the findings and the declines (each with its reason). Link it from the roadmap tracker (#153).
6. **Promote recurring rules.** When the same mechanical pattern appears in two packages or two audits, add it to `DeterministicChecksTests` as the next 9.x check, with its expected-empty grep in `docs/architecture/invariants/deterministic-checks.md`, the way 9.9, 9.10 and 9.11 came from #441. Prefer a stock analyzer rule if one exists.

## Calibration

The audit is working when it rediscovers known defects. Before trusting a change to this skill or the checklist, run steps 1 to 3 on a commit before a known fix (for #441, `fda3fe3`) and confirm the findings reappear: checks 9.9 and 9.10 fail there, and the scenario step reproduces findings 1 to 4 and 7 to 12. On the fixed tree they must be clean.

## Output rules

- Clean breaks only: Bifrost has no external consumers, so a fix replaces the shape with no `[Obsolete]` shim (U-9). Each break goes in the CHANGELOG with its replacement.
- Keep the README snippets quoted from the scenarios (`<!-- snippet: name -->`); `ReadmeSnippetTests` fails if they drift.
