# U-24: Bounded verification cost and amortized CI

Verification cost scales with the real work under test, never with redundant IDE-only analyzers, nested full-solution builds inside tests, static coverage binary rewriting, unpooled database creation, or unbounded test host teardown. Violations fail compilation or conformance gates (`BFI035`, tightened `BFI013`, Checks `24.1`–`24.6`), with `eng/conventions/exceptions.json` permanently empty.

Source: the January 2027 CI cost and verification profiling campaign (`docs/plans/2027-01-01-ci-cost-and-verification-cutover.md`). Rule family: `BFI035`, tightened `BFI013`, `VerificationCostArchitectureTests`, `CoverageGateTests`, and `PipelineCostGuardTests`.

## Owner

- **Build and analyzer substrate:** `Directory.Build.props`, `Directory.Build.targets`, `.editorconfig`, `eng/analyzers/vs-ide-threading.globalconfig`, and `eng/release/pack.slnf`.
- **Pipeline, probes, and coverage:** `.buildkite/pipeline.yml`, `scripts/ci/`, `eng/Bifrost.Coverage/`, and `scripts/ci/slow-test-cases.tsv`.
- **Canonical test runtime substrates:** `tests/Shared/InMemoryCompilationHost.cs`, `tests/Shared/AsyncResourceStack.cs`, `tests/Shared/AsyncResourceStack.WebApp.cs`, and `tests/Shared/PostgresTestTemplateDatabase.cs`.
- **Compiler and conformance gates:** `eng/Bifrost.Analyzers/` (`BFI035`, `BFI013`), `tests/Bifrost.Architecture.Tests/VerificationCostArchitectureTests.cs`, `tests/Bifrost.Architecture.Tests/CoverageGateTests.cs`, and `scripts/ci/test_local_pipeline.py`.

## Three answers

- **Construction** — Disable IDE-only analyzers globally in `.globalconfig`, scope `LvlupConfigureAwait` to Ring 1 product libraries and `MinVerSkip` to non-packable projects, pack exclusively via `eng/release/pack.slnf`, keep `VBCSCompiler` shared across probes, isolate `net11.0`-only tests in `Bifrost.Durable.Net11.Tests`, collect coverage dynamically over shipping `src/` modules only, share Roslyn compilations via `InMemoryCompilationHost`, stop test web hosts via `AsyncResourceStack.StopWebApplicationAsync`, and lease pre-migrated databases via `PostgresTestTemplateDatabase.LeaseFromTemplateAsync`.
- **Compilation** — `BFI035` rejects direct `CSharpCompilation.Create` / `CSharpCompilation.CreateScriptCompilation` outside `InMemoryCompilationHost` (and declared benchmark owners) and rejects nested `dotnet build`/`msbuild`/`pack`/`publish`/`run`/`test` subprocesses outside declared verification owners across Rings 2–3. Tightened `BFI013` rejects raw `WebApplication.StopAsync` outside `AsyncResourceStack`.
- **Conformance** — `VerificationCostArchitectureTests` enforces Checks `24.1`–`24.4` (MSBuild/globalconfig roster, zero registered actions and zero initialization with a positive diagnostic control, `pack.slnf` closed-world equality, and Ring 2 test-project LOC ratchet), `PipelineCostGuardTests` enforces Check `24.5` (canary PR vCPU triggers, no bare `pr-large` globs, zero `UseSharedCompilation=false`, and ratcheted timeouts), and `eng/Bifrost.Coverage` + `CoverageGateTests` enforce Check `24.6` (shipping-only Cobertura module boundary and 10s/25s per-test duration ceilings).

## Enforcement scope

- **Rings 2–3 (`BFI035`, `BFI013`)** — `BFI035` covers all Ring 2 test assemblies and Ring 3 tool/sample/benchmark assemblies; `BFI013` covers all Ring 2 test assemblies.
- **Repository build, pipeline, and coverage gates (Checks `24.1`–`24.6`)** — Enforced continuously in `Bifrost.Architecture.Tests`, `scripts/ci/fast-gates.sh`, `scripts/ci/quality.sh`, and `scripts/ci/coverage.sh`.
- **Exceptions** — [`eng/conventions/exceptions.json`](../../../eng/conventions/exceptions.json) remains empty (`allowNew: false`).

## Rationale

Without compiler and architecture gates on verification cost, CI silently regresses: an IDE-only analyzer burns 60%+ of compiler CPU across 130+ projects, a single test spawning `dotnet build` or leaking a 30-second Kestrel `ShutdownTimeout` dominates an entire shard, static `Mono.Cecil` coverage rewriting injects polling threads into every test process, and broad `if_changed` globs trigger 16-vCPU lanes on documentation or release-metadata edits. Encoding verification budgets as first-class invariants prevents all four regressions at PR admission.

## Rule family

| Rule / Gate | Enforces | Canonical owners / entry points |
|---|---|---|
| `BFI035` | No raw `CSharpCompilation.Create` / `CreateScriptCompilation` outside `InMemoryCompilationHost` (and declared benchmark owners); no nested `dotnet build`/`msbuild`/`pack`/`publish`/`run`/`test` subprocesses outside declared verification owners | `InMemoryCompilationHost`, `AsyncResourceStack.RunProcessAsync`, declared verification owners in `scopes.json` |
| `BFI013` (tightened) | No raw `WebApplication.StopAsync` (or `IHost.StopAsync` on a `WebApplication` receiver) outside `AsyncResourceStack` | `AsyncResourceStack.StopWebApplicationAsync`, `AsyncResourceStack.ConfigureBoundedShutdown` |
| Checks `24.1`–`24.4` | Global `VSTHRD010`/`108`/`109`/`012` suppression, Ring-1-only `LvlupConfigureAwait`, non-packable `MinVerSkip`, zero file-glob `none` severities in `.editorconfig`, zero registered actions and zero initialization with a positive diagnostic control, `pack.slnf` closed-world equality, and Ring 2 test-project LOC ratchet | `VerificationCostArchitectureTests`, `eng/analyzers/vs-ide-threading.globalconfig`, `eng/release/pack.slnf` |
| Check `24.5` | Canary PR vCPU budgets, no bare `eng/**`/`docs/**`/`scripts/**` globs on `pr-large`, zero `UseSharedCompilation=false`, and ratcheted Buildkite job timeouts | `PipelineCostGuardTests`, `.buildkite/pipeline.yml`, `scripts/ci/local_pipeline.py` |
| Check `24.6` | Dynamic CLR coverage (`EnableStaticManagedInstrumentation=False`), shipping-only Cobertura module boundary, `TRX_ONLY` meta-suites, and 10s default / 25s allowlisted per-test duration ceilings | `eng/Bifrost.Coverage`, `scripts/ci/coverage-settings.xml`, `scripts/ci/slow-test-cases.tsv`, `CoverageGateTests` |

## Acceptance questions

- Does every IDE-only analyzer suppression live in a compilation-wide `.globalconfig` or `<NoWarn>` rather than per-file `.editorconfig` globs?
- Do Ring 2 tests share Roslyn metadata references via `InMemoryCompilationHost`, stop `WebApplication` hosts via `AsyncResourceStack.StopWebApplicationAsync`, and lease pre-migrated databases via `PostgresTestTemplateDatabase.LeaseFromTemplateAsync`?
- Does `eng/release/pack.slnf` match the exact packable project set, and do consumer probes reuse shared `VBCSCompiler` with a job-lived package cache?
- Do canary docs, release-metadata, and ontology-only PRs stay within their pinned CI lane and vCPU budgets, and do all test cases stay under the 10s duration ceiling (or pinned allowlist)?

## Repo-grounded checks

- `eng/Bifrost.Analyzers/BfiCatalog.cs`: `BFI035` bound to `U-24`
- `eng/Bifrost.Analyzers/scopes.json`: active enrollment of `BFI035` across Rings 2–3 and `BFI013` across Ring 2
- `tests/Bifrost.Analyzers.Tests/VerificationCostRuleTests.cs`: positive, negative, and broken-control tests for `BFI035` and tightened `BFI013`
- `tests/Bifrost.Architecture.Tests/VerificationCostArchitectureTests.cs`: Checks `24.1`–`24.4`
- `scripts/ci/test_local_pipeline.py`: Check `24.5` (`PipelineCostGuardTests`)
- `tests/Bifrost.Architecture.Tests/CoverageGateTests.cs`: Check `24.6` (`eng/Bifrost.Coverage` module boundary and duration ceilings)
- `tests/Bifrost.Architecture.Tests/DeterministicChecksTests.cs`: Checks `24.1`–`24.6`
- [`deterministic-checks.md`](deterministic-checks.md): Checks 24.1 to 24.6

## Severity guide

- **HIGH:** A diff re-enables `VSTHRD010` or `LvlupConfigureAwait` on test/tool projects, restores `dotnet pack bifrost.slnx` or `UseSharedCompilation=false`, spawns an unowned nested `dotnet build`/`test` inside a test, re-introduces raw `WebApplication.StopAsync` or `CSharpCompilation.Create` in Ring 2, or breaks a canary PR vCPU budget.
- **MEDIUM:** A test exceeds the 10s duration ceiling without a justified allowlist entry, widens a `pr-large` `if_changed` glob, or inflates a Ring 2 project past the LOC ratchet.
- **LOW:** A stale entry remains in `scripts/ci/slow-test-cases.tsv` or a probe creates an unnecessary isolated package cache outside `BIFROST_PROBE_PACKAGES_DIR`.
