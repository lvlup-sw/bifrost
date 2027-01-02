# Implementation plan: Big-bang CI cost cutover and by-construction verification bounds (`U-24`)

1 January 2027 · Implementation plan (single-PR big-bang cutover) · Baseline: `main` · Companion upstream handoff: [`docs/handoffs/2027-01-01-hierophant-lvlup-build-analyzer-cutover.md`](../handoffs/2027-01-01-hierophant-lvlup-build-analyzer-cutover.md)

## 1. Objective and cutover rules

Full Buildkite PR runs currently consume **85–135 vCPU-minutes** across **18–31 minutes wall-clock**, multiplied across `gh stack` restacks (71 PR builds ran in a 5-hour window between `#535` and `#605`). Empirical profiling on a 4-vCPU, 15 GiB Linux host matching Buildkite `pr-large` proved that over **55% of CI compute** is spent on unconfigured Visual Studio IDE UI-thread analyzers (`VSTHRD010`), out-of-process `Mono.Cecil` assembly rewrites on non-product projects, 32 repeated static `Mono.Cecil` coverage instrumentation passes, 40+ background coverage tracker threads, duplicate cross-step C# compilations, over-broad `if_changed` globs, nested `dotnet build` subprocesses inside unit tests, `UseSharedCompilation=false` across 50+ consumer probes, and two 30-second ASP.NET Core shutdown-timeout stalls.

Per `U-23`, this plan executes as **one atomic, single-PR big-bang cutover** (~80 changed files, well within the 150-file PR ceiling):

- **Zero intermediate shims or backwards-compatibility toggles.** Delete superseded slow paths, redundant CI builds, static coverage rewriting, and file-glob `.editorconfig` analyzer suppressions in place.
- **Every optimization lands together with its structural lock.** Introduce architectural invariant **`U-24` (`Bounded verification cost and amortized CI`)**, Roslyn rule **`BFI035`** + tightened **`BFI013`**, closed-world `Bifrost.Architecture.Tests` analyzer/pack inventories, `test_local_pipeline.py` canary PR vCPU-budget assertions, and `eng/Bifrost.Coverage` module/duration ratchets in the same PR so regressions fail compilation or pre-merge gates by construction.
- **`eng/conventions/exceptions.json` stays empty** and zero `BFI000`–`BFI035` diagnostics are suppressed or lowered.

---

## 2. Empirical baseline and post-cutover targets

### 2.1 Measured Buildkite forensics (`#495`–`#605`) and 4-vCPU profile evidence

| Bottleneck | Empirical Evidence | Root Cause |
| --- | --- | --- |
| `VSTHRD010MainThreadUsageAnalyzer` + path-scoped `.editorconfig` `VSTHRD002`/`103` | `ReportAnalyzer` + `dotnet-trace` on `VBCSCompiler`: **`52.37s` (`78.8%` of all analyzer CPU)** on `Bifrost.Server.Tests`; **`25.44s` (`37.9%`)** on `Bifrost.Durable` (~`51s` dual-target); **`85.5%` of analyzer CPU (`35.2%` of total compiler CPU)** during `Bifrost.Durable.Tests`'s >90s solo build tail. | `Lvlup.Build 2.1.0` enables `Microsoft.VisualStudio.Threading.Analyzers` without turning off Visual Studio VSIX COM STA rules (`VSTHRD010`, `VSTHRD108`, `VSTHRD109`, `VSTHRD012`). Path globs (`[tests/**.cs]`) in `.editorconfig` force Roslyn to execute `VSTHRD002`/`103` anyway and discard diagnostics post-hoc. |
| Out-of-process `LvlupRewriteConfigureAwait` & `MinVer` on non-product projects | MSBuild `/clp:PerformanceSummary` across single-target `dotnet build bifrost.slnx` (`509.0s` wall): **`118.88s`** across 90 `dotnet Lvlup.Build.ConfigureAwait.dll` (`Mono.Cecil`) process spawns; **`21.11s`** across 87 `MinVer` git spawns. | `LvlupConfigureAwait` defaults to `true` across all 37 test projects (rewriting 90k-LOC `Bifrost.Durable.Tests.dll` + `.pdb`), 14 samples, benchmarks, and tools; `MinVer` runs on `IsPackable=false` projects. |
| Over-broad `if_changed` globs & duplicate C# builds across steps | PR `#804` (`#603`, 1 line in `eng/release/candidate.json` for a contracts tag): **`21m 57s`** across 3 `pr-large` jobs (`coverage`, `package-consumers`, `release-dry-run`). PR `#805` (`#605`, 0 `.cs` files): **`18m 27s`** across 7 jobs. Local `fast-gates.sh`: **`103s`** warm (`70.4s` in `quality.sh`). | `"eng/**"` and `"src/**"` lack `exclude` sets; `builder-api.sh` rebuilds 18 `src/` projects despite `VerifyBifrostAnalyzerProfiles` already enforcing `PublicApiAnalyzers` in `coverage`/`package-consumers`; `quality.sh` runs `dotnet run tests/Bifrost.Architecture.Tests` on every `docs/**` edit and every push; `durable-validation.sh:221` rebuilds all 90,276 LOC of `Bifrost.Durable.Tests -f net11.0` sequentially for 2 `WorkflowSymbolTests` + C# 15 union tests. |
| `dotnet pack bifrost.slnx` & `UseSharedCompilation=false` in consumer probes | `dotnet pack bifrost.slnx` compiles all 97 projects (including 37 test suites and **`26.26s`** `ResolveAspireCliBundlePaths` in `Bifrost.PrAssurance.AppHost`). Direct 4-build consumer probe A/B: **`24.85s` (`UseSharedCompilation=false`) vs `5.57s` (`shared VBCSCompiler`) = `4.46x` faster**. | `durable-validation.sh:258`, `package-consumers.sh:10`, and `eng/release/pack.sh:39` pack the full solution instead of packable projects, and `durable-validation.sh:288` sets `export UseSharedCompilation=false` across 50+ probe builds because probes delete private `packages` folders. |
| 32x `Mono.Cecil` static coverage instrumentation + 40+ polling threads | `dotnet-trace` on `Bifrost.Server.Tests --coverage`: **`99.71%` CPU for the first `18.0s`** inside `StaticManagedInstrumenter` (`Mono.Cecil.ModuleWriter.Write`), plus **`26.63%` active steady-state CPU** (`12.37%` in `Durable.Tests`) in `StaticManagedTrackerTemplate` `Thread.Sleep` polling threads. `--coverage` adds `+39.5s` (`+30.3%`) to `Bifrost.Generators.Tests`. | `scripts/ci/coverage-settings.xml` omits `<ModulePaths>` and leaves `EnableStaticManagedInstrumentation=True`, rewriting all `Bifrost*.dll` files on disk 32 separate times—including in `Bifrost.Architecture.Tests` (`45.97s`) and `Bifrost.Analyzers.Tests` (`116.98s`), which cover **0 shipping runtime lines**. |
| Nested `dotnet build` / `msbuild` inside unit tests & unshared `ReferenceManager` | `Bifrost.Tests` (`116.39s`): **2 tests** in `GateFailClosedTests` take **`72.03s + 25.09s = 97.12s` (`83.4%`)**. `Bifrost.Generators.Tests` (`169.58s`): **1 test** (`UnionPaymentConsumerPreservesCasesAcrossTargets`) takes **`55.65s` (`32.8%`)**; `CommonReferenceManager.Bind` + `ProofCatalogExport.ReadReferencedEntries` take **`12.32%`** active CPU. `Bifrost.Analyzers.Tests` (`116.98s`): 5 `AnalyzerWiringTests` = **`89.78s`** (49 child `dotnet` spawns); 5 `ScopeFileTests` = **`86.28s`**. | Subprocess builds inherit `CORECLR_ENABLE_PROFILING=1` and recompile `src/` dependencies (`GateFailClosedTests` also mutates tracked `PublicAPI.Shipped.txt` in place). `GeneratorTestHelper` calls `CSharpCompilation.Create` ~1,600 times without a seed compilation, and `EquatableOntologyProofInputs` keys `s_referencedCatalogsByAssembly` only by `AssemblyName`, thrashing under parallel tests. |
| 30s `HostOptions.ShutdownTimeout` stalls & per-test `CREATE DATABASE` churn | `Bifrost.Server.Tests` slice (`356.14s` for 307/665 tests at `155.6%` CPU — 61% idle): `ARestartWhileTheArmsRunJoinsOneTime` = **`34.18s`**, `ARestartInTheMiddleOfARollbackGoesOnWithIt` = **`33.38s`**, `FiveStoreCutover` = **`17.31s`** (`[NotInParallel]`, 6 CLI spawns), plus ~15 tests at `9.5s–12.4s`. | Exiting `await using (var first = ...)` before `release.TrySetResult()` stalls `WebApplication.StopAsync()` for ASP.NET Core's 30s default `ShutdownTimeout`; `PrivateDatabase.CreateAsync` serializes hundreds of `CREATE DATABASE ... TEMPLATE` / `DROP DATABASE ... WITH (FORCE)` calls instead of pooling databases. |

### 2.2 Target outcomes (de-duplicated)

| Workflow | Current | Post-Cutover Target | Reduction |
| --- | --- | --- | --- |
| Full `src/` + `tests/` C# PR | `19–24 min` wall / `95–125` vCPU-min | **`9.5–12 min` wall / `38–48` vCPU-min** | **~2.0x faster / ~60% cost cut** |
| Release metadata / `candidate.json` / `CHANGELOG` PR | `18.5–22 min` wall / `75–95` vCPU-min | **`1.5–4 min` wall / `3–16` vCPU-min** | **5x–12x faster / ~85–95% cost cut** |
| Docs-only PR (`docs/**`) | `3.5–5 min` wall / `8–12` vCPU-min | **`1–1.5 min` wall / `2–3` vCPU-min** | **~3.3x faster / ~75% cost cut** |
| Local pre-push (`scripts/ci/fast-gates.sh`) | `103s` warm (`>4m` cold) | **`28–33s`** (zero C# builds) | **~3.2x faster local push loop** |

---

## 3. Architectural invariant `U-24` and rule `BFI035`

### 3.1 Paired invariant catalog (`U-24`)

Add **`U-24`** across all five paired locations enforced by `tests/Bifrost.Architecture.Tests/InvariantCatalogTests.cs`:

1. **Prose specification:** `docs/architecture/invariants/U-24-bounded-verification-cost-and-amortized-ci.md` following the `Owner` / `Three answers (Construction, Compilation, Conformance)` / `Enforcement scope` / `Rule family` / `Acceptance questions` / `Repo-grounded checks` / `Severity guide` structure of `U-21`–`U-23`.
2. **Machine-readable twin:** `.remit/invariants.md` (`id: U-24`, `dimension: bounded-verification-cost`, `axis: substrate`, `cost-of-load: always-load`, `integrity-class: user`, `severity.default: blocking`, `applies-to: ["Directory.Build.*", ".editorconfig", ".buildkite/**", "eng/**", "scripts/**", "tests/**"]`).
3. **Catalog index & test roster:** Add `U-24` row to `docs/architecture/invariants/README.md`, `AGENTS.md` (#24 under Architectural Constraints), `InvariantCatalogTests.ExpectedIds` (`U-1`..`U-24`), and Checks `24.1`–`24.6` in `docs/architecture/invariants/deterministic-checks.md` + `tests/Bifrost.Architecture.Tests/DeterministicChecksTests.cs`.

### 3.2 Compile-time enforcement (`BFI035` + tightened `BFI013`)

Register **`BFI035`** (`BfiCatalog.Bfi035 = "BFI035"`, `VerificationCost`, bound to `"U-24"`) in `eng/Bifrost.Analyzers/BfiCatalog.cs`, `ConventionAnalyzer.cs`, `eng/Bifrost.Analyzers/README.md`, and `eng/Bifrost.Analyzers/scopes.json` across **all Ring 2 and Ring 3 projects**, with unit tests and broken controls in `tests/Bifrost.Analyzers.Tests/VerificationCostRuleTests.cs`:

1. **Shared Roslyn compilation host (`BFI035`):** In Ring 2 (`tests/**`), calling `CSharpCompilation.Create` or `CSharpCompilation.CreateScriptCompilation` outside canonical owner `Bifrost.Tests.Shared.InMemoryCompilationHost` is a compile error.
2. **No nested MSBuild/CLI builds in unit tests (`BFI035`):** In Ring 2 (`tests/**`), invoking `"dotnet"` (or `DOTNET_HOST_PATH`) with subcommands `build`, `msbuild`, `pack`, `publish`, `run`, or `test` is a compile error outside the exact verification owners declared under `BFI035.owners` in `scopes.json` (`Bifrost.Release.Verification.Program` and `Bifrost.Tests.PublicApi.SyntheticApiGateProbe`).
3. **Profiler-stripped, bounded child processes (`BFI013` / `BFI035`):** Every Ring 2 child process launch routes through `AsyncResourceStack.RunProcessAsync` (or `StartProcess`), which **by construction** removes `CORECLR_ENABLE_PROFILING`, `CORECLR_PROFILER`, `CORECLR_PROFILER_PATH*`, `DOTNET_STARTUP_HOOKS`, and `Microsoft_CodeCoverage_*` from `ProcessStartInfo.Environment` and enforces a mandatory `DeadlineScope` timeout. Delete ad-hoc process helpers (such as `tests/Bifrost.Analyzers.Tests/Fixtures/Cli.cs` or rewire it strictly onto `AsyncResourceStack.RunProcessAsync`).
4. **Bounded `WebApplication` stop (`BFI013`):** Extend `TestDeterminismRule` (`BFI013`)—which already bans `WebApplication.StartAsync` outside `AsyncResourceStack`—to also ban `WebApplication.StopAsync` and `IHost.StopAsync` outside `AsyncResourceStack`.

---

## 4. Big-bang implementation work breakdown (W1–W6)

Execute all six workstreams together in one clean branch and PR. Remember `AGENTS.md` Zero-Arrow (`BFI019`: max control-flow depth 2, no `//` comments inside function bodies, `[ResourcePrimitive]` for paired acquire/release, `using var` for disposables).

### W1. Build, Roslyn analyzer, and MSBuild substrate

1. **Global Visual Studio VSIX UI-thread analyzer cutover:**
   - Create `eng/analyzers/vs-ide-threading.globalconfig` with `is_global = true` and `global_level = 2`, setting Visual Studio VSIX COM STA rules `VSTHRD010`, `VSTHRD108`, `VSTHRD109`, and `VSTHRD012` to `dotnet_diagnostic.<ID>.severity = none` with rationale comments citing `U-24` and the upstream `lvlup-sw/hierophant` handoff.
   - Include `eng/analyzers/vs-ide-threading.globalconfig` unconditionally via `<GlobalAnalyzerConfigFiles>` in `Directory.Build.props` so all 97 projects skip instantiating those analyzers in `AnalyzerDriver`.
   - Remove the file-glob `[src/{...}/**.cs]` and `[tests/**.cs]` `VSTHRD002`/`VSTHRD103` sections from `.editorconfig` (lines 39–48). Instead, append `VSTHRD002;VSTHRD103` to `<NoWarn>` in `Directory.Build.targets` strictly for `BifrostConventionRing == 'Test'` (governed by `BFI013`) and the exact 12 `BFI008`-enrolled `src/` projects, so Roslyn skips running `VSTHRD002`/`103` compilation-wide rather than filtering diagnostics per syntax tree after execution.
2. **Skip `LvlupRewriteConfigureAwait` and `MinVer` outside packable product libraries:**
   - In `Directory.Build.targets` (before `VerifyBifrostAnalyzerProfiles`), set:
     - `<LvlupConfigureAwait Condition="'$(BifrostConventionRing)' != 'Product'">false</LvlupConfigureAwait>`
     - `<NoWarn Condition="'$(LvlupConfigureAwait)' == 'false'">$(NoWarn);VSTHRD111</NoWarn>` (preserving `Lvlup.Build.targets`'s `VSTHRD111` suppression when IL rewriting is disabled on tests, samples, benchmarks, and tools)
     - `<MinVerSkip Condition="'$(IsPackable)' == 'false'">true</MinVerSkip>`
   - Confirm `VerifyBifrostAnalyzerProfiles` still passes for every `BifrostConventionRing == 'Product'` project.
3. **Batch benchmark driver compilation:**
   - In `scripts/ci/dispatch-benchmarks.sh` (`build_drivers`), replace the 6-iteration `for project in ...; do dotnet build "$project" -c Release; done` loop with a single generated `$OUT/bench-drivers.slnx` built in one `dotnet build "$OUT/bench-drivers.slnx" -c Release` invocation so MSBuild compiles shared dependencies once across all 4 vCPUs.

### W2. Buildkite pipeline `if_changed`, de-duplication, `pack.slnf`, and shared probe compilation

1. **Tighten `.buildkite/pipeline.yml` `if_changed` rules:**
   - In `coverage` (`key: coverage`) and `package-consumers` (`key: package-consumers`), replace bare `"eng/**"` with `{ include: "eng/**", exclude: ["eng/release/**", "eng/licenses/**", "eng/api/**"] }`, replace bare `"src/**"` with `{ include: "src/**", exclude: ["src/**/*.md"] }`, and replace bare `"scripts/**"` in `coverage` with `{ include: "scripts/**", exclude: ["scripts/ship-public-api.py", "scripts/check-public-api-rolled.sh", "scripts/check-unshipped-against-tag.sh", "scripts/check-prose.sh", "scripts/check-licenses.py", "scripts/ci/release-dry-run.sh", "scripts/ci/docs.sh"] }`.
   - In `samples` (`key: samples`), replace bare `"src/**"` with `{ include: "src/**", exclude: ["src/**/PublicAPI/**", "src/**/*.md"] }`.
   - In `release-dry-run` (`scripts/ci/release-dry-run.sh`), inspect `eng/release/candidate.json` when changed: if `candidate.json` declares a `bifrost-contracts-v*` tag (and no product `.csproj`/`Directory.*` changed), rehearse the `bifrost-contracts` profile (`eng/release/pack.sh bifrost-contracts`) rather than packing the entire product solution.
2. **Eliminate duplicate C# builds in `builder-api` and `quality`:**
   - In `scripts/ci/builder-api.sh`, remove the 18-project `scripts/check-builder-api-stability.sh` `dotnet build` invocation (`VerifyBifrostAnalyzerProfiles` in `Directory.Build.targets` already runs `PublicApiAnalyzers` with `TreatWarningsAsErrors=true` on every packable `src/` project during `coverage` and `package-consumers`). Keep `full_history`, `check-public-api-rolled.sh`, and `check-unshipped-against-tag.sh`, and export `DOTNET_CLI_DO_NOT_BUILD=1`. Keep `scripts/check-builder-api-stability.sh` tested against a 1-file synthetic temp project in `GateFailClosedTests` so its verbatim `RS0016` remediation notice for `remit` remains locked.
   - In `scripts/ci/quality.sh`, run `python3 -I scripts/ci/workflow-vocabulary.py` (10ms pure-Python guide digest check, zero C# build) unconditionally. Only run `--check-symbols` when `eng/api/workflow-vocabulary.yml` or `scripts/ci/workflow-vocabulary.py` changed in `changed_files` *without* a `src/` or `tests/` change that already runs `Bifrost.Architecture.Tests` in `coverage`. `scripts/ci/fast-gates.sh` never invokes `dotnet build` or `dotnet run`.
   - In `scripts/ci/conventions.sh`, run `tools/conventions/typescript/tests/comment-placement-dotnet.py` only when `.config/dotnet-tools.json`, `tools/conventions/**`, `verification/policy/**`, or `scripts/ci/conventions.sh` changed.
3. **Extract `tests/Bifrost.Durable.Net11.Tests` to eliminate the 90,276-LOC `-f net11.0` rebuild:**
   - Create `tests/Bifrost.Durable.Net11.Tests/Bifrost.Durable.Net11.Tests.csproj` with `<BifrostMultiTarget Condition="'$(HasNet11Sdk)' == 'true'">true</BifrostMultiTarget>` and move `tests/Bifrost.Durable.Tests/WorkflowSymbolTests.cs` plus the `#if NET11_0_OR_GREATER` C# 15 payment-union persistence tests from `WorkflowCoordinatorTests.AuthoringParity.cs` into it.
   - Enroll `Bifrost.Durable.Net11.Tests` in `bifrost.slnx`, `eng/Bifrost.Analyzers/scopes.json` (under every Ring 2 rule: `BFI013`, `BFI019`, `BFI020`, `BFI032`, `BFI035`), `RepositoryEnrollmentInventoryTests.cs` (`Ring2: 42 -> 43`, `tracked: 131 -> 132`), and `scripts/ci/coverage.sh` (`PROJECTS` + `LANE_DURABLE`).
   - In `scripts/ci/durable-validation.sh` (lines 216–224), delete `dotnet build tests/Bifrost.Durable.Tests -c Release -p:BifrostMultiTarget=true -f net11.0` and run the already-compiled `dotnet tests/Bifrost.Durable.Net11.Tests/bin/Release/net11.0/Bifrost.Durable.Net11.Tests.dll` directly.
4. **Pack only packable projects via `eng/release/pack.slnf`:**
   - Create `eng/release/pack.slnf` referencing `bifrost.slnx` and listing exclusively the packable `src/*/*.csproj` and `templates/Bifrost.Templates/Bifrost.Templates.csproj` projects (zero `tests/`, `samples/`, `benchmarks/`, or `IsPackable=false` `eng/` projects).
   - Replace `dotnet pack bifrost.slnx` with `dotnet pack eng/release/pack.slnf` in `scripts/ci/durable-validation.sh:258`, `scripts/ci/package-consumers.sh:10`, and `eng/release/pack.sh:39` (with `dotnet restore eng/release/pack.slnf` in `pack.sh:38`).
5. **Enable shared `VBCSCompiler` across all consumer probes:**
   - In `scripts/ci/durable-validation.sh`, remove `export UseSharedCompilation=false` (line 288). Create one job-lived directory `export BIFROST_PROBE_PACKAGES_DIR="$work/shared-probe-packages"` before launching the 5 parallel consumer lanes, and add `dotnet build-server shutdown >/dev/null 2>&1 || true` to `durable-validation.sh`'s `cleanup()` trap before `rm -rf -- "$work"`.
   - Update the 8 probe scripts (`scripts/verify-generator-consumer-build.sh`, `scripts/verify-basileus-smoke.sh`, `scripts/verify-bifrost-role-packages.sh`, `scripts/verify-bifrost-primitive-roles.sh`, `scripts/verify-bifrost-queue.sh`, `scripts/verify-bifrost-one-job.sh`, `scripts/ci/installed-schema-archives.sh`, `scripts/ci/installed-durable-worker.sh`, and `scripts/ci/recovery-hook.sh`) to restore into `"${BIFROST_PROBE_PACKAGES_DIR:-$probe/packages}"` (preserving a separate subdirectory only for NativeAOT RID-specific restore if required by `verify-bifrost-queue.sh` / `verify-bifrost-role-packages.sh`, still inside `$work` so it outlives `VBCSCompiler`).
6. **De-duplicate Node 22 TypeScript compilation in `scripts/ci/contracts.sh`:**
   - Run full `npm test` (`conventions:check` + `tsc` build + `node --test`) once under Node 24, then run `node --test 'test/**/*.test.js'` under Node 22 against the already-compiled `contracts/sdk/dist/` output.

### W3. Coverage collector cutover (`coverage-settings.xml`, `coverage.sh`, `eng/Bifrost.Coverage`)

1. **Eliminate `Mono.Cecil` static binary rewriting and tracker polling threads:**
   - Update `scripts/ci/coverage-settings.xml` to add:
     - `<EnableStaticManagedInstrumentation>False</EnableStaticManagedInstrumentation>` (uses dynamic CLR JIT profiling with zero upfront `Mono.Cecil` disk rewrite and zero background `StaticManagedTrackerTemplate` `Thread.Sleep` polling threads).
     - Strict `<ModulePaths>`:
       - `<Include><ModulePath>.*[\\/]Bifrost(\.[A-Za-z0-9]+)*\.dll$</ModulePath></Include>`
       - `<Exclude>` matching `.*\.Tests\.dll$`, `.*Bifrost\.Analyzers\.dll$`, `.*Bifrost\.Coverage\.dll$`, `.*Bifrost\.Release\.dll$`, and `.*Probe\.dll$`.
2. **Skip coverage instrumentation on zero-runtime-coverage meta-suites:**
   - In `scripts/ci/coverage.sh`, run `Bifrost.Architecture.Tests` and `Bifrost.Analyzers.Tests` with `--report-trx` only (no `--coverage` flags), and update `batch_entries` + `eng/Bifrost.Coverage/Program.cs` (`batch` command) to support `TRX_ONLY` entries (verifying non-zero executed/passed TRX counts without requiring a Cobertura XML file) and delete the `--allow-empty` hack.

### W4. Canonical Roslyn test host, subprocess elimination, and generator proof cache fix

1. **Canonical `InMemoryCompilationHost` (`tests/Shared/InMemoryCompilationHost.cs`):**
   - Create `InMemoryCompilationHost` in `tests/Shared/` (linked into `Bifrost.Generators.Tests`, `Bifrost.Analyzers.Tests`, and `Bifrost.Ontology.Generators.Tests`) holding:
     - Lazy, deterministic, sorted `ImmutableArray<MetadataReference>` matrices (core runtime references vs. full host references, loaded once per process with zero per-test `Directory.EnumerateFiles` or `File.Exists` scans).
     - Static seed `CSharpCompilation` instances (`SeedCoreCompilation`, `SeedHostCompilation`) so every test clones via `.WithAssemblyName(...).WithOptions(...).AddSyntaxTrees(...)`, sharing Roslyn's `ReferenceManager` in $O(1)$.
   - Rewire `GeneratorTestHelper` (`tests/Bifrost.Generators.Tests/Fixtures/GeneratorTestHelper.cs`), `AnalyzerHarness` (`tests/Bifrost.Analyzers.Tests/Fixtures/AnalyzerHarness.cs`), and `Bifrost.Ontology.Generators.Tests` compilation helpers onto `InMemoryCompilationHost`.
   - In `GeneratorTestHelper.RunGeneratorWithValidInput`, drop the redundant pre-generator `compilation.GetDiagnostics()` semantic bind pass when `outputCompilation.GetDiagnostics()` already validates both authored and generated trees (keep `GetInputCompilationDiagnostics` only for tests that explicitly call it).
2. **Fix `EquatableOntologyProofInputs` reference-hash cache thrashing:**
   - In `src/Bifrost.Generators/Proof/EquatableOntologyProofInputs.cs` (`GetReferencedCatalogsMemoized` and `GetLocalCatalogMemoized`), key the memo dictionary by `(stamp.AssemblyName, stamp.ReferenceHash)` instead of `stamp.AssemblyName` alone, and evict only the oldest entry instead of calling `.Clear()` when reaching capacity (raise capacity from 32 to 128). This eliminates repeated `ProofCatalogExport.ReadReferencedEntries` PE attribute scans across parallel generator tests and multi-target `VBCSCompiler` builds.
3. **Eliminate the 4 unit-test subprocess/disk hotspots:**
   - **`GateFailClosedTests.cs` (`tests/Bifrost.Tests/PublicApi/GateFailClosedTests.cs`, `97.12s -> ~3s`):** Stop mutating tracked `src/Bifrost/PublicAPI/*/PublicAPI.Shipped.txt` and `src/Bifrost.Ontology/PublicAPI/*/PublicAPI.Shipped.txt` in place. Extract a dedicated owner `SyntheticApiGateProbe` that generates a 1-file packable synthetic project in a temp directory importing the repository's `PublicApiAnalyzers` profile, verifies `scripts/check-builder-api-stability.sh` fails closed on synthetic `RS0016` drift with the byte-for-byte `REMEDIATION` string and passes when restored (via `AsyncResourceStack.RunProcessAsync` with profiler env vars stripped), and pair it with an in-process XML/file test proving `src/Bifrost` and `src/Bifrost.Ontology` enable `VerifyBifrostAnalyzerProfiles` and ship non-empty `PublicAPI.Shipped.txt` baselines.
   - **`ServiceDeclarationTests.Unions.cs` (`UnionPaymentConsumerPreservesCasesAcrossTargets`, `55.65s -> ~3.5s`):** Replace `<ProjectReference Include="$(Repo)/src/..." AdditionalProperties="RunAnalyzers=false" />` in the temp `Probe.csproj` with direct `<Reference>` items pointing to the already-compiled `src/{Bifrost,Bifrost.Contracts,Bifrost.Platform.Contracts}/bin/$(Configuration)/$(TargetFramework)/*.dll` and `<Analyzer Include="$(Repo)/src/Bifrost.Generators/bin/$(Configuration)/netstandard2.0/Bifrost.Generators.dll" />`, executed via `AsyncResourceStack.RunProcessAsync`.
   - **`AnalyzerWiringTests.cs` (`89.78s -> ~8s`):** Replace the 41 parallel `dotnet msbuild "<project>" -getItem:...` process spawns across `EveryProductProjectEvaluatesTheAnalyzerReferenceAndTheConfiguration` and `Ring2AndRing3ProjectsEvaluateAnalyzerReferenceAndRingProperty` with a single batched MSBuild invocation (a generated diagnostic `.proj` using `<MSBuild Projects="@(TargetProjects)" Targets="..." />` writing one JSON/TSV manifest in 1 process, or in-process `Microsoft.Build.Evaluation.ProjectCollection`). Consolidate the negative `Probe.csproj` control builds onto prebuilt references via `AsyncResourceStack.RunProcessAsync`.
   - **`ScopeFileTests.cs` (`86.28s -> ~4s`):** Cache `DurableSources()`, `ServerSources()`, `WorkflowPathSources()`, and `RepositoryTables()` in `static readonly Lazy<...>` fields (sources on disk are immutable during test execution) and precompile the `(declaration, inSpace)` `Regex` pair once per `owner` string (`RegexOptions.Compiled | RegexOptions.CultureInvariant`) instead of allocating `new Regex(...)` inside `FilesDeclaring` on every call.

### W5. `Bifrost.Server.Tests` fail-fast shutdown and pooled PostgreSQL database leasing

1. **Fail-fast `WebApplication` lifecycle in `AsyncResourceStack` (`tests/Shared/AsyncResourceStack.WebApp.cs`):**
   - Add `ShutdownMode { GracefulBounded, SimulatedCrash }` and `AsyncResourceStack.StopWebApplicationAsync(WebApplication app, ShutdownMode mode = ShutdownMode.GracefulBounded, TimeSpan? timeout = null)`.
   - Under `GracefulBounded` (the default), configure `HostOptions.ShutdownTimeout = TimeSpan.FromSeconds(2)` on test hosts and pass a 2-second `DeadlineScope` token to `app.StopAsync`, failing the test loudly if a host leaks an uncancelled request instead of hanging silently for 30 seconds.
   - Under `SimulatedCrash`, cancel pending worker/host request tokens immediately and stop with an already-canceled token (`<5ms`).
   - Route `RunningApp.DisposeAsync` in `Bifrost.Server.Tests` (`BifrostServerTests.cs`, `ServerDeploymentRegistryTests*.cs`, `ServerRecoveryAndSoakTests.cs`) through `AsyncResourceStack.StopWebApplicationAsync`, and fix `ARestartWhileTheArmsRunJoinsOneTime` (`34.18s`) and `ARestartInTheMiddleOfARollbackGoesOnWithIt` (`33.38s`) to use `ShutdownMode.SimulatedCrash` / release blocked worker latches cleanly on crash teardown.
   - Shorten `StartPortableHostAsync` / `StartRetryHostAsync` recovery sweep and step-lease defaults in restart tests from `2s–10s` down to `250ms–500ms` (or SQL lease-expiry advancement via `RunGatedFixtureWrite`) where real-clock multi-second waits are not the subject under test.
2. **Pooled `TRUNCATE`-reset database leasing (`tests/Shared/PostgresTestTemplateDatabase.cs` & `tests/Bifrost.Server.Tests/ServerTemplateDatabase.cs`):**
   - Add `PostgresTestTemplateDatabase.LeaseFromTemplateAsync` returning a `[ResourcePrimitive]` `LeasedTestDatabase` (`IAsyncDisposable`).
   - First-time creation clones from the pre-migrated template database **outside** any global mutex once the template exists (`entry.Gate` protects only one-time template initialization, never subsequent `CREATE DATABASE ... TEMPLATE` clones!).
   - On `DisposeAsync`, `LeasedTestDatabase` clears Npgsql pools, resets sequences/tables in `bifrost_*` schemas via one fast dynamic `TRUNCATE ... RESTART IDENTITY CASCADE` command (dropping and discarding the DB only if extra user schemas/roles were created or cleanup fails), and returns the clean database to a `ConcurrentBag` keyed by `(adminConnection, templateKey)`.
   - Switch `PrivateDatabase.CreateAsync` in `Bifrost.Server.Tests` onto `LeaseFromTemplateAsync`; keep `PrivateDatabase.CreateEmptyAsync` / `CreateIsolatedDdlDatabaseAsync` for upgrade/DDL/role-mutation tests, and drop leased databases in `PostgresTestTemplateDatabase.DropAllTemplatesAsync` (`[After(HookType.Assembly)]`).
   - In `BifrostServerTests.UpgradeAndFailoverQualification.cs` (`FiveStoreCutover`), invoke `SchemaMigrator` in-process for the 4 store cutovers while keeping 1 CLI invocation (or `schema-migrations`) for the CLI refusal contract.

### W6. By-construction conformance gates (`Bifrost.Architecture.Tests`, `test_local_pipeline.py`, `eng/Bifrost.Coverage`)

1. **`tests/Bifrost.Architecture.Tests/VerificationCostArchitectureTests.cs` (`Checks 24.1`–`24.4`):**
   - **Check 24.1 (Analyzer & MSBuild target roster):** Evaluate representative Ring 1 (`src/Bifrost.Durable`) and Ring 2 (`tests/Bifrost.Server.Tests`) projects and assert: (a) `VSTHRD010`, `VSTHRD108`, `VSTHRD109`, and `VSTHRD012` resolve to effective global `ReportDiagnostic.Suppress` (`none`), (b) `LvlupConfigureAwait` is `true` on Ring 1 and `false` on Rings 2–3, (c) `MinVerSkip` is `true` whenever `IsPackable == false`, and (d) `.editorconfig` contains zero file-glob `dotnet_diagnostic.*.severity = none` entries (all `none` severities must live in `is_global = true` `.globalconfig` files or `<NoWarn>`).
   - **Check 24.2 (analyzer suppression)** Run `CompilationWithAnalyzers.GetAnalysisResultAsync` with timing enabled on a known main-thread violation using the evaluated threading analyzer and global configuration. Assert zero actions across every counter, zero initialization through a forwarding probe and no VSTHRD010 diagnostic. Require actions, initialization and a real diagnostic with the rule enabled. Record raw execution ticks separately for comparison because they include descriptor discovery.
   - **Check 24.3 (`pack.slnf` closed-world equality):** Parse `eng/release/pack.slnf`, `bifrost.slnx`, and `eng/release/roster.json`; assert `pack.slnf` equals the exact set of `.csproj` files in `bifrost.slnx` with `IsPackable != false`, contains every package in `roster.json`, contains zero `tests/`, `samples/`, or `benchmarks/` projects, and assert zero scripts in `scripts/` or `eng/` contain `dotnet pack bifrost.slnx`.
   - **Check 24.4 (Test-suite sharding & LOC ceiling):** Assert no single Ring 2 test project exceeds the pinned source-line ratchet ceiling (preventing `Bifrost.Durable.Tests` from growing further and forcing new test growth into domain-sharded test assemblies).
2. **`scripts/ci/test_local_pipeline.py` (`Check 24.5` — Canary PR vCPU-budget matrix & script invariants):**
   - Add `PipelineCostGuardTests` (running without `PyYAML` via `local_pipeline.py`'s built-in parser if needed, or alongside `RepositoryPipelineTests` — ensure a stdlib-only parser path in `local_pipeline.py` runs in `quality.sh` even when `PyYAML` is absent!):
     - Assert `docs/operations/local-ci.md` triggers **0 `pr-large` jobs** and $\le 4$ total vCPUs (`docs` + `quality` only).
     - Assert `eng/release/candidate.json` and `CHANGELOG.md` trigger **0 `coverage`, `package-consumers`, or `samples` jobs**.
     - Assert `src/Bifrost.Ontology/OntologyGraph.cs` triggers **0 `schema-migrations`, `dispatch-benchmarks`, `queue-mutations`, or `release-dry-run` jobs**.
     - Assert no `queue: pr-large` step in `.buildkite/pipeline.yml` contains bare `"eng/**"`, `"docs/**"`, or `"scripts/**"` without an `exclude` list.
     - Assert zero occurrences of `UseSharedCompilation=false` in `scripts/` and `.buildkite/`.
   - Ratchet `timeout_in_minutes` in `.buildkite/pipeline.yml`: `coverage` `45 -> 22`, `package-consumers` `30 -> 18`, `release-dry-run` `30 -> 18`, `builder-api` `20 -> 5`, `samples` `15 -> 10`.
3. **`eng/Bifrost.Coverage/Program.cs` (`Check 24.6` — Cobertura module boundary & per-test duration ceiling):**
   - In `CheckCoverage`: fail closed if any `<package name="...">` is not a shipping `src/` assembly (`*.Tests`, `Bifrost.Analyzers`, `Probe*`, `JasperFx*`, `Wolverine*`, `Marten*`, `Weasel*`, `Npgsql*` are rejected before `reportgenerator` merge).
   - In `CheckProject`: parse every `<UnitTestResult duration="..." testName="...">`, print the top 5 slowest tests per project, and fail closed if any single test exceeds **`00:00:10`** (`10.0s`) unless its exact test name is listed in `scripts/ci/slow-test-cases.tsv` (which caps intentional lock-wait/soak cases at **`25.0s`** and fails on stale/unused entries, matching `lock-wait-cases.tsv`). Add unit tests for both gates.

---

## 5. Verification protocol before opening the PR

1. **Fast gates (must finish in `<35s` warm with zero C# builds):**
   ```bash
   bash scripts/ci/fast-gates.sh
   ```
2. **Clean restore & full Release build + analyzer telemetry audit:**
   ```bash
   dotnet restore bifrost.slnx
   dotnet build bifrost.slnx -c Release --no-restore /clp:PerformanceSummary
   dotnet build tests/Bifrost.Server.Tests/Bifrost.Server.Tests.csproj -c Release --no-restore --no-dependencies --no-incremental -p:ReportAnalyzer=true -v:d | grep -E "Total analyzer execution time:|VSTHRD010"
   ```
   Confirm check 24.2 passes, `LvlupRewriteConfigureAwait` runs on the 35 Ring 1 projects only (0 runs on Rings 2–3), and `dotnet pack eng/release/pack.slnf` packs only packable projects.
3. **Rule, architecture, and unit test suites:**
   ```bash
   dotnet run --project tests/Bifrost.Architecture.Tests/Bifrost.Architecture.Tests.csproj -c Release --no-build
   dotnet run --project tests/Bifrost.Analyzers.Tests/Bifrost.Analyzers.Tests.csproj -c Release --no-build
   dotnet run --project tests/Bifrost.Generators.Tests/Bifrost.Generators.Tests.csproj -c Release --no-build
   dotnet run --project tests/Bifrost.Tests/Bifrost.Tests.csproj -c Release --no-build
   ```
   Confirm `Bifrost.Tests` completes in `<25s`, `Bifrost.Analyzers.Tests` in `<45s`, and `Bifrost.Generators.Tests` in `<90s`.
4. **PostgreSQL runtime, coverage gate, and consumer probes:**
   ```bash
   eval "$(scripts/ci/test-services.sh)"
   # Run Bifrost.Server.Tests, Bifrost.Durable.Net11.Tests, Bifrost.Durable.Tests representative/full lanes under coverage-settings.xml,
   # then validate TRX + Cobertura budgets through eng/Bifrost.Coverage and run verify-generator-consumer-build.sh with shared VBCSCompiler.
   bash scripts/ci/test-services.sh down
   ```
5. **PR conventions:**
   - Note that touching `docs/architecture/invariants/` makes this a **priority PR** (triggers CodeRabbit review). Also note Buildkite's policy in `.buildkite/pipeline.yml` lines 3–9: `lvlup-sw/.github` reads `.buildkite/pipeline.yml` from `main` during the PR and runs modified pipeline steps as a `soft_fail` preview until merged to `main`.
   - Follow `.agents/skills/write-pr/SKILL.md` and the five headings of `.github/PULL_REQUEST_TEMPLATE.md` in Simple English. Do not post `/bk`.
