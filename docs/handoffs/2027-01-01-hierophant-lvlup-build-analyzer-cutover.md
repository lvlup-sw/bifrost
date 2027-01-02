# Upstream handoff: `Lvlup.Build` (`lvlup-sw/hierophant`) analyzer and `ConfigureAwait` build-cost cutover

**Date:** 2027-01-01
**Upstream repository:** `lvlup-sw/hierophant` (`Lvlup.Build` package, currently `2.1.0` at commit `4c8abb484990930087d32fcab3d8a9e3ab0bc8d4`)
**Paired Bifrost plan:** [`docs/plans/2027-01-01-ci-cost-and-verification-cutover.md`](../plans/2027-01-01-ci-cost-and-verification-cutover.md)
**Affected fleet consumers:** `lvlup-sw/bifrost`, `lvlup-sw/basileus`, `lvlup-sw/valkyrie`, `lvlup-sw/dynatoi`, `lvlup-sw/hierophant`

---

## 1. Context and empirical measurements

Profiling `lvlup-sw/bifrost` Release builds (`Lvlup.Build 2.1.0` on .NET 10 / .NET 11) with Roslyn `-p:ReportAnalyzer=true -v:d`, MSBuild `/clp:PerformanceSummary`, and `dotnet-trace` EventPipe CPU sampling on `VBCSCompiler` identified three fleet-wide build bottlenecks inside `Lvlup.Build`:

1. **`VSTHRD010MainThreadUsageAnalyzer` (Visual Studio VSIX COM STA UI-thread rule) enabled by default:**
   - `Lvlup.Build 2.1.0` depends on `Microsoft.VisualStudio.Threading.Analyzers 17.14.15`. While `build/Lvlup.Build.globalconfig` configures 9 general async `VSTHRD` rules, it omits Visual Studio IDE extension STA thread-affinity rules (`VSTHRD010`, `VSTHRD108`, `VSTHRD109`, `VSTHRD012`), leaving them active at their default `warning` severity across every C# compilation.
   - Measured Roslyn `ReportAnalyzer` CPU in `bifrost`:
     - `tests/Bifrost.Server.Tests`: **`52.37s` (`78.8%` of total `66.46s` analyzer CPU)** spent in `VSTHRD010` alone.
     - `src/Bifrost.Durable`: **`25.44s` (`37.9%` of total `67.19s` analyzer CPU)** spent in `VSTHRD010` alone (~`51s` when multi-targeting `net10.0;net11.0`).
     - `tests/Bifrost.Durable.Tests` (90,276 LOC): **`85.5%` of active `VBCSCompiler` analyzer CPU (`35.2%` of total compiler CPU)**.
2. **`LvlupRewriteConfigureAwait` defaulting to `true` on test, sample, benchmark, and executable projects:**
   - `build/Lvlup.Build.targets` sets `<LvlupConfigureAwait Condition="'$(LvlupConfigureAwait)' == ''">true</LvlupConfigureAwait>` unconditionally and spawns an out-of-process `<Exec Command="dotnet Lvlup.Build.ConfigureAwait.dll ..." />` (`Mono.Cecil`) after every `CoreCompile` (`118.88s` cumulative MSBuild target time across 90 projects in `bifrost`, including rewriting 90k-LOC test DLLs and PDBs that have no `SynchronizationContext`).
   - Also, line 24 (`<NoWarn Condition="'$(LvlupConfigureAwait)' == 'true' and '$(Language)' == 'C#'">$(NoWarn);VSTHRD111</NoWarn>`) stops suppressing `VSTHRD111` when a non-library project sets `LvlupConfigureAwait=false`.
3. **`suggestion` / `silent` diagnostics executing during headless CI builds:**
   - `build/Lvlup.Build.globalconfig` configures ~60 `CA*` / `SA*` rules at `suggestion` or `silent` severity. During CLI `ContinuousIntegrationBuild=true` builds where IDE code-fix lightbulbs are unused and only `warning`/`error` diagnostics can fail `TreatWarningsAsErrors=true`, Roslyn still executes every `suggestion`/`silent` analyzer across every compilation.

---

## 2. Required changes in `lvlup-sw/hierophant` (`Lvlup.Build 2.2.0`)

### 2.1 `build/Lvlup.Build.globalconfig`

1. Disable Visual Studio VSIX COM STA UI-thread rules globally (`is_global = true`, `global_level = 1`):
   ```ini
   # Visual Studio IDE / VSIX COM STA UI-thread affinity rules — not applicable to .NET server, CLI, or library code.
   dotnet_diagnostic.VSTHRD010.severity = none
   dotnet_diagnostic.VSTHRD012.severity = none
   dotnet_diagnostic.VSTHRD108.severity = none
   dotnet_diagnostic.VSTHRD109.severity = none
   ```
2. Audit `suggestion` and `silent` entries in `Lvlup.Build.globalconfig`: either ship a companion `Lvlup.Build.Ci.globalconfig` (`global_level = 2`, conditionally included in `Lvlup.Build.props` when `'$(ContinuousIntegrationBuild)' == 'true' and '$(DesignTimeBuild)' != 'true'`) that maps `silent`/`suggestion`-only rules to `none` in headless CI builds, or promote/retire dead `silent` rules directly.

### 2.2 `build/Lvlup.Build.targets` and `Lvlup.Build.ConfigureAwait`

1. Default `LvlupConfigureAwait` to `false` for non-packable test/executable projects while keeping `VSTHRD111` off on projects that do not ship as reusable libraries:
   ```xml
   <PropertyGroup>
     <LvlupConfigureAwait Condition="'$(LvlupConfigureAwait)' == '' and ('$(IsTestProject)' == 'true' or '$(IsPackable)' == 'false')">false</LvlupConfigureAwait>
     <LvlupConfigureAwait Condition="'$(LvlupConfigureAwait)' == ''">true</LvlupConfigureAwait>
     <NoWarn Condition="('$(LvlupConfigureAwait)' == 'true' or '$(IsTestProject)' == 'true' or '$(IsPackable)' == 'false') and '$(Language)' == 'C#'">$(NoWarn);VSTHRD111</NoWarn>
   </PropertyGroup>
   ```
2. Convert `LvlupRewriteConfigureAwait` from an out-of-process `<Exec Command="dotnet Lvlup.Build.ConfigureAwait.dll ..." />` invocation into an in-process MSBuild `<UsingTask>` (`Microsoft.Build.Utilities.Task`) so persistent MSBuild worker nodes reuse the JIT-compiled `Mono.Cecil` rewriter across all packable library targets without spawning 35–70 child `dotnet` processes per build.
3. Add an upstream telemetry regression test in `lvlup-sw/hierophant` running `CompilationWithAnalyzers.GetAnalysisResultAsync(logAnalyzerExecutionTime: true)` over a sample compilation with `Lvlup.Build.globalconfig` loaded, using the [cross-SDK regression contract](https://github.com/lvlup-sw/hierophant/pull/903). Check both source and packed policy. Require global suppression, an entry in `AnalyzerTelemetryInfo`, zero in every action counter and no VSTHRD010 diagnostic. Use a separate forwarding analyzer to count calls to `Initialize`. Expect zero. Enable the rule on the same sample and require initialization, registered actions and a real VSTHRD010 diagnostic. Record the raw execution ticks separately. Both .NET 10 and 11 Roslyn drivers can time descriptor discovery even when the rule is disabled.

---

## 3. Clean cutover sequence with `lvlup-sw/bifrost` (`U-23`)

1. **Immediate in `lvlup-sw/bifrost` (no wait on `Lvlup.Build 2.2.0`):**
   - `bifrost` ships `eng/analyzers/vs-ide-threading.globalconfig` (`global_level = 2`) and `<LvlupConfigureAwait Condition="'$(BifrostConventionRing)' != 'Product'">false</LvlupConfigureAwait>` in its big-bang CI cutover PR (`docs/plans/2027-01-01-ci-cost-and-verification-cutover.md`).
2. **Upon publishing `Lvlup.Build 2.2.0` from `lvlup-sw/hierophant`:**
   - Bump `<PackageVersion Include="Lvlup.Build" Version="2.2.0" />` in `lvlup-sw/bifrost/Directory.Packages.props`.
   - Delete `eng/analyzers/vs-ide-threading.globalconfig` and its `<GlobalAnalyzerConfigFiles>` item from `Directory.Build.props` in the same bump PR (`U-23` single-owner rule), while `VerificationCostArchitectureTests` (`Check 24.1` & `Check 24.2`) continues enforcing that `VSTHRD010`/`108`/`109`/`012` remain `ReportDiagnostic.Suppress` (`none`). Change the policy owner assertion to the exact imported package asset. Run the same negative and positive controls after removing the local file.
   - Evaluate the rewrite flag on every project. Retain explicit opt-in for nonpackable Product services and opt-out for any packable non-Product tools. Compare the matched Release profiles, then revert the pins, config and ownership assertions together if a gate fails.
