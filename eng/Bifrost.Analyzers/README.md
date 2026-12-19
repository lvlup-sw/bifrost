# Bifrost.Analyzers

The internal `BFI` analyzer of DR-18. It enforces the engineering convention (U-10 to U-19) in this repository only. It is not a package, and no package contains it.

## How it loads

`Directory.Build.targets` imports `Bifrost.Analyzers.targets` for every project under `src/`. The targets file adds:

- a `ProjectReference` to `Bifrost.Analyzers.csproj` with `OutputItemType="Analyzer"`, `ReferenceOutputAssembly="false"` and `PrivateAssets="all"`, so the analyzer runs in the compiler and never enters `lib/` or the package dependencies;
- `scopes.json` and `eng/conventions/exceptions.json` as `AdditionalFiles`;
- `AD0001`, `CS8032` and `CS8034` in `WarningsAsErrors`, so an analyzer that throws, cannot be created or cannot be loaded fails the build.

A product project must not replace, remove or silence this reference. `AnalyzerWiringTests` checks that each project under `src/` evaluates the reference and both files and does not set `RunAnalyzers` or `RunAnalyzersDuringBuild` to `false`, that no project names the analyzer to opt out, that a packed product project does not contain the analyzer, that a build with a broken analyzer fails while the intact build passes, and that a probe built with `NoWarn` or a `.globalconfig` severity for a `BFI` id fails with BFI000.

## Rules

`BfiCatalog.cs` is the only source of the `BFI` ids, titles, messages, permitted alternatives and invariants. No other code quotes an id. Each message names the forbidden symbol, the correct entry point and the invariant.

| Rule | Invariant | Rejects | Keys on |
|---|---|---|---|
| BFI000 | U-10 | A missing or invalid `scopes.json` or `exceptions.json`, an active rule whose symbols do not resolve, or a source suppression of a `BFI` id | The two files and the source |
| BFI001 | U-10 | A restricted persistence symbol used outside its owner | `restrictions`: exact symbols and owner types |
| BFI004 | U-13 | An identity parameter typed as a string, an integer or a `Guid`, or a default typed identity, at a protected boundary | `boundaries` and `identityTypes` |
| BFI005 | U-16 | Ambient time or entropy in deterministic code | `deterministic` types and `symbols` |
| BFI007 | U-12 | A durable position without its evidence, discovery or recovery binding | `[DurablePositionCatalog]`, `[DurablePosition]` and `catalogs` |
| BFI009 | U-19 | A discard, `default` or catch-all arm over a closed outcome | `[ClosedOutcome]` and `closedOutcomes` |

BFI002, 003, 006, 008 and 010 are in the catalog and come in the second stack. The scope file cannot activate them.

The marker attributes are in `Markers/ConventionMarkers.cs`. A product project that declares positions or closed outcomes links that file in. The analyzer matches the attributes by their full name.

## Scope

`scopes.json` is the only switch. A rule is active for a project only when the file lists the project, by assembly name, under that rule. A rule restricts only the exact symbols, owner types and designated types that the file names. A class name, a directory, a `[GeneratedCode]` attribute or an attribute that a type applies to itself grants no exemption. A `#pragma warning disable` or a `[SuppressMessage]` for a `BFI` id is reported as BFI000. The `BFI` descriptors are not configurable, so `NoWarn` and a configured severity do not change them. The analyzer still reads the effective options of each compilation (`NoWarn`, `WarningsNotAsErrors`, rule sets, `dotnet_diagnostic.BFInnn.severity` in a `.globalconfig` or `.editorconfig`, and the category and all-analyzer severity keys) and reports each value other than `error` as BFI000, for every `BFI` id and every product project, so that no build setting can look like an opt-out. The only way to turn a rule off for an active project is a recorded exception in `eng/conventions/exceptions.json`, whose `boundary` covers the file and whose `rules` name the rule.

A scope file with an unknown rule, an unimplemented rule, an unknown property or an unknown project fails `ScopeFileTests`. In the build, the analyzer reports BFI000 for an unknown or unimplemented rule.

The file starts with BFI005 active for `Bifrost`: the planner, the portable evaluator types and the canonical codec. Pull requests 3 and 5 add the kernel stores and the server.

## Build cost

Measured on 17 December 2026 on the development host, with SDK 11.0.100 and `dotnet build bifrost.slnx -nodeReuse:false`. Each arm ran in its own fresh worktree, and the two arms alternated in ABBA order. A clean build starts without `bin/` and `obj/` and includes the restore. An incremental build follows a `touch` of `src/Bifrost/GlobalUsings.cs`.

| Build | Baseline `e919cc10` (s) | With the analyzer (s) | Change |
|---|---|---|---|
| Clean, runs | 35.8, 37.7 | 35.9, 36.9 | |
| Clean, mean | 36.8 | 36.4 | -1% |
| Incremental, runs | 8.8, 16.3, 17.4, 22.4, 15.6, 11.2, 11.0, 9.8 | 9.4, 9.9, 18.9, 29.7, 12.1, 12.2, 9.4, 10.0 | |
| Incremental, median | 13.4 | 11.0 | -18% |
| Incremental, fastest | 8.8 | 9.4 | +6% |

The host ran other builds at the same time, so single incremental runs vary by a factor of two. The medians show no cost that the noise does not hide. The fastest runs, the least disturbed, put the cost at about 6%, inside the limit. Repeat the measurement on a quiet host before a rule becomes active for a large project.

The baseline is `e919cc10`. The candidate adds this analyzer with no project in scope, so it reads the two files once for each compilation and registers no rule. The limit for this release is 10% on each measure.
