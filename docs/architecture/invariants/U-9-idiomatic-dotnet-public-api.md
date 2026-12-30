# U-9: The public API follows .NET conventions, and every shipped member is tracked

Every public member of a packable `src/` project follows the Framework Design Guidelines and the Microsoft.Extensions patterns for dependency injection, options, hosting and logging. A .NET developer who has never seen Bifrost should be able to guess how to register, configure and call it.

That rule is only checkable if the public surface is known. So every packable project tracks its whole public surface in `PublicAPI/<tfm>/PublicAPI.Shipped.txt` and `PublicAPI.Unshipped.txt` with nullable annotations, and source-generated code stays out of that surface. A public change without a baseline line fails the build (RS0016/RS0017). The records that `Bifrost.Contracts` generates from TypeSpec are public API, so its baselines list them: the schema diff does not see a break that is only in C#, such as a renamed record parameter.

Bifrost has no external consumers yet, so a convention fix is a clean break: change the shape, update the baseline and the CHANGELOG, and do not keep the old member behind `[Obsolete]`.

The audit method and the domains (D1–D11) are in [the API audit design](../../designs/2026-12-08-idiomatic-api-audit.md). Four gates enforce this invariant, and removing one is a change to this file:

1. **Complete baselines.** Checks 9.1 to 9.4 below, plus RS0016/RS0017 in the build.
2. **Stock analyzer profile.** `LvlupPublicApiConventions` loads the Lvlup.Build Design and Naming rules, RS0026 and RS0027, the public API analyzer and both baseline files for each packable library. `TreatWarningsAsErrors` makes warnings fail the build. The local profile records the reasons for Bifrost's five CA exceptions.
3. **Baseline checks.** Checks 9.5 to 9.11 read the current API from every baseline pair.
4. **Review.** [The API review checklist](../api-review-checklist.md), organized by the FDG chapters, used on every PR that changes a `PublicAPI.Unshipped.txt`, starting from the compiled scenarios in `tests/Bifrost.Scenarios`. The `api-audit` skill applies it to the whole surface before each minor release.

The release roster (`eng/release/roster.json`) must name every packable project in the solution, which `ReleaseRosterTests` checks, so a tracked surface is also a shipped one.

## Workflow operations

The [shared vocabulary](../../../eng/api/workflow-vocabulary.yml) connects each concept to its receiver, canonical member and return shape. It also lists existing differences with reasons and migration decisions. Keep declarations synchronous under [U-4](U-4-concrete-dsl-nomenclature.md). Use `Async` for asynchronous operations, including streams, and put `cancellationToken` last. Use `Add*` and `Use*` for registration. Standard .NET interface implementations keep their prescribed names.

[WorkflowOperationVocabularyTests](../../../tests/Bifrost.Architecture.Tests/WorkflowOperationVocabularyTests.cs) checks the current symbol inventory on both targets, including extensions and shipped exceptions. [WorkflowVocabularyTests](../../../tests/Bifrost.Architecture.Tests/WorkflowVocabularyTests.cs) verifies the guide comes from the current table. Run `python3 scripts/ci/workflow-vocabulary.py --write` after editing the table. Fast gates and Buildkite both run the complete rendering check through `scripts/ci/quality.sh`. Review admission, transaction ownership, authorization and cancellation semantics using [N5](../api-review-checklist.md#1-naming).

## Acceptance questions

- Does the diff add a packable project without `PublicAPI/net10.0` and `PublicAPI/net11.0` baselines and the analyzer supplied by Lvlup.Build?
- Does it silence RS0016, RS0017, RS0026, RS0027, RS0036, RS0037 or RS0041, through `NoWarn`, a global analyzer config, an `.editorconfig` section or a `#pragma`?
- Does it add a public `JsonSerializerContext` or another source-generated public type, so generated members enter the baseline?
- Does it add a `~` (oblivious) line to a baseline?
- For a new public seam: which BCL, Microsoft.Extensions or ecosystem API does it mirror (Npgsql's `AddNpgsqlDataSource`, `IHttpClientFactory`, `ChatClientBuilder`), and do its parameter shapes and names match?
- For a new registration method or options type: does it follow D3 and D4 of the audit design (returns its receiver, `Action<TOptions>` configuration, parameterless options with settable properties, validation at startup)?
- Does it keep an old shape behind `[Obsolete]` instead of replacing it?

## Repo-grounded checks

- `27` packable `src/` libraries, each with `PublicAPI/net10.0` and `PublicAPI/net11.0` baselines and one analyzer supplied by Lvlup.Build (check 9.1). The package excludes .NET tools and non-packable projects
- No `src/` project silences a PublicAPI tracking or overload rule (check 9.2)
- `src/Bifrost` tracks its whole public surface (about 3,300 lines). The allowlist scoping (`PublicApi.globalconfig` plus `src/Bifrost/.editorconfig`) was removed
- `src/Bifrost/Services/Scheduling/ScheduleOccurrenceCalculator.cs`: `ScheduleJsonContext` is `internal`; `src/Bifrost.Durable/Workflow/Supervisor/HttpIsolatedWorkerLauncher.cs`: `SupervisorWireContext` is `internal` (check 9.3)
- No `~` line in any baseline (check 9.4)
- Every public `CancellationToken` parameter is named `cancellationToken` and comes last or just before a `params` array (check 9.5)
- Every `Add*`/`Use*` registration on `IServiceCollection` or `WolverineOptions` takes `Action<TOptions>`, and each options type it configures has a parameterless constructor and no `init`-only property (check 9.6)
- Every public extension method extends a Bifrost type or a reviewed receiver (check 9.7)
- Every public method taking `string connectionString` has a `Func<IServiceProvider, NpgsqlDataSource>` overload (check 9.8)
- No public member takes caller-info parameters except `HostConfigurationSource.CSharp` (check 9.9)
- No configuration input has a constructor with adjacent same-typed primitive parameters, apart from the listed always-valid values (check 9.10)
- No public extension method takes two adjacent same-typed primitive parameters, apart from the listed upstream shapes (check 9.11)
- Every README block marked `<!-- snippet: name -->` equals the compiled scenario it names (`ReadmeSnippetTests`)
- `VerifyBifrostAnalyzerProfiles` checks the evaluated compiler inputs in `Directory.Build.targets`. `eng/analyzers/api-conventions.globalconfig` holds only the Bifrost exceptions.

## Cross-cutting overlap

**axiom_overlap:** `DIM-3` (primary, Contracts — the public surface is the consumer contract) · `DIM-6` (Architecture — seams and extension points) · `DIM-8` (Prose — names follow the platform's vocabulary)

## External grounding

- [.NET Framework Design Guidelines](https://learn.microsoft.com/dotnet/standard/design-guidelines/)
- [Options pattern guidance for .NET library authors](https://learn.microsoft.com/dotnet/core/extensions/options-library-authors)
- [Dependency injection guidelines](https://learn.microsoft.com/dotnet/core/extensions/dependency-injection-guidelines)
- [PublicApiAnalyzers](https://github.com/dotnet/roslyn-analyzers/blob/main/src/PublicApiAnalyzers/PublicApiAnalyzers.Help.md)

## Severity guide

- **HIGH:** A packable project ships without a baseline, a PublicAPI rule is silenced, or a public seam blocks a supported host configuration (the S1 class in the audit design, such as a credential seam that takes only a connection string).
- **MEDIUM:** A public shape that works but is not idiomatic (S2): an options type with constructor parameters, a registration method that throws on a second call, an extension on a contract type instead of its builder.
- **LOW:** Naming and convention drift with no behavioral effect (S3).

## Worked example

**Violation:**

```csharp
public sealed class QuartzWakeOptions(string service, string connectionString)
{
    public string Service { get; } = service;
    public Action<IServiceProvider, NpgsqlDataSourceBuilder>? ConfigureDataSource { get; init; }
    public Func<IServiceProvider, NpgsqlDataSource>? DataSourceFactory { get; init; }
}

public static IServiceCollection AddBifrostQuartzWake(this IServiceCollection services, QuartzWakeOptions options)
{
    if (options.ConfigureDataSource is not null && options.DataSourceFactory is not null)
    {
        throw new ArgumentException("Set either ConfigureDataSource or DataSourceFactory, not both.", nameof(options));
    }

    services.AddSingleton(options);
    // ...
}
```

`Configure`, `BindConfiguration` and `IOptionsMonitor` cannot populate the options, validation runs at registration, and the two exclusive data-source choices differ from how `Bifrost.Durable` spells the same seam.

**Fix (as shipped in #433):**

```csharp
public sealed class QuartzWakeOptions
{
    public string Service { get; set; } = string.Empty;
    public string ConnectionString { get; set; } = string.Empty;
    public Action<IServiceProvider, NpgsqlDataSourceBuilder>? ConfigureDataSource { get; set; }
    public Func<IServiceProvider, NpgsqlDataSource>? DataSourceFactory { get; set; }
    public TimeSpan WakeInterval { get; set; } = TimeSpan.FromSeconds(1);
    // ...
}

public static IServiceCollection AddBifrostQuartzWake(
    this IServiceCollection services, Action<QuartzWakeOptions> configure);
```

The options type has a parameterless constructor and settable properties, so the host sets them in one callback, the way `AddNpgsqlDataSource` and `AddHttpClient` are configured. The registration runs the callback once and validates the result before it returns, so a bad value fails at startup with the parameter that caused it. Checks 9.6 and 9.8 keep the shape from drifting back.
