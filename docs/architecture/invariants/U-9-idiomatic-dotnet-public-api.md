# U-9: The public API follows .NET conventions, and every shipped member is tracked

Every public member of a packable `src/` project follows the Framework Design Guidelines and the Microsoft.Extensions patterns for dependency injection, options, hosting and logging. A .NET developer who has never seen Bifrost should be able to guess how to register, configure and call it.

That rule is only checkable if the public surface is known. So every packable project tracks its whole public surface in `PublicAPI/<tfm>/PublicAPI.Shipped.txt` and `PublicAPI.Unshipped.txt` with nullable annotations, and generated code stays out of that surface. A public change without a baseline line fails the build (RS0016/RS0017).

Bifrost has no external consumers yet, so a convention fix is a clean break: change the shape, update the baseline and the CHANGELOG, and do not keep the old member behind `[Obsolete]`.

The audit method and the domains (D1–D11) are in [the API audit design](../../designs/2026-12-08-idiomatic-api-audit.md). Four gates enforce this invariant, and removing one is a change to this file:

1. **Complete baselines.** Checks 9.1 to 9.4 below, plus RS0016/RS0017 in the build.
2. **Stock analyzer profile.** `eng/analyzers/api-conventions.globalconfig` turns on about 50 CA rules for every packable `src/` library, and `TreatWarningsAsErrors` makes them errors.
3. **Baseline checks.** Checks 9.5 to 9.8 read the current API from every baseline pair.
4. **Review.** [The API review checklist](../api-review-checklist.md), used on every PR that changes a `PublicAPI.Unshipped.txt`.

The release roster (`eng/release/roster.json`) must name every packable project in the solution, which `ReleaseRosterTests` checks, so a tracked surface is also a shipped one.

## Acceptance questions

- Does the diff add a packable project without `PublicAPI/net10.0` and `PublicAPI/net11.0` baselines and a `Microsoft.CodeAnalysis.PublicApiAnalyzers` reference?
- Does it silence RS0016, RS0017, RS0036, RS0037 or RS0041, through `NoWarn`, a global analyzer config, an `.editorconfig` section or a `#pragma`?
- Does it add a public `JsonSerializerContext` or another source-generated public type, so generated members enter the baseline?
- Does it add a `~` (oblivious) line to a baseline?
- For a new public seam: which BCL, Microsoft.Extensions or ecosystem API does it mirror (Npgsql's `AddNpgsqlDataSource`, `IHttpClientFactory`, `ChatClientBuilder`), and do its parameter shapes and names match?
- For a new registration method or options type: does it follow D3 and D4 of the audit design (returns its receiver, `Action<TOptions>` configuration, parameterless options with settable properties, validation at startup)?
- Does it keep an old shape behind `[Obsolete]` instead of replacing it?

## Repo-grounded checks

- `17` packable `src/` libraries, each with `PublicAPI/net10.0` and `PublicAPI/net11.0` baselines and the analyzer reference (check 9.1). The exemptions are dotnet tools (`Bifrost.Schema.Tool`) and `contracts/`, whose records are generated from TypeSpec and gated by `contracts-schema-diff.mjs`
- No `src/` project silences a PublicAPI tracking rule (check 9.2)
- `src/Bifrost` tracks its whole public surface (about 3,300 lines). The allowlist scoping (`PublicApi.globalconfig` plus `src/Bifrost/.editorconfig`) was removed
- `src/Bifrost/Services/Scheduling/ScheduleOccurrenceCalculator.cs`: `ScheduleJsonContext` is `internal`; `src/Bifrost.Durable/Workflow/Supervisor/HttpIsolatedWorkerLauncher.cs`: `SupervisorWireContext` is `internal` (check 9.3)
- No `~` line in any baseline (check 9.4)
- Every public `CancellationToken` parameter is named `cancellationToken` and comes last or just before a `params` array (check 9.5)
- Every `Add*`/`Use*` registration on `IServiceCollection` or `WolverineOptions` takes `Action<TOptions>`, and each options type it configures has a parameterless constructor and no `init`-only property (check 9.6)
- Every public extension method extends a Bifrost type or a reviewed receiver (check 9.7)
- Every public method taking `string connectionString` has a `Func<IServiceProvider, NpgsqlDataSource>` overload (check 9.8)
- `eng/analyzers/api-conventions.globalconfig` applies to every packable `src/` library through `Directory.Build.props`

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
