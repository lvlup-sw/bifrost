# Public API review checklist

Use this on every PR that changes a `PublicAPI.Unshipped.txt` or a scenario under `tests/Bifrost.Scenarios`, and in the whole-surface audit (the `api-audit` skill). It is organized by the chapters of the [Framework Design Guidelines](https://learn.microsoft.com/dotnet/standard/design-guidelines/) (FDG). It does not restate the FDG: each chapter links it and lists only the lines Bifrost reviews by hand, the lines our own findings taught us, and the FDG guidance we deliberately skip. The invariant is [U-9](invariants/U-9-idiomatic-dotnet-public-api.md); the domains D1 to D11 come from [the API audit design](../designs/2026-12-08-idiomatic-api-audit.md).

Every line has a stable id. A finding cites the id and the baseline line, for example `P1 Bifrost.Execution.LocalPoolLimits.LocalPoolLimits(int Pending, int PendingPerTenant, int Concurrency, System.TimeSpan InteractiveBoost)`. A source of *learned: #441 finding N* means the line exists because [#441](https://github.com/lvlup-sw/bifrost/issues/441) found that defect after the member-by-member review had passed it.

## Review order

1. **Scenario first.** Read the scenario diff under `tests/Bifrost.Scenarios` before the baseline diff. If the change adds or reshapes a getting-started path and no scenario changed, ask for one. A scenario is the main usage sample the FDG's scenario-driven design starts from, and every finding in #441 was invisible until someone wrote one.
2. **Mechanical next.** The build (CA rules in `eng/analyzers/api-conventions.globalconfig`, RS0016/RS0017, RS0026/RS0027) and `DeterministicChecksTests` (checks 9.1 to 9.11) already ran. Do not spend review time on what they enforce; the table at the end lists them.
3. **Judgment last.** Walk the chapters below for each new or changed line. Name the BCL, Microsoft.Extensions or ecosystem API it mirrors and compare the shapes.

## 1. Naming

[FDG: Naming guidelines](https://learn.microsoft.com/dotnet/standard/design-guidelines/naming-guidelines). Casing, prefixes and suffixes are enforced by CA1707–CA1727.

- **D1.1** Would a .NET developer guess the name? `Add{Feature}` on `IServiceCollection`, `Use{Feature}` or `Add{Feature}` on the feature's builder. *Source:* D1.
- **D1.2** Does a type in a `Bifrost.*` namespace repeat `Bifrost` without a collision to justify it? *Source:* D1.
- **D1.3** Do registration extensions live in a Bifrost namespace, not `Microsoft.Extensions.DependencyInjection`? *Source:* D1.
- **N1** Does the name promise what the member does? A `Use<T>()` that leaves `T` unregistered, or a `Get*` that throws for a supported configuration, breaks the promise even when the signature is fine. *Source:* learned: #441 findings 3 and 11.
- **N2** The workflow DSL uses domain words, never `Node`, `Edge`, `Vertex` or `Graph` (U-4).
- **N3** Does a helper construct a plan synchronously? Reserve `Async` for asynchronous runtime operations. Check protected helpers, extension receivers and generated catalog members alongside public types. Use the [workflow vocabulary](../../eng/api/workflow-vocabulary.yml) for both authoring and client API reviews. Every exception needs a reason and a migration decision. Regenerate the [guide](../src/content/docs/guide/workflow-vocabulary.md) with `python3 scripts/ci/workflow-vocabulary.py --write`.
- **N4** Is a new verb necessary? Use `Step`, `Dispatch`, `Delay`, `AwaitSignal`, `Approve`, `Branch`, `Call` and `Finish` for the corresponding plan actions. Check [4.2](invariants/deterministic-checks.md#check-42-workflow-declaration-names) documents the shipped alternatives and exceptions.
- **N5** Does a caller know when admission is merely staged, when execution completes and who owns commit? Does stopping a wait leave the run intact? Check that replay, reconnect and stream resumption authorize the original identity. The vocabulary check covers names and return types. Verify these promises in the scenario and integration tests.

## 2. Type design

[FDG: Type design guidelines](https://learn.microsoft.com/dotnet/standard/design-guidelines/type).

- **D2.1** Is a new public class sealed, or documented as designed for inheritance (U-6)?
- **D2.2** Could the type be internal? Every public type is a promise.
- **T1** Is a configuration input (an options, limits, policy, settings or capacity type) a set of named properties rather than a positional record? Callers construct these, so position is their only cue. Check 9.10 catches adjacent same-typed constructor parameters on these names. *Source:* learned: #441 finding 6. *Skip when:* the type is an output that only Bifrost constructs (a snapshot, receipt or outcome), or a value object whose constructor enforces invariants across its fields (record it in the audit with that reason).
- **T2** Does a value returned by one API and passed to another have the same type in both places? Follow each value through the scenario: a receipt's work ID, a handle, a key. If the caller must parse, convert or re-supply it, the types disagree. *Source:* learned: #441 findings 9 and 10.

## 3. Member design

[FDG: Member design](https://learn.microsoft.com/dotnet/standard/design-guidelines/member), [parameter design](https://learn.microsoft.com/dotnet/standard/design-guidelines/parameter-design), [property design](https://learn.microsoft.com/dotnet/standard/design-guidelines/property).

- **P1** No two adjacent parameters, or positional record members, of the same primitive type where swapping them still compiles. Use required init properties, a strong type or an options object. *Source:* FDG parameter design; learned: #441 findings 1 and 6. *Skip when:* the order is the domain's own (`(start, end)`, `(x, y)`) or the method is a well-known BCL shape.
- **P2** No required input that another part of the same call already supplies. Derive a default (a handler key from the job key, a schema ID from key and version) and let the caller override it. *Source:* learned: #441 findings 1 and 2.
- **P3** No type parameter that the signature does not need. A generic only for inference of a value the method ignores is noise; take the non-generic key. *Source:* learned: #441 finding 12. *Skip when:* the type parameter is inferred from an argument and carries a type the method does use (the result type of a handle).
- **P4** A registration method with several optional settings takes one `Action<TOptions>` (check 9.6) or overloads, not a list of optional parameters (RS0026). *Source:* learned: #441 finding 4.
- **P5** No `[CallerFilePath]`, `[CallerLineNumber]` or `[CallerMemberName]` parameter on public API, except on a member whose purpose is to capture the caller, such as `HostConfigurationSource.CSharp`. Check 9.9 enforces it from the baselines. *Source:* learned: #441 finding 5.
- **P6** Is a value with a typed declaration accepted in its typed form (a `Pool`, not only its string key)? Keep the string overload for portable `.service.json` services. *Source:* learned: #441 finding 4.
- **D8.1** Do Try-pattern and lazily set members carry `[NotNullWhen]`, `[MaybeNullWhen]` or `[MemberNotNull]`?
- **D8.2** Is `null` a meaningful value for every parameter annotated `?`?

## 4. Designing for extensibility

[FDG: Designing for extensibility](https://learn.microsoft.com/dotnet/standard/design-guidelines/designing-for-extensibility). Extension is composition, not subclassing (U-6).

- **D3.4** Can the host supply each dependency through `Func<IServiceProvider, T>` or a keyed service, not only a value?
- **D5.1** Does a seam that takes a connection string, endpoint or credential also take the ecosystem's non-string shape (an `NpgsqlDataSource` factory, an `HttpClient` from `IHttpClientFactory`, an `IConnectionMultiplexer` factory, a `TokenCredential`)? Check 9.8 covers Npgsql only.
- **D5.2** Is ownership stated: Bifrost disposes what it builds and never what the host supplied?
- **Extension receivers.** A new receiver for check 9.7 is a design decision. Add it to the check's list in the same PR, and say which extension point its owner designates (see D3 in the design).

## 5. Exceptions

[FDG: Design guidelines for exceptions](https://learn.microsoft.com/dotnet/standard/design-guidelines/exceptions).

- **X1** A missing capability (a transport, policy, principal or store) is reported at registration or startup validation, never as `NotSupportedException` on first use. Prefer making the capability part of the required interface, so the compiler reports it. *Source:* learned: #441 finding 11.
- **D4.4** Is validation at startup, with a message that names the setting?
- **D9.3** Is a new exception type public only if it crosses the package boundary, and does it derive from a Bifrost base?

## 6. Usage guidelines

[FDG: Usage guidelines](https://learn.microsoft.com/dotnet/standard/design-guidelines/usage-guidelines), [collections](https://learn.microsoft.com/dotnet/standard/design-guidelines/guidelines-for-collections), [serialization](https://learn.microsoft.com/dotnet/standard/design-guidelines/serialization). Collection shapes are enforced by CA1002, CA1819 and CA2227.

- **U1** Does an API that needs JSON metadata accept the application's `JsonSerializerContext` directly, beside `JsonSerializerOptions`? Source-generated metadata is the AOT path, and `AppJson.Default` is what the user has in hand. *Source:* learned: #441 finding 7.
- **D5.3** Does library code take time from an injected `TimeProvider`?

## 7. Common design patterns

[FDG: Common design patterns](https://learn.microsoft.com/dotnet/standard/design-guidelines/common-design-patterns), [options for library authors](https://learn.microsoft.com/dotnet/core/extensions/options-library-authors), [DI guidelines](https://learn.microsoft.com/dotnet/core/extensions/dependency-injection-guidelines).

- **D3.1** Does the method return its receiver or a feature builder? Does a feature builder expose `Services`, as `IHttpClientBuilder` does?
- **D3.2** Is it safe to call twice, using `TryAdd*`? If it throws on a second call, should it take a name or key instead?
- **D3.3** Does it inspect `IServiceCollection` to decide whether to throw? That check belongs in startup validation.
- **R1** A generic `Use<T>()` or `Add<T>()` that resolves `T` registers `T` with `TryAdd*`, as `AddHostedService<T>` and `AddHttpClient<T>` do. *Source:* learned: #441 finding 3.
- **R2** The in-process or local path works with no extra registrations, and a stricter policy is opt-in. A permissive default must not widen access for a remote caller: Bifrost's local default allows only the in-process principal instance and denies every principal a transport builds. *Source:* learned: #441 finding 8.
- **D4.1** Is configuration an `Action<TOptions>` over a parameterless options type with settable properties (check 9.6)?
- **D4.2** Are mutually exclusive settings separate overloads, not two nullable properties checked at runtime?
- **D4.3** Does runtime code read `IOptions<T>` or `IOptionsMonitor<T>` rather than the options class from the container?
- **D6.1** Do constructors and registration methods avoid I/O?
- **D6.2** Does `StopAsync` honor its token?
- **D6.3** Does every suspended or terminal state have an exit path with a test?
- **D7.1** Is the cancellation token forwarded to every callee that accepts one (its name and position are check 9.5)?
- **D7.2** Do `IAsyncEnumerable<T>` iterators mark the token `[EnumeratorCancellation]`?
- **D9.1** Do new log calls use `[LoggerMessage]` with a stable event id?
- **D9.2** Do new activity and meter names follow `TelemetryNameTests`?

## 8. Across packages and documentation

- **D10.1** Is the same capability configured the same way in every package that has it?
- **D10.2** If a service can be chosen per job, is everything that consumes its output chosen per job the same way (#425)?
- **D11.1** Does the package README show the idiomatic registration, quoted from a scenario with a `<!-- snippet: name -->` marker so `ReadmeSnippetTests` keeps it compiled?
- **D11.2** Does the CHANGELOG list every break, with the replacement shape?
- **D11.3** Do docs name only mechanisms the runtime still uses?
- **D11.4** For an opt-in workload policy, do the examples show which hosts accept it, who owns the receipt or permit, and what happens on retry, cancellation and a lost reply? Check that an older or unsupported host cannot silently skip a required policy.

## Enforced mechanically

| Rule | Enforced by |
| --- | --- |
| Baselines complete, nothing silenced, no public generated context, no oblivious lines | RS0016/RS0017, checks 9.1–9.4 |
| Naming casing, prefixes, suffixes | CA1707–CA1727 |
| Design-category CA rules | `AnalysisModeDesign` in `eng/analyzers/api-conventions.globalconfig`, with each opt-out commented there |
| Optional parameters on overloads (P4) | RS0026, RS0027 |
| Cancellation token name and position (D7) | check 9.5 |
| Registration takes `Action<TOptions>` (D4.1, P4) | check 9.6 |
| Extension receivers (chapter 4) | check 9.7 |
| Connection-string seams (D5.1, Npgsql) | check 9.8 |
| Public caller-info parameters (P5) | check 9.9 |
| Positional configuration records (T1, P1) | check 9.10 |
| Adjacent same-typed parameters on extension methods (P1) | check 9.11 |
| README snippets compile (D11.1) | `ReadmeSnippetTests` in `tests/Bifrost.Scenarios` |

## FDG guidance we deliberately skip

| Guidance | Why |
| --- | --- |
| Prefer classes over interfaces for abstractions that may evolve | Bifrost's seams are DI services that hosts replace; interfaces are the Microsoft.Extensions convention, and the PublicAPI baselines catch an added member. |
| Provide protected virtual members for extensibility | U-6 makes DSL and descriptor types sealed; extension is composition. |
| Avoid `out` and `ref` parameters | Allowed for the Try pattern only, which the FDG itself recommends. |
| CA1031 and the general-exception rules | Covered by `scripts/check-catch-discipline.sh`, which knows the host boundaries where a broad catch is required. |
