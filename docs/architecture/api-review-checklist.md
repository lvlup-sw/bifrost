# Public API review checklist

Use this on every PR that changes a `PublicAPI.Unshipped.txt`, and in the package-by-package audit. It covers what the build and the U-9 checks cannot judge. The criteria behind each line, and their sources, are in [the API audit design](../designs/2026-12-08-idiomatic-api-audit.md) (domains D1 to D11). The invariant is [U-9](invariants/U-9-idiomatic-dotnet-public-api.md).

Start from the `PublicAPI.Unshipped.txt` diff. For each new or changed line, name the BCL, Microsoft.Extensions or ecosystem API it mirrors, and compare the shape with that API.

## D1. Naming

- Would a .NET developer guess the name? `Add{Feature}` on `IServiceCollection`, `Use{Feature}` or `Add{Feature}` on the ecosystem's builder.
- Does a type in a `Bifrost.*` namespace repeat `Bifrost` without a collision to justify it?
- Do registration extensions live in a Bifrost namespace, not `Microsoft.Extensions.DependencyInjection`?

## D2. Type design

- Is a new public class sealed, or documented as designed for inheritance (U-6)?
- Could the type be internal? Every public type is a promise.
- Are optional parameters added to an existing overload set? Prefer a new overload or an options property (RS0026 and RS0027 are not yet enforced).

## D3. Dependency injection registration

- Does the method return its receiver or a feature builder?
- Is it safe to call twice, using `TryAdd*`? If it throws on a second call, should it take a name or key instead?
- Does it inspect `IServiceCollection` to decide whether to throw? That check belongs in startup validation.
- Can the host supply each dependency through `Func<IServiceProvider, T>` or a keyed service, not only a value?

## D4. Options and configuration

- Is configuration an `Action<TOptions>` over a parameterless options type with settable properties (check 9.6)?
- Are mutually exclusive settings separate overloads, not two nullable properties checked at runtime?
- Does runtime code read `IOptions<T>` or `IOptionsMonitor<T>` rather than the options class from the container?
- Is validation at startup, with a message that names the setting?

## D5. External resource and credential seams

- Does a seam that takes a connection string, endpoint or credential also take the ecosystem's non-string shape (an `NpgsqlDataSource` factory, an `HttpClient` from `IHttpClientFactory`, an `IConnectionMultiplexer` factory, a `TokenCredential`)? Check 9.8 covers Npgsql only.
- Is ownership stated: Bifrost disposes what it builds and never what the host supplied?
- Does library code take time from an injected `TimeProvider`?

## D6. Hosting and lifecycle

- Do constructors and registration methods avoid I/O?
- Does `StopAsync` honor its token?
- Does every suspended or terminal state have an exit path with a test?

## D7. Async and cancellation

- Does every public async method take `CancellationToken cancellationToken` last (check 9.5), and is it forwarded to every callee that accepts one?
- Do `IAsyncEnumerable<T>` iterators mark the token `[EnumeratorCancellation]`?

## D8. Nullability and argument validation

- Do Try-pattern and lazily set members carry `[NotNullWhen]`, `[MaybeNullWhen]` or `[MemberNotNull]`?
- Is `null` a meaningful value for every parameter annotated `?`?

## D9. Diagnostics

- Do new log calls use `[LoggerMessage]` with a stable event id?
- Do new activity and meter names follow `TelemetryNameTests`?
- Is a new exception type public only if it crosses the package boundary, and does it derive from a Bifrost base?

## D10. Cross-package consistency

- Is the same capability configured the same way in every package that has it?
- If a service can be chosen per job, is everything that consumes its output chosen per job the same way (#425)?

## D11. Documentation

- Does the package README show the idiomatic registration, including the non-connection-string path?
- Does the CHANGELOG list every break, with the replacement shape?
- Do docs name only mechanisms the runtime still uses?

## Extension receivers

A new receiver for check 9.7 is a design decision. Add it to the check's list in the same PR, and say in the PR which extension point its owner designates (see D3 in the design).
