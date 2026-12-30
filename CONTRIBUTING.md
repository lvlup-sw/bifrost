# Contributing to Bifrost

Thank you for your interest in contributing to Bifrost! This document provides guidelines for contributing to the project.

## Contributor License Agreement (CLA)

Bifrost uses a two-ring licensing model across this repository:

- **Wire contracts & client SDK** (`LevelUp.Bifrost.Contracts`, `@lvlup-sw/bifrost-contracts`, `LevelUp.Bifrost.Client`) are distributed under the [Apache License, Version 2.0](LICENSE-APACHE).
- **Core runtime, compiler, dispatcher, agents, ontology, MCP, and Inspector packages** are distributed under the [Business Source License 1.1](LICENSE) (converting to Apache-2.0 four years after each version is published).

By submitting a Contribution (including pull requests, code, documentation, or patches) to this repository, you represent that you have the legal authority to grant the rights below, retain copyright ownership in your Contribution, and grant **Levelup Software** (and its successors and assigns):

1. A **perpetual, worldwide, non-exclusive, no-charge, royalty-free, irrevocable copyright license** to reproduce, prepare derivative works of, publicly display, publicly perform, sublicense, and distribute your Contribution and such derivative works under the **Business Source License 1.1**, the **Apache License, Version 2.0**, and any other commercial or open-source license terms offered by Levelup Software; and
2. A **perpetual, worldwide, non-exclusive, no-charge, royalty-free, irrevocable patent license** to make, have made, use, offer to sell, sell, import, and otherwise transfer your Contribution (consistent with Section 3 of the Apache License, Version 2.0).

If your employer holds rights to intellectual property you create, you confirm that you have permission to submit the Contribution on behalf of that employer under these terms.

## Code Style

We use StyleCop analyzers to enforce consistent code style across the codebase.

### General Guidelines

- Use file-scoped namespaces
- Use implicit usings (enabled globally)
- Enable nullable reference types
- All public members require XML documentation with `<summary>`, `<param>`, `<returns>`, and `<exception>` tags
- Use `Result<T>` pattern for operations that can fail (exceptions only for programmer errors)
- Use guard clauses at the top of methods

### Formatting

- Newlines begin with operators:
  ```csharp
  var isValid = condition1
      && condition2
      && condition3;
  ```
- Use expression-bodied members for simple properties and methods
- Maximum line length: 120 characters

### Naming Conventions

- PascalCase for public members, types, and namespaces
- camelCase for private fields (with `_` prefix)
- Interfaces prefixed with `I`
- Async methods suffixed with `Async`

### Async continuations

`Lvlup.Build` applies `ConfigureAwait(false)` to plain `Task` and `ValueTask`
awaits. Starting in 2.1.0 it also handles iteration and disposal in
`await foreach` loops directly over `source.WithCancellation(token)`.
Keep the cancellation token and omit the trailing `.ConfigureAwait(false)`.
Use `.ConfigureAwait(true)` when the loop needs the original context.

Non-test projects enable `LvlupStrictAsync` so LVLUP004–007 fail the build.
For an intentional yield without context capture, use
`await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);`.
Test projects keep the default checks until the
[TUnit migration](https://github.com/lvlup-sw/bifrost/issues/771) is complete.

## Public API baselines

Every packable library under `src/` tracks its whole public surface in
`PublicAPI/<tfm>/PublicAPI.Shipped.txt` and `PublicAPI.Unshipped.txt`, enforced by
`Microsoft.CodeAnalysis.PublicApiAnalyzers` (invariant
[U-9](docs/architecture/invariants/U-9-idiomatic-dotnet-public-api.md)). A public
change without a matching baseline line fails the build with RS0016 or RS0017.

For packable libraries, `LvlupPublicApiConventions` supplies the analyzer and
includes the baseline files for each target framework. Keep the files on disk
and omit duplicate package references and `AdditionalFiles` entries.

When you add, change or remove a public member:

1. Run `dotnet format analyzers src/<Project>/<Project>.csproj --diagnostics RS0016 RS0017`
   (or apply the IDE code fix) to add the lines to `PublicAPI.Unshipped.txt`. A removed
   shipped member is recorded as a `*REMOVED*` line there. Copy
   them to the `net11.0` baseline as well, adding any member that exists only under
   `NET11_0_OR_GREATER`.
2. Add a CHANGELOG entry. A removed or changed member is a clean break: replace the
   shape, do not keep the old one behind `[Obsolete]`. A change that another product
   consumes (remit's `bifrost-api-mirror` reads the core baseline) goes under
   `### Cross-product breaking changes`.
3. Keep generated code out of the surface. Source-generated types such as
   `JsonSerializerContext` are `internal`; another assembly that needs one gets
   `InternalsVisibleTo`.

In every package, `PublicAPI.Shipped.txt` lists the members in the newest `v*`
tag and `PublicAPI.Unshipped.txt` lists the members added or removed since;
`scripts/check-unshipped-against-tag.sh` checks the Unshipped side, failing when an
Unshipped entry already shipped in the tag; it does not check Shipped entries, so
never add a new member to `PublicAPI.Shipped.txt` by hand.

Every baseline rolls forward in the PR that declares a `v*` tag, so the tagged commit
lists its whole public API in `PublicAPI.Shipped.txt`. `eng/release/release.sh` does this
with `python3 scripts/ship-public-api.py --all`, which, for every package and target framework:

1. Appends the Unshipped additions to `PublicAPI.Shipped.txt`.
2. Deletes the Shipped lines that Unshipped marks `*REMOVED*`.
3. Resets `PublicAPI.Unshipped.txt` to the single line `#nullable enable`.

`scripts/check-public-api-rolled.sh` holds the rule in two places. The Builder API
stability step fails a PR that changes the product tag in `eng/release/candidate.json`
while an Unshipped entry remains, and `eng/release/pack.sh` refuses to pack a product tag
on such a commit. A tag on an unrolled commit would make the tag check fail on every
later PR.

New public API follows the conventions in the
[API audit design](docs/designs/2026-12-08-idiomatic-api-audit.md). The build
enforces the CA rules in `eng/analyzers/api-conventions.globalconfig`, and
`Bifrost.Architecture.Tests` checks the baselines (U-9 checks 9.5 to 9.8). In short:

- A `CancellationToken` parameter is named `cancellationToken` and comes last.
- A registration method takes `Action<TOptions>`, and the options type has a
  parameterless constructor and settable properties.
- A seam that takes a connection string also takes a data-source factory.
- An extension method extends a Bifrost type or a receiver its owner designates
  (`IServiceCollection`, `ChatClientBuilder`, `WolverineOptions` and the others
  listed in check 9.7).

Review the `PublicAPI.Unshipped.txt` diff with the
[API review checklist](docs/architecture/api-review-checklist.md).

## Pull Request Process

1. **Fork the repository** and create a feature branch from `main`
2. **Write tests first** - We follow TDD practices
3. **Ensure all tests pass** - Run `dotnet test` before submitting
4. **Update documentation** - Add XML docs for new public APIs
5. **Create a pull request** with a clear description of changes

### PR Title Format

Use conventional commit format:

```
<type>: <description>
```

Types:
- `feat`: New feature
- `fix`: Bug fix
- `refactor`: Code refactoring
- `docs`: Documentation changes
- `test`: Test additions or modifications
- `chore`: Maintenance tasks

### PR Description

Include:
- Summary of changes
- Motivation and context
- Test plan
- Breaking changes (if any)

## Testing Requirements

We use TUnit with Microsoft.Testing.Platform.

### Running Tests

```bash
dotnet test --solution bifrost.slnx
```

To run the Buildkite PR steps the way the PR build does, each in its CI image on a local
merge with `main`, use `scripts/ci/local.sh`. See
[Running the PR checks locally](docs/operations/local-ci.md).

### Test Coverage

- Minimum **80% code coverage** for new code
- All public APIs must have unit tests
- Integration tests for workflow execution paths

### Writing Tests

```csharp
[Test]
public async Task Should_Execute_Step_When_Valid()
{
    // Arrange
    var step = new ValidateOrder();
    var state = new OrderState { Items = [new OrderItem()] };

    // Act
    var result = await step.ExecuteAsync(state, TestContext.Default, CancellationToken.None);

    // Assert
    await Assert.That(result.State.IsValid).IsTrue();
}
```

**Important:** All TUnit assertions must be awaited:

```csharp
// Correct
await Assert.That(result).IsEqualTo(expected);

// Wrong - will not fail the test
Assert.That(result).IsEqualTo(expected);
```

### Test Attributes

| TUnit | Description |
|-------|-------------|
| `[Test]` | Marks a test method |
| `[Arguments(1, 2)]` | Parameterized test |
| `[Property("Category", "Integration")]` | Test category |

## Commit Message Format

Use conventional commits:

```
<type>(<scope>): <subject>

<body>

<footer>
```

### Examples

```
feat(dsl): add Fork/Join parallel execution support

Implements parallel step execution with automatic result synchronization.
Fork paths execute concurrently; Join step receives merged state.

Closes #42
```

```
fix(generators): resolve duplicate phase names in nested loops

Loop step phases now use full path naming (Outer_Inner_Step) to avoid
phase enumeration conflicts.

Fixes #87
```

## Development Setup

### Prerequisites

- .NET 10 SDK
- PostgreSQL (for integration tests)

### Building

```bash
dotnet build bifrost.slnx
```

### Running Locally

```bash
dotnet test --solution bifrost.slnx
```

### Adding a dependency

Every dependency must use a license listed in `eng/licenses/policy.json`. `python3 scripts/check-licenses.py nuget` and `npm` check this after a restore. If a package starts redistributing a third-party file inside its nupkg (an analyzer dependency, a `PackAsTool` closure, a web asset), add the component to `eng/licenses/bundled.json` with its license text under `eng/licenses/texts/`, then run `python3 scripts/check-licenses.py notices --write`. The packed-archive check fails until it is listed. The Apache-2.0 packages may not depend on a BSL package.

## Documentation Contributions

We welcome documentation improvements! The docs site is built with Astro + Starlight (`@astrojs/starlight`).

- **[Documentation Site](https://lvlup-sw.github.io/bifrost/)** - Live documentation
- **[Docs Contributing Guide](docs/contributing.md)** - Style guidelines and local setup

To contribute documentation:

1. Follow the setup in `docs/contributing.md`
2. Markdown content lives under `docs/src/content/docs/` (Starlight's content collection layout)
3. Run `npm run dev` in the `docs/` directory to preview locally
4. Submit a PR with `docs:` prefix

## Questions?

Open an issue for questions or feature discussions. We're happy to help!
