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
awaits during the build. Use plain awaits for those types and retain explicit
capture where required. Keep `.ConfigureAwait(false)` on an async enumerable
after `.WithCancellation(...)`. The configured enumerator's awaiters already
carry a capture policy and the build rewriter leaves them alone.

## Cross-product API stability (builder interfaces)

The 7 `Bifrost.Builders` interfaces — `IWorkflowBuilder<TState>`,
`IBranchBuilder<TState>`, `ILoopBuilder<TState>`, `IForkJoinBuilder<TState>`,
`IApprovalBuilder<TState, TApprover>`, `IFailureBuilder<TState>`, and
`IStepConfiguration<TState>` — are a **cross-product contract**. exarchos's
`bifrost-api-mirror.test.ts` parses their signatures; an unguarded breaking
change here is invisible until exarchos CI fails downstream.

These interfaces are baselined in
`src/Bifrost/PublicAPI/PublicAPI.Shipped.txt` and enforced by
`Microsoft.CodeAnalysis.PublicApiAnalyzers`. The baseline is scoped to **only**
those 7 interfaces (INV-1) via `src/Bifrost/PublicApi.globalconfig` (silences
the analyzer assembly-wide, covering in-memory source-generator output) and
`src/Bifrost/.editorconfig` (re-enables RS0016/RS0017 as build-breaking
errors for just the 7 interface files).

**When you change a builder signature**, the build fails (RS0016/RS0017) with:

> Update PublicAPI.Unshipped.txt and add a CHANGELOG entry under Cross-product breaking changes.

To satisfy the gate:

1. Run `dotnet format analyzers src/Bifrost/Bifrost.csproj --diagnostics
   RS0016` (or apply the IDE code-fix) to add the new/changed lines to
   `src/Bifrost/PublicAPI/PublicAPI.Unshipped.txt`.
2. Add an entry under the `### Cross-product breaking changes` section of
   `CHANGELOG.md` describing the change.
3. Adding a member is a **minor** bump; renaming or removing one is a **major**
   bump (the diagnostic IDs and builder surface are public contract, INV-5).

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
