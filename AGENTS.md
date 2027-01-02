# AGENTS.md

This is the only instruction file for agents in this repository. `CLAUDE.md` only imports it.

## Project Overview

Bifrost is a compiled, durable-execution runtime for agentic workflows, shipped as `LevelUp.Bifrost*` NuGet packages. The code is C# on .NET 10, and packages also target net11.0 when that SDK is present. Tests use TUnit with NSubstitute. `Directory.Packages.props` holds every package version. The shop conventions (StyleCop, guard clauses, `Result<T>`) and the layout of basileus apply.

- **Workflows.** A `[Service]` catalog declares pools, jobs, schedules and workflows. `Bifrost.Generators` compiles it, or a `.service.json` file, into a validated `ServiceDefinition` graph with a digest. The graph runs on `LocalWorkflowRunner`, on `DurableCoordinator` (pure SQL on PostgreSQL), or behind `Bifrost.Server`. An invalid catalog fails compilation with a stable `BF*` or `AGWF*` diagnostic.
- **Ontology.** A descriptor model validated by Roslyn analyzers (`AONT*`), queried through object sets and exposed over MCP. The package IDs say `Knowledge` where the projects say `Ontology`.
- **Contracts.** `LevelUp.Bifrost.Contracts` and `@lvlup-sw/bifrost-contracts` are authored in TypeSpec and generated to C# records, JSON Schema and Zod. basileus consumes the .NET packages, remit the schemas, and valkyrie and dynatoi the Ontology line.

## How to work

Each class of plumbing has one canonical owner, and each callable stays flat (U-21). The build enforces both, with no baseline, no exemption and no opt-out. Apply the rules in tests, tools and scripts too.

1. **Owner first.** Find the owner in the list below before you write plumbing. If it lacks something, extend it and its tests. Never write the raw API in place. Never copy an owner: link its file from `src/Shared/`.
2. **Stay flat.** A callable has at most two levels of control flow: guard clauses, then one main path. Use no `else` after a jump. Join stacked `if` statements with `&&`. Invert an `if` that wraps the end of a method or loop. Move an inner loop into a `private static` helper, not a LINQ chain: a callback counts as a level. In `Bifrost`, `Bifrost.Durable` and `Bifrost.Server`, a lambda captures no local or parameter.
3. **Fix the shape, not the report.** Change the code to the entry point that the rule message names. Never suppress a finding, lower a severity or add an owner to `scopes.json` to silence a rule. `eng/conventions/exceptions.json` stays empty.
4. **Let types own lifetimes.** Bind each disposable to `using var`, or hand it to a disposable owner at once. Put a paired acquire and release in a `[ResourcePrimitive]` type, not in `try`/`finally`. Retry with `BackoffRetry`, or with `PostgresTransientRetry` for a PostgreSQL transaction: write the loop and guard its catch with the `ShouldRetry` of the owner. Never add a `[RetryPolicy]` type.
5. **Enroll what you add, in the same change.** `Bifrost.Architecture.Tests` and `Bifrost.Analyzers.Tests` fail until you do.
   - A project: `bifrost.slnx`, its assembly name in `eng/Bifrost.Analyzers/scopes.json` under each rule of its ring, and the ring count and the total in `RepositoryEnrollmentInventoryTests`. A test project also goes in one lane of `scripts/ci/coverage.sh`. Ring 1 is `src/`, Ring 2 the test projects, and Ring 3 the other enrolled projects.
   - A type that runs SQL: its full name and tables under `BFI001` in `scopes.json`.
   - A JavaScript or TypeScript script: `tools/conventions/script-enrollment.json`. A source of `contracts/typescript/`: `tools/conventions/enrollment.json`.
6. **Add a new class of plumbing as one unit:** the owner, its unit tests, and its rule with rule tests, before a second copy exists.

The rules are `BFI000`–`BFI035` for C# (`eng/Bifrost.Analyzers/`, and its `README.md` explains `scopes.json`), `BFT000`–`BFT009` for TypeScript (`tools/conventions/bifrost-ts-rules/`) and `PG001`–`PG018` for SQL (`PlPgSqlProtocolChecksTests`). `BFI019` and `BFI032` cover every ring, `BFI035` Rings 2–3, `BFI020` each project that references Npgsql, `BFI013` the test projects, and most other `BFI` rules Ring 1 only. The full substrate and cutover contracts are `docs/architecture/invariants/U-21-canonical-substrate-and-zero-arrow.md`, `docs/architecture/invariants/U-22-representation-conservation-and-amortized-execution.md`, `docs/architecture/invariants/U-23-single-path-cutover-live-wiring-and-optimal-defaults.md`, and `docs/architecture/invariants/U-24-bounded-verification-cost-and-amortized-ci.md`.

### Canonical owners

Most C# owners are in `src/Shared/`, test owners in `tests/Shared/`, and TypeScript owners in `contracts/sdk/src/`.

- **SQL:** in product code, run it only in a store type that `scopes.json` declares. `BifrostNpgsqlDataSourceDefaults`, `WorkflowConnectionScope`, `PostgresNotificationSession`, `SlotReservation`, `PgParamBuilder`, `PooledUnnestColumn<T>`, `PooledUnnestBatch`, `PgRowReader`, `PgIdentifier`, `PostgresTransientRetry`, `FencedCommit`.
- **Buffers, hashes, vectors:** `PooledArrayLease<T>`, `ValueByteBuffer`, `PooledByteBufferWriter`, `Utf8Sha256`, `VectorMath`.
- **Caches:** `BoundedCache`, `ImmutableCacheBytes`, and `services.AddBifrostFusionCache()`. Remove a stale entry by key and value. MemoryPack stays in `Bifrost.Infrastructure`, `Bifrost.Agents`, and `Bifrost.Caching.Fusion`, and no product project references `CommunityToolkit.HighPerformance`.
- **Streams and NDJSON:** `BoundedStreamReader`, `BoundedNdjsonFrameReader`, `NdjsonPipeReader`.
- **JSON:** `PooledJsonWriterScope`, `DetachedJson`, `CanonicalJson`, `CanonicalJsonDigest`.
- **HTTP:** `AuthenticatedRouteBuilders`, `BoundedIngress`, `Http2RelayClient`.
- **Background loops and drains:** `TrackedLoopOwner`, `BatchDrainRunner.ForEachIsolatedAsync`.
- **Timeouts and cancellation:** `DeadlineScope`, `ChannelCoalesceReader`.
- **Gates and wakes:** `AsyncMutex`, `KeyedAsyncMutex<TKey>`, `AsyncPermitGate`, `AsyncMonotonicWakeSignal`.
- **Bits and graphs:** `BitMask64`, `BoundedGraphWalk`, `WorkflowGraphWalk`, `DirectedCycleDetector`.
- **Roslyn:** `RoslynUnwrap`, `RoslynSymbols`.
- **Tests:** wait or poll with `DeterministicLatch`, own a database, role, process or web application with `AsyncResourceStack` (including `StopWebApplicationAsync` and `RunProcessAsync`), share Roslyn compilations via `InMemoryCompilationHost`, lease pre-migrated databases via `PostgresTestTemplateDatabase.LeaseFromTemplateAsync`, and use `RunScopedExchangeCounter` and `StrictSequenceAssert`. No raw `Task.Delay`, `Process.Start`, `CREATE DATABASE`, `CREATE ROLE`, `WebApplication.StartAsync`, `WebApplication.StopAsync`, `CSharpCompilation.Create`, nested `dotnet build`/`test`, or `.Zip`.
- **Fixture SQL:** write wait or queue rows of a running host only through `RunGatedFixtureWrite` (`tests/Shared/`, `PG008`), which locks the run rows first. Never retry a deadlock.
- **TypeScript:** `BoundedUtf8StreamReader`, `NdjsonFrameEncoder`, `bindSessionListener`, `Http2Responder`, `AttemptController.runFenced`, `bindAbort`, `linkAbortController`, `verifyFetchTransport`, `ExpiryIndexKey`.

Use a guard for a nullable value, or give the reason for a postfix `!` in the XML doc of the declaration. `lvlup-policy` forbids `//` comments inside function bodies.

## Pull requests

When creating or updating a pull request, follow [the repository PR writing instructions](.agents/skills/write-pr/SKILL.md). Use the five headings in [.github/PULL_REQUEST_TEMPLATE.md](.github/PULL_REQUEST_TEMPLATE.md) and keep the body short and in Simple English.

Before you push, follow the "PR shape" section of the same skill: one feature in one PR, at most 150 changed files, and a `gh stack` with one layer for each kind of change when the work is larger. The convention fleet copies that skill from lvlup-sw/.github, so change it there, not here. In this repository:

- Validate locally with `scripts/ci/fast-gates.sh` and the affected test projects. `scripts/ci/local.sh` runs the Buildkite PR steps in their own CI images; `scripts/ci/test_local_pipeline.py` is the guard that every step has that local twin.
- Scale local checks to the change, and run them once, when the change is ready to push. Do not run them after each edit. CI runs the full suites, which include PostgreSQL, on each layer.

  | Change | Local checks |
  |---|---|
  | Docs or comments only | `scripts/ci/fast-gates.sh` |
  | Code in one project | The gates, then build and test that project |
  | Shared code, analyzers or public API | The gates, then the test projects that depend on it. Add one solution build if the change can break compilation in other projects |
  | Restack without conflicts | The gates and one solution build, on the top layer only |
  | Restack with conflicts | The same, plus the tests of each project with a resolved conflict |

  Read the results before you push. Do not run the gates and a build at the same time in one worktree, because the gates also build. `Bifrost.Architecture.Tests` needs `dotnet restore bifrost.slnx` first, but not a solution build.
- A change to a `PublicAPI.*.txt` file, `src/Bifrost.Platform.Contracts/` or `docs/architecture/invariants/` makes a priority PR, which also gets a CodeRabbit review.
- Open the PR ready for review. Do not post `/bk` or ask for approval: the delivery steward does both.

## Layout

`docs/adrs/system-index.md` traces a change from the main components to their tests and procedures.

- `src/` holds product projects only. Every test project lives under `tests/`. A unit test project takes the name of its subject, and a cross-cutting suite the name of its concern.
- `src/Bifrost.Durable/Workflow/` has one folder for each role and no files at its root.
- `src/Bifrost.Contracts/` is the shipping contracts project: handwritten wire C# and `Generated/` records. `src/Bifrost.Platform.Contracts/` is the TypeSpec for the workflow IR, SDLC events and AGWF catalog. `contracts/` holds the wire TypeSpec, JSON Schema and npm package, with no C#. `contracts/sdk/` is the private TypeScript SDK.
- Dated documents are `YYYY-MM-DD-slug.md`. Superseded material goes into an `archive/` subfolder of its own category, never a top-level `docs/archive/`.
- `docs/diagnostics/` is generated from the AGWF catalog and is a CI-guarded path. Never move or hand-edit it.
- Runbooks are in `docs/operations/`, the published reference in `docs/src/content/docs/reference/`, and the roadmap in lvlup-sw/bifrost#153.

## Essential Commands

### Build and test

```bash
dotnet build bifrost.slnx
dotnet test --solution bifrost.slnx        # --solution is required on the .NET 10 SDK
```

The build treats warnings as errors. Assertions must be awaited (`await Assert.That(x).IsEqualTo(y);`), because an un-awaited assertion silently passes. Follow the async continuation policy in [CONTRIBUTING.md](CONTRIBUTING.md). `dotnet test --filter` does **not** select tests here. Run one project or class with the tree-node filter:

```bash
dotnet run --project tests/Bifrost.Ontology.Tests/Bifrost.Ontology.Tests.csproj -- --treenode-filter "/*/*/InMemoryTraversalIdentityTests/*"
```

- The PostgreSQL-backed tests need the test services: `eval "$(scripts/ci/test-services.sh)"` starts them and exports the variables. See `docs/operations/local-ci.md`.
- `Bifrost.Platform.Contracts.Tests` needs Node 22+ (`npx tsp compile`).

### Contracts

```bash
bash scripts/contracts-codegen.sh          # platform TypeSpec -> JSON Schema, C# records, Zod. CI then asserts a clean tree
npm --prefix contracts run generate        # wire TypeSpec -> C# records, JSON Schema, TypeScript types
```

- Never hand-edit `Generated/` or `schemas/`. `AGWF` ids come from `AgwfCatalog.tsp`. Never quote one as a literal in production code.
- The package version is `<Version>` in `src/Bifrost.Contracts/Bifrost.Contracts.csproj`, and `contracts/package.json` must match it. A change to a platform schema needs a version above the published one (`scripts/ci/schema-diff.sh`). Before 1.0, a breaking change advances the minor and needs an entry in `src/Bifrost.Platform.Contracts/schemas/breaking-changes.allowlist.json`. A generated record is public API: update the PublicAPI baselines of `Bifrost.Contracts`.
- Declare a referential rule that JSON Schema cannot express with `@references` in the TypeSpec.
- After a change to a format 4 fixture in `src/Bifrost.Platform.Contracts/fixtures/service-definition-v4/cases.json`, run `contracts/sdk/test/fixtures/canonical/oracle.py`. It writes `canonical` and `digest`.
- The TypeScript SDK takes every type and validator from `@lvlup-sw/bifrost-contracts`. After a change to the authoring output, run `npm --prefix contracts/sdk run golden:write` and review the diff of `contracts/sdk/test/golden/`.

### Public API and packages

```bash
bash scripts/check-unshipped-against-tag.sh           # PublicAPI.Unshipped.txt against the last tag
bash scripts/check-builder-api-stability.sh
```

The pack and consumer probes are CI steps: run one with `scripts/ci/local.sh --step KEY`. `dotnet pack` requires the .NET 11 SDK.

## Architectural Constraints (enforced)

The catalog is `docs/architecture/invariants/` and its machine-readable twin `.remit/invariants.md`. `tests/Bifrost.Architecture.Tests` keeps the two paired and runs the mechanical checks. Read the file of an invariant before you change what it covers.

1. **U-1** Workflows lower through the generator and run durably only as pure SQL through `Bifrost.Durable`. No `Saga`, no Marten, and Wolverine only in `Bifrost.Durable.Wolverine` and `Bifrost.Durable.RabbitMQ`.
2. **U-2** The ontology is analyzers and descriptors: no Wolverine, no Marten, no source generator.
3. **U-3** MCP tracks the current protocol revision (2026-07-28).
4. **U-4** The authoring surface of the workflow DSL never says `Node`, `Edge`, `Vertex` or `Graph`.
5. **U-5** Three validation tiers (builder-runtime, analyzer, emitter). Every case has a stable `AGWF*` or `AONT*` id.
6. **U-6** DSL and descriptor types are sealed by default. Extension is composition.
7. **U-7** State is an immutable record. A step returns a new state and never mutates its input.
8. **U-8** Descriptor identity is `ClrType` or `SymbolKey`. No unconditional `ClrType` dereference.
9. **U-9** Public API follows .NET conventions. Every packable `src/` library tracks its whole surface in PublicAPI baselines: add a new member to `PublicAPI.Unshipped.txt` under both `net10.0` and `net11.0` ("Public API baselines" in CONTRIBUTING.md). A convention fix is a clean break with no `[Obsolete]` shim. Review new surface with `docs/architecture/api-review-checklist.md`.
10. **U-10** Only a current owner mutates protected state: one store operation takes the lock, checks the expected claim and samples storage time once.
11. **U-11** Only committed changes escape: only the commit owner issues the receipt that a publisher accepts.
12. **U-12** Every durable nonterminal state has a recovery path, committed with the evidence that a fresh host needs.
13. **U-13** An identity describes one lifetime and one scope. A history result never drives an active command.
14. **U-14** Every reservation is transferred, queued or released exactly once.
15. **U-15** A provider declares its capabilities as narrow interfaces and conforms to them, with no silent fallback. A test oracle is independent of the provider it checks.
16. **U-16** Each time decision has one source. No ambient clock or entropy in deterministic code.
17. **U-17** An exact replay returns the original decision, and changed content conflicts.
18. **U-18** Lifecycle owners control background work. A stale callback cannot act on a replacement generation.
19. **U-19** State determines the available operations: closed outcomes with a required match.
20. **U-20** Benchmarks compare equal durability, transport and runtime settings, and prove a per-step checkpoint barrier before they report throughput.
21. **U-21** Canonical owners and flat control flow: see [How to work](#how-to-work).
22. **U-22** Hot-path payloads conserve one canonical UTF-8 or typed representation, topology and digests are precomputed once, and PostgreSQL OLTP writes amortize shared contention rows under generic plans.
23. **U-23** Single-path cutovers with zero `[Obsolete]`, `@deprecated`, unowned `Legacy*`, coexisting `V1`/`V2` contracts or SQL generations, or forwarding shims; every new path and SQL function is wired in production across hosts, and optimizations run in out-of-the-box defaults.
24. **U-24** Verification cost scales with the real work under test: IDE-only analyzers disabled globally, Ring-1-only `LvlupConfigureAwait`, `pack.slnf` closed-world packing, dynamic shipping-only coverage, shared `InMemoryCompilationHost`, bounded `AsyncResourceStack.StopWebApplicationAsync`, pooled `TRUNCATE`-reset database leasing, and enforced CI/test duration budgets (`BFI035`, tightened `BFI013`, Checks `24.1`–`24.6`).

A shape that two runtimes share lives in the contracts and nowhere else.

## Security

Never commit a secret. Dependabot checks GitHub Actions weekly. When GitHub security updates are enabled, it groups npm and Go security fixes. Add new npm and Go projects to `.github/dependabot.yml`. Handle NuGet advisories and blocked updates by hand.

Review open alerts each week. Check each affected lockfile and verify the fix on main after the dependency graph refreshes. For published dependencies, check the consumer lockfile too. Buildkite already runs dependency review at PR admission.

## Releases

Two tag trains, contracts first: `bifrost-contracts-vX.Y.Z` publishes the NuGet and npm contract pair, and `vX.Y.Z` publishes the product packages in `eng/release/roster.json` (pre-release when the tag has a hyphen). `eng/release/release.sh TAG` runs a release from a clean checkout of main. `CHANGELOG.md` is written by hand. Consumer notices go in `docs/handoffs/`.

<!-- remit:binding:start -->
<!-- remit-managed: remit on-ramp | source binding/standard/block.md | content-sha256:a51c4b0ff5b6173d -->
This project uses **Remit** for SDLC workflow governance. Remit is a
local CLI with two workflow verbs. `remit prepare` compiles one capsule for
the workflow, and `remit settle` judges the evidence of the work against
that capsule. Between the two calls, do the work with the tools of this
harness. Read a page of the capsule with
`remit capsule`, and read a stored workflow with
`remit describe <featureId>`. The Remit event store is the record of
workflow state. Do not keep process state in other files.
<!-- remit:binding:end -->
