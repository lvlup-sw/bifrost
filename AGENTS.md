# AGENTS.md

This is the only instruction file for agents in this repository. `CLAUDE.md` imports it and holds no content of its own.

## Project Overview

Bifrost is a compiled, durable-execution runtime for agentic workflows, shipped as NuGet packages under `LevelUp.Bifrost*`. It has three layers:

- **Workflow catalogs and generators.** A `[Service]` catalog declares pools, jobs, schedules and workflows as properties. A workflow is a `Routes.WorkflowDefinition<TState>` whose node properties (`Step`, `Dispatch`, `Branch`, `Fork`, `Join`, `Loop`, `Approval`, `Subworkflow`, `End`) are connected in one `Define` method, or a `Workflow<TState>` with a `Flow` plan. `Bifrost.Generators` compiles the catalog at build time into a validated `ServiceDefinition` graph, its digest, the role manifests (coordinator, dispatcher, worker) and the continuation bindings. A `.service.json` file enters the same path and yields the same digest. The graph runs in process on `LocalWorkflowRunner`, durably on the `DurableCoordinator` of `Bifrost.Durable`, or behind `Bifrost.Server`. Durable state is pure SQL on PostgreSQL. Invalid catalogs fail compilation with stable `BF*` and `AGWF*` diagnostics.
- **Ontology.** A descriptor model (`Bifrost.Ontology`) validated by Roslyn analyzers (`AONT*`), queried through object sets (in-memory and PostgreSQL/pgvector providers), and exposed over MCP. The action calculus gives every action a declared contract (subject, requires, ensures, touches, authority, inverse) that the compiler checks. The package IDs say `Knowledge` where the projects say `Ontology`.
- **Contracts.** `LevelUp.Bifrost.Contracts` and `@lvlup-sw/bifrost-contracts` are the TypeSpec-authored, language-neutral wire and IR contracts, generated to C# records, JSON Schema and Zod. basileus consumes the .NET packages, exarchos consumes the schemas, and valkyrie and dynatoi consume the Ontology line.

The shop's .NET conventions apply: net10.0 and `.slnx`, central package management, TUnit and NSubstitute with awaited assertions, guard clauses, `Result<T>`. basileus is the reference implementation, and this repository follows its layout.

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

## Static Conventions & Primitives

All Ring 1–3 projects (`src/`, `tests/`, `samples/`, `eng/`, `scripts/`, `verification/`, `benchmarks/`) compile with `BFI000`–`BFI026` as errors (`eng/Bifrost.Analyzers/scopes.json`), `contracts/sdk` enforces `BFT000`–`BFT008` (`npm --prefix contracts/sdk run conventions:check`), and SQL protocol checks enforce `PG001`–`PG007`. `BFI019` and `BFT005` limit every callable to a control-flow depth of two: write guard clauses first, use no `else` after a jump, and move an inner loop into a static helper (U-21). `eng/conventions/exceptions.json` is permanently locked empty (`allowNew: false`); `BFI000` rejects `#pragma warning disable` and `[SuppressMessage]` for `BFI*`, `VSTHRD002`, and `VSTHRD103`; `lvlup-policy` forbids `//` comments inside function bodies.

Reach for these canonical owners first rather than raw APIs:

- **SQL / Npgsql**: route through a declared `BFI001` store owner, `WorkflowConnectionScope`, and zero-alloc `SlotReservation` (`readonly struct`). Bind and read with `PgParamBuilder`, `PooledUnnestColumn<T>`, `PooledUnnestBatch` and `PgRowReader` (no `AddWithValue`), quote with `PgIdentifier`, retry and commit with `PostgresTransientRetry` and `FencedCommit`, build data sources with `BifrostNpgsqlDataSourceDefaults`, and listen with `PostgresNotificationSession`.
- **Buffers & streams**: use `PooledArrayLease<T>`, `ValueByteBuffer`, `PooledByteBufferWriter`, `BoundedStreamReader`, `BoundedNdjsonFrameReader`, `NdjsonPipeReader`, and `Utf8Sha256` instead of raw `ArrayPool<T>.Shared`, buffer-doubling read loops, or `SHA256.HashData` over `Encoding.UTF8.GetBytes`.
- **JSON**: use `PooledJsonWriterScope`, `DetachedJson`, and `CanonicalJsonDigest` instead of `new Utf8JsonWriter`, `RootElement.Clone()`, or a second canonical writer.
- **HTTP / ingress**: use `AuthenticatedRouteBuilders`, `BoundedIngress`, and `Http2RelayClient`.
- **Loops & drains**: use `TrackedLoopOwner` and `BatchDrainRunner.ForEachIsolatedAsync` (no detached `Task.Run` or sync-over-async).
- **Cancellation & gates**: use `DeadlineScope`, `ChannelCoalesceReader`, `AsyncPermitGate`, `AsyncMutex`, `KeyedAsyncMutex<TKey>`, and `AsyncMonotonicWakeSignal` instead of a linked `CancellationTokenSource`, `CancelAfter`, or `SemaphoreSlim`.
- **Lifecycle & retry**: bind every disposable to `using var`, put a paired acquire and release in a `[ResourcePrimitive]` scope, and put a retry loop in a `[RetryPolicy]` driver (no inline `try`/`finally` teardown or loop-and-catch retry).
- **Bitsets, graphs & vectors**: use `BitMask64`, `BoundedGraphWalk`, `DirectedCycleDetector`, and `VectorMath`.
- **Roslyn**: use `RoslynUnwrap` and `RoslynSymbols` instead of `symbol.Locations[0]` or a hand-written unwrap loop.
- **Ring 2 tests**: use auto-linked `AsyncResourceStack`, `DeterministicLatch`, `RunScopedExchangeCounter`, and `StrictSequenceAssert` instead of raw `Task.Delay`, `Process.Start`, `CREATE DATABASE`/`CREATE ROLE`, `WebApplication.StartAsync`, or `.Zip`.
- **Nullability**: guard with `?? throw` or declaration XML doc rather than unexplained postfix `!`.
- **TypeScript SDK**: use `BoundedUtf8StreamReader`, `Http2Responder`, `AttemptController.runFenced`, `bindAbort`, `linkAbortController`, `NdjsonFrameEncoder`, `ExpiryIndexKey`, and `verifyFetchTransport`.

## Tech Stack

- **Language**: C# (.NET 10; packages also target net11.0 when the .NET 11 SDK is present)
- **Build**: MSBuild with central package management; `bifrost.slnx`, `Directory.Build.props/.targets` and `Directory.Packages.props` sit at the repository root
- **Testing**: TUnit on Microsoft.Testing.Platform, with NSubstitute for mocking
- **Code generation**: Roslyn source generators; TypeSpec for the contracts
- **Code quality**: StyleCop analyzers, .NET analyzers, the internal `BFI*` analyzer (`eng/Bifrost.Analyzers`)
- **Documentation**: Astro + Starlight, with content collections under `docs/src/content/docs/`

## Key Dependencies

- **Microsoft.Extensions.AI** - AI abstractions for LLM integration
- **Microsoft.CodeAnalysis** - Roslyn APIs for source generation
- **Npgsql** - PostgreSQL driver for `Bifrost.Durable`, `Bifrost.Server` and `Bifrost.Schema`
- **Wolverine** - only in the opt-in adapters: `Bifrost.Durable.Wolverine` (transactional outbox and durable inbox) and `Bifrost.Durable.RabbitMQ` (ordered delivery). No other product project takes it, and nothing takes Marten.

## Code Organization

```text
src/                              # product projects only
├── Bifrost/                      # catalogs and routes, service compiler, local runner, host preflight
├── Bifrost.Generators/           # source generator: catalog compiler, role manifests, continuation bindings, .service.json import
├── Bifrost.Durable/              # pure-SQL coordinator, workflow kernel, allocator, supervisor, PostgreSQL transport
│   └── Workflow/                 # one folder for each role (Admission, Coordinator, Dispatch, Kernel, Runs, ...); no files at its root
├── Bifrost.Durable.*/            # opt-in adapters: Wolverine, RabbitMQ, Redis, EntityFrameworkCore
├── Bifrost.Server/, .Server.Sdk/ # durable HTTP/2 service and its handler SDK
├── Bifrost.Schema/, .Schema.Tool/  # PostgreSQL migrations and their CLI
├── Bifrost.Client/, .AspNetCore/, .Aspire/, .Inspector/, .Quartz/, .Testing/, .Caching.Fusion/, .WorkerRunner.*/
├── Bifrost.Contracts/            # the shipping LevelUp.Bifrost.Contracts project: handwritten wire C# and Generated/ records
├── Bifrost.Platform.Contracts/   # TypeSpec for the workflow IR, SDLC events and AGWF catalog; bundled into LevelUp.Bifrost.Contracts
├── Bifrost.Contracts.Codegen/    # TypeSpec -> C# / JSON Schema / docs emitter
├── Bifrost.Ontology*/            # descriptor model, analyzers (never a generator), MCP, Npgsql, embeddings
├── Bifrost.Agents*/, .Infrastructure/
└── Shared/                       # source-shared helpers
contracts/                        # wire TypeSpec, JSON Schema and the npm package; no C#
└── sdk/                          # @lvlup-sw/bifrost, the TypeScript SDK (private)
tests/                            # test projects, package smoke consumers and Shared/ test helpers
samples/, templates/              # runnable examples; dotnet new templates
eng/                              # internal analyzer, release and recovery tools, packaging, conventions, licenses
scripts/                          # codegen, schema diff, packed-artifact probes; scripts/ci/ holds the CI steps
tools/conventions/                # TypeScript convention rules
verification/                     # distributed-workflow and consumer evidence, policy
benchmarks/
├── engines/                      # cross-engine PostgreSQL comparisons and their operations scripts
├── micro/                        # Bifrost.Benchmarks, the BenchmarkDotNet suite
├── probes/                       # one-off and campaign probes
└── site/                         # the benchmark website (Astro)
docs/                             # Starlight site (src/content/docs/) and the repository documents indexed below
.exarchos/invariants.md           # machine-readable invariants catalog, registered in .exarchos.yml
.agents/skills/                   # agent skills
```

Layout rules:

- `src/` holds product projects only. Every test project lives under `tests/`. A unit test project takes the name of its subject; a cross-cutting suite takes the name of its concern.
- Dated documents are `YYYY-MM-DD-slug.md`. Superseded material goes into an `archive/` subfolder of its own category, never a top-level `docs/archive/`.
- `docs/diagnostics/` is generated from the AGWF catalog and is a CI-guarded path. Never move or hand-edit it.

The reasons for this layout are in `docs/plans/2026-12-27-repository-structure.md`.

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
bash scripts/contracts-codegen.sh          # platform TypeSpec -> JSON Schema, C# records, Zod; CI then asserts a clean tree
npm --prefix contracts run generate        # wire TypeSpec -> C# records, JSON Schema, TypeScript types
```

- The package version is `<Version>` in `src/Bifrost.Contracts/Bifrost.Contracts.csproj`, and `contracts/package.json` must match it. CI compares the platform schemas with the published package through `scripts/ci/schema-diff.sh`. Before 1.0, a breaking schema change advances the minor and needs an entry in `src/Bifrost.Platform.Contracts/schemas/breaking-changes.allowlist.json`.
- Never hand-edit `Generated/` or `schemas/`. `AGWF` ids come from `AgwfCatalog.tsp`; never quote one as a literal in production code.
- Declare a referential rule that JSON Schema cannot express with `@references` in the TypeSpec. The Zod emitter fails closed on a keyword that it does not lower.
- The format 4 fixtures are `src/Bifrost.Platform.Contracts/fixtures/service-definition-v4/cases.json`: a valid and a wrong-type document for each slot. After a change to a document, run `contracts/sdk/test/fixtures/canonical/oracle.py`, which writes `canonical` and `digest` and shares no code with the SDK.
- The TypeScript SDK in `contracts/sdk/` takes every type and validator from `@lvlup-sw/bifrost-contracts` and writes none by hand. `scripts/ci/contracts.sh` runs its tests on Node 22 and 24. After a change to the authoring output, run `npm --prefix contracts/sdk run golden:write` and review the diff of `test/golden/`.

### Public API and packed-artifact probes

```bash
bash scripts/check-unshipped-against-tag.sh           # PublicAPI.Unshipped.txt against the last tag
bash scripts/check-builder-api-stability.sh
bash scripts/ci/release-dry-run.sh                    # packs the product roster from a throwaway local tag
dotnet pack bifrost.slnx -c Release -o ./packages && bash scripts/verify-generator-consumer-build.sh ./packages
bash scripts/pack-to-local-feed.sh ./local-feed && bash scripts/verify-basileus-smoke.sh ./local-feed
```

`dotnet pack` requires the .NET 11 SDK.

### Docs site

```bash
cd docs && npm ci && npm run dev     # npm run build for production; published at https://lvlup-sw.github.io/bifrost/
```

## Architectural Constraints (enforced)

The catalog is `docs/architecture/invariants/` (one file per invariant, with the deterministic checks) and its machine-readable twin `.exarchos/invariants.md`. `tests/Bifrost.Architecture.Tests` keeps the two paired and runs the mechanical checks. Read the file of an invariant before you change what it covers.

1. **U-1** Workflows lower through the generator into portable service graphs and run durably only as pure SQL through `Bifrost.Durable`. No `Saga`, no Marten, and Wolverine only in the two opt-in adapters.
2. **U-2** The ontology is analyzers and descriptors, self-contained: no Wolverine or Marten, no source generator.
3. **U-3** MCP is first-class and tracks the current protocol revision (2026-07-28).
4. **U-4** The workflow DSL uses domain words, never `Node`, `Edge`, `Vertex` or `Graph` on the authoring surface.
5. **U-5** Three validation tiers (builder-runtime, analyzer, emitter); every case has a stable `AGWF*` or `AONT*` id.
6. **U-6** DSL and descriptor types are sealed by default; extension is composition.
7. **U-7** Immutable record state; steps return a new state and never mutate their input.
8. **U-8** Descriptor identity is `ClrType` or `SymbolKey`, both first-class; no unconditional `ClrType` dereference.
9. **U-9** Public API follows .NET conventions. Every packable `src/` library tracks its whole surface in PublicAPI baselines, and a convention fix is a clean break with no `[Obsolete]` shim. Review new surface with `docs/architecture/api-review-checklist.md`.
10. **U-10** Only a current owner mutates protected state: one store operation takes the lock, checks the expected claim and samples storage time once.
11. **U-11** Only committed changes escape: participants stage, and only the commit owner issues the receipt a publisher accepts.
12. **U-12** Every durable nonterminal state has a recovery path, committed with the evidence a fresh host needs.
13. **U-13** Identities describe one lifetime and one scope; a history result never drives an active command.
14. **U-14** Admission conserves resources: every reservation is transferred, queued or released exactly once.
15. **U-15** Providers conform to the capabilities they advertise: narrow interfaces, no silent fallback, an independent oracle.
16. **U-16** Each time decision has one source; no ambient clock or entropy in deterministic code.
17. **U-17** Replays preserve intent: an exact replay returns the original decision, and changed content conflicts.
18. **U-18** Lifecycle owners control background work; a stale callback cannot act on a replacement generation.
19. **U-19** State determines available operations: closed outcomes with a required match.
20. **U-20** Benchmarks compare equal durability, transport and runtime settings, and prove a per-step checkpoint barrier before they report throughput.
21. **U-21** Each class of plumbing has one canonical owner and control flow stays flat: no raw buffer, Npgsql, JSON, cancellation, gate, graph or Roslyn plumbing outside its owner, and no callable deeper than two levels.

Where a shape must be the same in two runtimes, it lives in the contracts and nowhere else.

## Security Considerations

- **Secrets**: No secrets stored in the repository. Library consumers configure LLM providers through Microsoft.Extensions.AI.
- **Publishing**: The unified release uses GitHub OIDC and the account named in repository variable `NUGET_USER`. The publisher workflows consume the protected Buildkite handoff in the `bifrost-unified-publish` environment. See `docs/operations/service-release.md` for package ownership and replay.

## Releases

Two tag trains, contracts first: `bifrost-contracts-vX.Y.Z` publishes the NuGet and npm contract pair, and `vX.Y.Z` publishes the product packages in `eng/release/roster.json` (pre-release when the tag has a hyphen). `eng/release/release.sh TAG` runs a release from a clean checkout of main. `CHANGELOG.md` is written by hand; consumer notices go in `docs/handoffs/`.

## Documentation Index

| Topic | Location |
|---|---|
| Where to find a component, its tests and its procedure | `docs/adrs/system-index.md` |
| Design, decision records, integrations, theory | `docs/adrs/`, `docs/system-design.html` (diagrams) |
| Platform architecture and action calculus (published) | `docs/src/content/docs/reference/platform-architecture.md`, `docs/src/content/docs/reference/action-calculus.md` |
| Invariants and deterministic checks | `docs/architecture/invariants/` |
| Workflow-definition kernel v1; cross-assembly binding proof | `docs/architecture/kernel-v1.md`, `docs/architecture/cross-assembly-proof.md` |
| Performance targets and baselines | `docs/architecture/benchmarks/` |
| Design records, plans, specs, research (dated) | `docs/designs/`, `docs/plans/`, `docs/specs/`, `docs/research/` |
| Consumer upgrade notices | `docs/handoffs/` |
| Local CI, release, recovery and queue runbooks | `docs/operations/` |
| Generated AGWF catalog | `docs/diagnostics/` |
| Package choice by role | `docs/src/content/docs/reference/packages.md` |
| Roadmap tracker | lvlup-sw/bifrost#153 |

## Known Tech Debt

- **Dependency automation is half-wired (2026-09-10).** `.github/dependabot.yml` covers only `github-actions`; npm (`docs/`, `src/Bifrost.Platform.Contracts/`) and NuGet are assigned to Renovate by the org preset, but Renovate has never run on this repository (no Dependency Dashboard issue, no `renovate/*` branch — the app appears not to be installed) and Dependabot *security updates* are disabled at the repository level. Until one of them is switched on, npm advisories are cleared by hand (see the 2026-09-10 lockfile PR) and NuGet is clean by luck, not by process.
- `docs/diagnostics/agwf.md`'s `since` column still reads 2.11.0 / 2.13.0 for diagnostics that first shipped in 3.0.0-rc.1; correcting it narrows `AgwfCatalog.tsp` consts and is deferred to the Contracts 0.13.0 bump (#209).

## Scan Preferences

- **Focus Areas**: Security vulnerabilities, code quality, dependency hygiene
- **Ignore Patterns**: `**/bin/`, `**/obj/`, `**/node_modules/`, `.git/`, `TestResults/`, `coverage/`, `packages/`
- **Severity Threshold**: Report Medium and above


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
