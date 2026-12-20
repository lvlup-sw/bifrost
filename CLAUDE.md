# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

[AGENTS.md](AGENTS.md) is the canonical, tool-neutral instruction file (project overview, tech stack, security, known tech debt, scan preferences). This file adds what an agent needs in order to work here: the layout, the commands, where the architecture is written down, and the constraints that are enforced.

## Project Overview

Bifrost is a compiled, durable-execution runtime for agentic workflows, shipped as NuGet packages under `LevelUp.Bifrost*`. Three layers:

- **Workflow catalogs + generators.** A `[Service]` catalog declares pools, jobs, schedules and workflows as properties. A workflow is a `Routes.WorkflowDefinition<TState>` whose node properties (`Step`, `Dispatch`, `Branch`, `Fork`, `Join`, `Loop`, `Approval`, `Subworkflow`, `End`) are connected in one `Define` method, or a `Workflow<TState>` with a `Flow` plan. `Bifrost.Generators` compiles the catalog at build time into a validated `ServiceDefinition` graph, its digest, the role manifests (coordinator, dispatcher, worker) and the generated continuation bindings; a `.service.json` file enters the same path and yields the same digest. One planner, `WorkflowPlanner`, walks the graph locally and on both durable hosts. Every durable workflow transition commits through the shared PostgreSQL `WorkflowKernel` protocol. Invalid catalogs fail compilation with stable `BF*` and `AGWF*` diagnostics.
- **Ontology.** A descriptor model (`Bifrost.Ontology`) validated by Roslyn analyzers (`AONT*`), queried through object sets (in-memory and Postgres/pgvector providers), and exposed over MCP (`Bifrost.Ontology.MCP`, `.MCP.Hosting`). Since 3.0 the action calculus gives every action a declared contract (subject, requires, ensures, touches, authority, inverse) that the compiler checks.
- **Contracts.** `LevelUp.Bifrost.Contracts` is the TypeSpec-authored, language-neutral IR shared with the other runtimes: workflow definitions, gate classes, fork/compensation edges, abstention, action metadata and the AGWF catalog, generated to C# records, JSON Schema and Zod. basileus consumes the .NET packages; exarchos consumes the schemas; valkyrie and dynatoi consume the Ontology line.

The shop's .NET conventions (net10.0/.slnx, central package management, TUnit + NSubstitute with awaited assertions, guard clauses, `Result<T>`) apply — see the global USER-CONTEXT. **basileus is the reference implementation** and this repository follows its layout.

## Project Structure

```text
bifrost/
├── bifrost.slnx, Directory.Build.props, Directory.Build.targets, Directory.Packages.props, global.json
├── src/                          # 28 product projects, no test projects
│   ├── Bifrost/                     core catalogs and routes, service compiler, local runner, host preflight
│   ├── Bifrost.Durable*/            durable coordinator, allocator, supervisor on PostgreSQL + Marten + Wolverine; Redis backplane
│   ├── Bifrost.Quartz, .Schema*, .Client, .AspNetCore, .Aspire, .Inspector, .Testing, .WorkerRunner.Hosting, .Caching.Fusion
│   ├── Bifrost.Generators/          Roslyn source generator: service catalog compiler, role manifests, continuation bindings, .service.json import
│   ├── Bifrost.Platform.Contracts/           TypeSpec sources, generated records + JSON Schema, fixture corpus
│   ├── Bifrost.Contracts.Codegen/   the TypeSpec -> C# / schema / docs emitter
│   ├── Bifrost.Ontology*/           descriptor model + analyzers, MCP, MCP.Hosting, Npgsql, Embeddings
│   ├── Bifrost.Agents*, .Infrastructure, .Rag, .Benchmarks
│   └── Shared/                        source-shared helpers
├── tests/                        # every test project; one per product project, plus the cross-cutting ones
│   ├── Bifrost.*.Tests/             17 unit and integration projects, named for the project under test
│   ├── Bifrost.Architecture.Tests/  cross-cutting: invariants catalog + its deterministic checks
│   └── basileus-smoke/                PackageReference consumer probe (own .slnx, kept outside the props tree)
├── samples/                      # runnable examples building against src/ by ProjectReference
├── scripts/                      # codegen, schema diff, packed-artifact probes, drift checks
├── docs/                         # Astro + Starlight site (src/content/docs/) + the repo documents indexed below
├── .exarchos/invariants.md       # machine-readable invariants catalog (U-1..U-19), registered in .exarchos.yml
└── .agents/skills/               # agent skills; design-invariants wraps docs/architecture/invariants/
```

## Essential Commands

### Build and test

```bash
dotnet build bifrost.slnx
dotnet test --solution bifrost.slnx        # --solution is required on the .NET 10 SDK
```

Tests are **TUnit on Microsoft.Testing.Platform** (pinned in `global.json`). Assertions must be awaited — `await Assert.That(x).IsEqualTo(y);` — an un-awaited assertion silently passes. The build treats warnings as errors through `TreatWarningsAsErrors`. Follow the async continuation policy in [CONTRIBUTING.md](CONTRIBUTING.md). `dotnet test --filter` does **not** select tests in this repo; run one project or one class with the tree-node filter:

```bash
dotnet run --project tests/Bifrost.Ontology.Tests/Bifrost.Ontology.Tests.csproj -- --treenode-filter "/*/*/InMemoryTraversalIdentityTests/*"
```

Project-specific notes:

- The PostgreSQL-backed tests (for example `Bifrost.Ontology.Npgsql.Tests`, which skips unless `BIFROST_PG_TEST_CONN` is set) need the test services: `eval "$(scripts/ci/test-services.sh)"` starts them and exports the variables. See `docs/operations/local-ci.md`.
- `Bifrost.Contracts.Tests` needs Node 22+ (`npx tsp compile`); CI runs it in its own Node-provisioned job.

### Contracts

```bash
bash scripts/contracts-codegen.sh                                   # TypeSpec -> JSON Schema -> Generated/*.g.cs; CI's codegen guard asserts a clean tree afterwards
node scripts/contracts-schema-diff.mjs <previous-dir> <current-dir> <previous-version> <candidate-version>   # --allowlist defaults to src/Bifrost.Platform.Contracts/schemas/breaking-changes.allowlist.json
```

`scripts/contracts-codegen.sh` emits three targets from the one TypeSpec source: JSON Schema (`schemas/`), C# records (`Generated/*.g.cs`) and the Zod/TypeScript projection Exarchos pins (`Generated/zod/`, #219). Referential rules JSON Schema cannot express are declared with `@references` in the TypeSpec and lowered by the Zod emitter; the emitter fails closed on any JSON Schema keyword it does not lower.

The format 4 fixtures are one file, `src/Bifrost.Platform.Contracts/fixtures/service-definition-v4/cases.json`: a JSON array with a valid and a wrong-type document for each slot of each DR-3 function position. Each entry states `name`, `valid`, `document`, `canonical` (the RFC 8785 text) and `digest`, and the position metadata. `contracts/sdk/test/fixtures/canonical/oracle.py` writes `canonical` and `digest`; run it after a change to a document. Both archives ship the file (`contentFiles/any/any/service-definition-v4-fixtures/` in the NuGet package, `dist/platform/fixtures/service-definition-v4/` in the npm package). A position needs both documents, and each digest must be true, or `ServiceDefinitionV4FixtureTests` fails.

The TypeScript SDK `@lvlup-sw/bifrost` (DR-13) is in `contracts/sdk/`, with its own `package.json` and lockfile. It is private until the npm publisher is ready. It takes every type and validator from `@lvlup-sw/bifrost-contracts` (a `file:..` link to this tree) and writes none by hand. `scripts/ci/contracts.sh` runs its tests on Node 24 and on Node 22 (`/opt/node22/bin`, or `BIFROST_NODE22_BIN`). The canonical-byte fixtures in `contracts/sdk/test/fixtures/canonical/` and the stated bytes of the shared format 4 fixtures come from `oracle.py`, which shares no code with the SDK. After a change to the authoring output, run `npm --prefix contracts/sdk run golden:write` and review the diff of `test/golden/`.

Every change under `src/Bifrost.Platform.Contracts/` bumps `<ContractsVersion>` in `Bifrost.Contracts.csproj` (pre-1.0: a breaking change advances the minor and needs an allowlist entry; an additive change passes after any increment). Hand-edits to `Generated/` or `schemas/` are rejected by CI. `AGWF` ids are single-sourced from `AgwfCatalog.tsp`; never quote one as a literal in production code.

### Public API and packed-artifact probes

```bash
bash scripts/check-unshipped-against-tag.sh           # PublicAPI.Unshipped.txt vs the last tag
bash scripts/check-builder-api-stability.sh
bash scripts/ci/release-dry-run.sh                    # packs the product roster from a throwaway local tag, as the release would
dotnet pack bifrost.slnx -c Release -o ./packages && bash scripts/verify-generator-consumer-build.sh ./packages   # packaged analyzers really enforce #167/#169
bash scripts/pack-to-local-feed.sh ./local-feed && bash scripts/verify-basileus-smoke.sh ./local-feed              # the basileus-consumed surface still compiles from the nupkg
```

### Docs site

```bash
cd docs && npm ci && npm run dev     # npm run build for the production build; published at https://lvlup-sw.github.io/bifrost/
```

Content lives under `docs/src/content/docs/` (Starlight content collections). `docs/diagnostics/agwf.md` is generated from the AGWF catalog — do not hand-edit it, and do not move it (the codegen guard keys on the path).

## Architecture

Read these; do not duplicate their content here:

- **Component map, glossary, diagnostics families, release trains** — `docs/adrs/system-index.md`.
- **The design** (why a compiled service graph, the DSL vocabulary, persistence modes, the ontology layer) — `docs/adrs/design.md`, and the published `docs/src/content/docs/reference/platform-architecture.md` (§4.14 for the ontology).
- **The action calculus** (contracts on actions, the proof kernel, compensation, the static-proof boundary) — `docs/src/content/docs/reference/action-calculus.md`.
- **System design page** (diagrams) — `docs/system-design.html`.

Quick orientation only: the DSL produces *definitions*; `Bifrost.Generators` compiles them into service graphs and role manifests; only `Bifrost.Durable` knows how Wolverine and Marten compose; the ontology is analyzers plus a runtime descriptor model and never a source generator; Contracts is the only place a shape both runtimes must agree on may live.

## Architectural Constraints (enforced)

The invariants catalog is `docs/architecture/invariants/` (U-1..U-19, one file each, with the deterministic checks) and its machine-readable twin `.exarchos/invariants.md`. `tests/Bifrost.Architecture.Tests` keeps the two paired and runs the mechanical checks in CI.

1. **U-1** Workflows lower through the source generator into portable service graphs and role manifests, and run durably only through `Bifrost.Durable` (PostgreSQL, Marten, Wolverine outbox); no hand-written or generated `Saga`, and no Wolverine/Marten dependency in `src/Bifrost`.
2. **U-2** The ontology is analyzers + descriptors, self-contained; no Wolverine/Marten dependency, no source generator.
3. **U-3** MCP is first-class and tracks the current protocol revision (2026-07-28); `_meta`, `OutputSchema`, `resultType` everywhere.
4. **U-4** The workflow DSL uses domain words, never `Node` / `Edge` / `Vertex` / `Graph` on the authoring surface.
5. **U-5** Three validation tiers (builder-runtime, analyzer, emitter); every case has a stable `AGWF*` / `AONT*` id.
6. **U-6** DSL and descriptor types are sealed by default; extension is composition, not subclassing.
7. **U-7** Immutable record state; steps return a new state, never mutate their input.
8. **U-8** Descriptor identity is `ClrType` or `SymbolKey`, both first-class; no unconditional `ClrType` dereference.
9. **U-9** Public API follows .NET conventions (FDG, Microsoft.Extensions DI/options/hosting/logging); every packable project tracks its whole public surface in PublicAPI baselines, no tracking rule is silenced, generated code stays internal, and convention fixes are clean breaks with no `[Obsolete]` shims. `eng/analyzers/api-conventions.globalconfig` makes the stock CA API rules errors in packable libraries; review new surface with `docs/architecture/api-review-checklist.md`.
10. **U-10** Only a current owner mutates protected state: one store operation takes the lock, checks the expected claim and samples storage time once; a stale claim writes nothing.
11. **U-11** Only committed changes escape: enlisted participants stage, only the commit owner issues the receipt a publisher accepts, and an unknown commit is reconciled by the original identity.
12. **U-12** Every durable nonterminal state has a recovery path: each position is committed with the evidence a fresh host needs to resume it.
13. **U-13** Identities describe one lifetime and one scope: distinct types for distinct identifiers, and a history result never drives an active command.
14. **U-14** Admission conserves resources: one admission owner per physical budget, and every reservation is transferred, queued or released exactly once.
15. **U-15** Providers conform to the capabilities they advertise: narrow capability interfaces, no silent fallback, and an oracle independent of the engines.
16. **U-16** Each time decision has one source: storage clock for leases, recorded instant for replay, injected `TimeProvider` for local timeouts; no ambient clock or entropy in deterministic code.
17. **U-17** Replays preserve intent: identity-only and content-checked requests are distinct, an exact replay returns the original decision and changed content conflicts.
18. **U-18** Lifecycle owners control background work: only the running view admits work, and a stale callback cannot act on a replacement generation.
19. **U-19** State determines available operations: closed outcomes with a required match, and contradictory wire values rejected at the adapter.

U-10..U-19 name an owner, a construction, compilation and conformance answer and a v4.2.0 scope each. v4.2.0 enforces them on the workflow path (`Bifrost`, `Bifrost.Durable`, `Bifrost.Server`); every other Npgsql boundary is a recorded exception in `eng/conventions/exceptions.json` that expires at 4.3.0.

## Releases

Two tag trains, contracts first: `contracts-vX.Y.Z` publishes `LevelUp.Bifrost.Contracts` (must equal the pinned `<ContractsVersion>`); `vX.Y.Z` publishes the product packages listed in `eng/release/roster.json` (MinVer, `MinVerTagPrefix=v`, pre-release when the tag has a hyphen). Both publish through nuget.org Trusted Publishing behind the `nuget-publish` environment approval — see the Security section of `AGENTS.md`. `CHANGELOG.md` is hand-rolled; the consumer notice goes in `docs/handoffs/`.

## Documentation Index

| Topic | Location |
|---|---|
| System component map, glossary, diagnostics, release trains | `docs/adrs/system-index.md` |
| System design page (diagrams) | `docs/system-design.html` |
| The design, integrations, package inventory, theory | `docs/adrs/` |
| Architectural invariants (U-1..U-19) + deterministic checks | `docs/architecture/invariants/` and `.exarchos/invariants.md` |
| Boundaries that v4.2.0 does not convert to U-10..U-19 (each expires at 4.3.0) | `eng/conventions/exceptions.json` |
| Engineering convention design (Part I) and plan | `docs/designs/2026-12-17-portable-workflows-dotnet-runtime.md`, `docs/plans/2026-12-17-portable-workflows-dotnet-runtime.md` |
| Workflow-definition kernel v1 (reserved kinds, carried-not-proved slots) | `docs/architecture/kernel-v1.md` |
| Cross-assembly binding proof (the portable proof catalog, its refusals, adoption) | `docs/architecture/cross-assembly-proof.md` |
| Performance targets and baselines | `docs/architecture/benchmarks/` |
| Design records (dated) | `docs/designs/` (superseded ones in `docs/designs/archive/`) |
| Implementation plans (dated) | `docs/plans/` (superseded roadmaps in `docs/plans/archive/`) |
| Specs and research (dated) | `docs/specs/`, `docs/research/` |
| Cross-repo handoffs and consumer upgrade notices | `docs/handoffs/` |
| Generated AGWF catalog and failure-mode enumeration | `docs/diagnostics/` |
| Published documentation source | `docs/src/content/docs/` (learn, guide, reference, examples) |
| Contracts package README | `src/Bifrost.Platform.Contracts/README.md` |
| Roadmap tracker | lvlup-sw/bifrost#153 |


<!-- remit:binding:start -->
<!-- remit-managed: remit on-ramp shim | imports AGENTS.md | content-sha256:918b1c90559355ef -->
@AGENTS.md
<!-- remit:binding:end -->
