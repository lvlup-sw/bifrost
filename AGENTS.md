# AGENTS.md

## Project Overview

Bifrost is a .NET library for building durable agentic workflows. It provides deterministic orchestration for probabilistic AI agents through event-sourced persistence, enabling complete audit trails and reproducible decision histories.

The library bridges agent frameworks and workflow engines by treating each agent decision as an immutable event, allowing time-travel debugging and full auditability.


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

All Ring 1–3 projects (`src/`, `tests/`, `samples/`, `eng/`, `contracts/`, `scripts/`, `verification/`) compile with `BFI000`–`BFI018` as errors (`eng/Bifrost.Analyzers/scopes.json`), `contracts/sdk` enforces `BFT001`–`BFT004` (`npm --prefix contracts/sdk run conventions:check`), and SQL protocol checks enforce `PG001`–`PG007`. `eng/conventions/exceptions.json` is permanently locked empty (`allowNew: false`); `BFI000` rejects `#pragma warning disable` and `[SuppressMessage]` for `BFI*`, `VSTHRD002`, and `VSTHRD103`; `lvlup-policy` forbids `//` comments inside function bodies.

Reach for these canonical owners first rather than raw APIs:

- **SQL / Npgsql**: route through a declared `BFI001` store owner, `WorkflowConnectionScope`, and zero-alloc `SlotReservation` (`readonly struct`).
- **HTTP / ingress**: use `AuthenticatedRouteBuilders`, `BoundedIngress`, and `Http2RelayClient`.
- **Loops & drains**: use `TrackedLoopOwner` and `BatchDrainRunner.ForEachIsolatedAsync` (no detached `Task.Run` or sync-over-async).
- **Ring 2 tests**: use auto-linked `AsyncResourceStack`, `DeterministicLatch`, `RunScopedExchangeCounter`, and `StrictSequenceAssert` instead of raw `Task.Delay`, `Process.Start`, `CREATE DATABASE`/`CREATE ROLE`, `WebApplication.StartAsync`, or `.Zip`.
- **Nullability**: guard with `?? throw` or declaration XML doc rather than unexplained postfix `!`.
- **TypeScript SDK**: use `BoundedUtf8StreamReader`, `Http2Responder`, and `AttemptController.runFenced`.

## Tech Stack

- **Language**: C# (.NET 10)
- **Build**: MSBuild with central package management; `bifrost.slnx`, `Directory.Build.props/.targets` and `Directory.Packages.props` sit at the repository root (the lvlup-sw .NET layout, basileus being the reference)
- **Testing**: TUnit with NSubstitute for mocking
- **Code Generation**: Roslyn Source Generators
- **Code Quality**: StyleCop Analyzers, .NET Analyzers
- **Documentation**: Astro + Starlight (`@astrojs/starlight`, content-collection layout under `docs/src/content/docs/`)

## Key Dependencies

- **Microsoft.Extensions.AI** - AI abstractions for LLM integration
- **Microsoft.CodeAnalysis** - Roslyn APIs for source generation
- **Npgsql** - PostgreSQL driver for `Bifrost.Durable`, `Bifrost.Server`, and `Bifrost.Schema` (zero Marten or Wolverine dependencies in `Bifrost.Durable`)
- **Wolverine** - Opt-in external PostgreSQL transactional outbox and durable inbox adapter in `Bifrost.Durable.Wolverine`, and ordered delivery to RabbitMQ in `Bifrost.Durable.RabbitMQ` (no sagas)

## Code Organization

```
bifrost.slnx, Directory.Build.props, Directory.Build.targets, Directory.Packages.props, global.json
src/
├── Bifrost/                   # Core catalogs and routes, service compiler, local workflow runner, host preflight, Contracts (wire projection)
├── Bifrost.Generators/        # Roslyn source generator (service catalog compiler, role manifests, continuation bindings, .service.json import)
├── Bifrost.Durable/           # Pure-SQL durable coordinator, embedded workflow kernel, allocator, supervisor and PostgreSQL transport
├── Bifrost.Durable.Wolverine/ # Opt-in Wolverine PostgreSQL transactional outbox (End.Emit) and durable inbox adapter
├── Bifrost.Platform.Contracts/         # TypeSpec sources, Generated/*.g.cs, schemas/, fixture corpus — the shared IR spine
├── Bifrost.Contracts.Codegen/ # TypeSpec -> C# / JSON Schema / docs emitter
├── Bifrost.Ontology/          # Descriptor model, graph builder, object sets, action calculus
├── Bifrost.Ontology.Generators/  # Roslyn ANALYZERS only (AONT*)
├── Bifrost.Ontology.MCP/, .MCP.Hosting/, .Npgsql/, .Embeddings/
├── Bifrost.Agents/, .Agents.Mcp/, .Infrastructure/, .Rag/, .Benchmarks/
└── Shared/                      # source-shared helpers
tests/
├── Bifrost.*.Tests/              # one test project per product project (17), named for its subject
├── Bifrost.Architecture.Tests/   # cross-cutting: invariants catalog + deterministic checks
└── basileus-smoke/                 # PackageReference consumer probe; own .slnx; empty props stoppers keep it outside the build tree
contracts/                       # LevelUp.Bifrost.Contracts and the @lvlup-sw/bifrost-contracts npm package
└── sdk/                         # @lvlup-sw/bifrost, the TypeScript SDK (private): authoring, canonical bytes; Node 22 and 24
samples/                         # runnable examples (ProjectReference into src/)
scripts/                         # codegen, schema diff, packed-artifact probes, drift checks
docs/                            # Astro + Starlight site (src/content/docs/) + adrs/ architecture/ designs/ plans/ specs/ research/ handoffs/ diagnostics/
.exarchos/invariants.md          # machine-readable invariants catalog (U-1..U-20); .exarchos.yml registers it
.agents/skills/                  # agent skills (design-invariants indexes docs/architecture/invariants/)
```

Layout rules: `src/` holds product projects only, and every test project lives under `tests/`, named for the project it tests; dated documents are `YYYY-MM-DD-slug.md`; superseded material goes into an `archive/` subfolder of its own category, never a top-level `docs/archive/`. `docs/diagnostics/` is generated from the AGWF catalog and is a CI-guarded path — never move or hand-edit it.

## Security Considerations

- **Authentication**: Not applicable (library, not service)
- **Secrets Management**: No secrets stored in repository
- **External APIs**: Library consumers configure LLM providers via Microsoft.Extensions.AI
- **NuGet publishing**: The unified release uses GitHub OIDC and the account named in repository variable `NUGET_USER`. The three package publisher workflows consume the protected Buildkite handoff in the `bifrost-unified-publish` environment. See `docs/operations/service-release.md` for package ownership and replay.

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
