# Bifrost architectural invariants

One file per invariant. Each states the rule, the acceptance questions a design
or diff must answer, the repo-grounded checks that prove the rule holds today,
the overlap with the generic `axiom` dimensions, a severity guide and a worked
violation with its fix. [`deterministic-checks.md`](deterministic-checks.md)
collects the mechanical grep and structural patterns per invariant.

| Id | Formerly | Rule | Default severity |
|---|---|---|---|
| [U-1](U-1-workflow-durability-via-wolverine-marten.md) | INV-1 | Workflows compile into portable service graphs via `Bifrost.Generators` and execute durably via pure-SQL `Bifrost.Durable` (`LevelUp.Bifrost.Schema` + `WorkflowKernel`), with Wolverine isolated to the opt-in adapters `Bifrost.Durable.Wolverine` and `Bifrost.Durable.RabbitMQ` and zero Marten | blocking |
| [U-2](U-2-ontology-analyzer-only-self-contained.md) | INV-2 | The ontology uses Roslyn analyzers (never generators) and takes no Wolverine or Marten dependency | blocking |
| [U-3](U-3-mcp-first-class-latest-spec.md) | INV-3 | MCP is first-class and tracks the current protocol revision (2026-07-28) | advisory |
| [U-4](U-4-concrete-dsl-nomenclature.md) | INV-4 | The workflow DSL uses concrete domain nomenclature, never graph-theory terms | advisory |
| [U-5](U-5-three-tiered-validation-stable-diagnostic-ids.md) | INV-5 | Three validation tiers with stable `AGWF*` / `AONT*` diagnostic ids | blocking |
| [U-6](U-6-sealed-by-default.md) | INV-6 | DSL and descriptor types are sealed by default | blocking |
| [U-7](U-7-immutable-record-state.md) | INV-7 | Immutable record state; step results never mutate their input | blocking |
| [U-8](U-8-polyglot-identity.md) | INV-8 | Polyglot identity: `ClrType` or `SymbolKey`, both first-class | blocking |
| [U-9](U-9-idiomatic-dotnet-public-api.md) | — | The public API follows .NET conventions, and every shipped member is tracked in a PublicAPI baseline | blocking |
| [U-10](U-10-only-a-current-owner-mutates-protected-state.md) | — | Only a current owner can mutate protected state | blocking |
| [U-11](U-11-only-committed-changes-escape.md) | — | Only committed changes may escape | blocking |
| [U-12](U-12-every-durable-nonterminal-state-has-a-recovery-path.md) | — | Every durable nonterminal state has a recovery path | blocking |
| [U-13](U-13-identities-describe-one-lifetime-and-scope.md) | — | Identities describe one lifetime and one scope | blocking |
| [U-14](U-14-admission-conserves-resources.md) | — | Admission conserves resources | blocking |
| [U-15](U-15-providers-conform-to-advertised-capabilities.md) | — | Providers conform to the capabilities they advertise | blocking |
| [U-16](U-16-each-time-decision-has-one-source.md) | — | Each time decision has one source | blocking |
| [U-17](U-17-replays-preserve-intent.md) | — | Replays preserve intent | blocking |
| [U-18](U-18-lifecycle-owners-control-background-work.md) | — | Lifecycle owners control background work | blocking |
| [U-19](U-19-state-determines-available-operations.md) | — | State determines available operations | blocking |
| [U-20](U-20-benchmark-parity.md) | — | Benchmark parity and durability barrier enforcement | blocking |
| [U-21](U-21-canonical-substrate-and-zero-arrow.md) | — | Each class of plumbing has one canonical owner, and every callable keeps its control flow within two levels | blocking |
| [U-22](U-22-representation-conservation-and-amortized-execution.md) | — | Hot-path payloads conserve one canonical UTF-8 or typed representation, topology and digests are precomputed once, and PostgreSQL OLTP writes amortize shared contention rows under generic plans | blocking |
| [U-23](U-23-single-path-cutover-live-wiring-and-optimal-defaults.md) | — | Changes cut over to one clean path with zero legacy shims, every new code path and SQL function is wired in production across hosts, and optimizations are active in out-of-the-box defaults | blocking |
| [U-24](U-24-bounded-verification-cost-and-amortized-ci.md) | — | Verification cost scales with the real work under test: zero IDE-only analyzer tax, shared compilation and pooled test substrates, dynamic shipping-only coverage, and bounded CI lane triggers and test durations | blocking |

## Two representations, one catalog

- **This directory** is the prose catalog people read and cite.
- [`.remit/invariants.md`](../../../.remit/invariants.md) is the
  machine-readable twin (schema-version 3, user tier) that remit loads at
  design and review time through [`.remit.yml`](../../../.remit.yml). Its
  `references` point back here.

U-10 to U-19 take their text from Part I of [the portable workflows design](../../designs/2026-12-17-portable-workflows-dotnet-runtime.md). U-21 comes from the plumbing audit of December 2026 and adds `BFI019`–`BFI026`, `BFT000` and `BFT005`–`BFT008`. U-22 comes from the v4.2.0-rc2 runtime/PostgreSQL kernel and caching profiling campaigns and adds `BFI029`–`BFI031`, `BFI036`, and `PG014`–`PG016` alongside tightened `BFI005`, `BFI021`, `BFI022`, `BFI028`, and rewired `PG006`. U-23 comes from the January 2027 single-path cutover, live-wiring, and default-parity audit and adds `BFI032`–`BFI034`, `BFT009`, and `PG017`–`PG018`. U-24 comes from the January 2027 CI cost and verification cutover and adds `BFI035`, tightened `BFI013`, and Checks `24.1`–`24.6`. All active analyzer rules (`BFI000`–`BFI036`, `BFT000`–`BFT009`) and SQL gates (`PG001`–`PG018`) run as errors across their enrolled rings, and [`eng/conventions/exceptions.json`](../../../eng/conventions/exceptions.json) is permanently locked empty (`allowNew: false`).

Change them together. `tests/Bifrost.Architecture.Tests` asserts that every
`U-N` in the catalog has exactly one `U-N-*.md` here and vice versa, and that
every referenced path exists.

## Why the ids changed from INV-N to U-N on 2026-09-10

remit reserves the `INV-*` namespace for its own substrate catalog and rejects
`INV-*` ids in a user-tier catalog, so the catalog could not be registered under
the old names. The rules themselves did not change. Specs, CHANGELOG entries and
issues written before that date keep the `INV-N` spelling as history; read
`INV-N` as `U-N`.

## Where they are used

- Use the `bifrost-design-invariants` skill in `.agents/skills/` to check designs
  and diffs against the catalog before `remit prepare` and `remit settle`.
- The mechanical checks run as tests, so a stale deny-list fails loudly instead
  of returning zero hits (the failure mode that motivated tracking the catalog,
  lvlup-sw/bifrost#178).
