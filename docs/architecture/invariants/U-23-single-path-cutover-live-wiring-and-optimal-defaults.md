# U-23: Single-path cutover, live production wiring, and optimal defaults

Every architectural change, schema evolution, and runtime optimization cuts over cleanly to one live code path per concern, is wired end-to-end across production entry points and hosts, and runs out of the box under optimal defaults with zero `[Obsolete]` shims, `@deprecated` surface, unowned `Legacy*` types, coexisting `V1`/`V2` stacks, or opt-out fast-path toggles. Violations fail compilation or architecture gates (`BFI032`–`BFI034`, `BFT009`, `PG017`–`PG018`), with `eng/conventions/exceptions.json` permanently empty.

Source: the post-v4.2.0-rc2 repository cutover, dual-host wiring, and default-parity audit of January 2027. Rule family: `BFI032`–`BFI034`, `BFT009`, `PG017`–`PG018`, tightened `BFI010`, `BFI022`, and `BFI028`, and `DefaultConfigurationParityTests`.

## Owner

- **Clean breaks and single-version contracts/SQL:** `src/Bifrost.Platform.Contracts/`, `contracts/`, `src/Bifrost.Schema/` (`Bifrost.Schema` and `Bifrost.Schema.Tool` own one-way historical schema drains), and `eng/Bifrost.Analyzers/` (`BFI032`, `BFT009`, `PG018`).
- **Live production wiring and dual-host parity:** `src/Bifrost.Durable/`, `src/Bifrost.Server/`, `src/Bifrost.Infrastructure/`, and `eng/Bifrost.Analyzers/` (`BFI033`, `PG017`, tightened `BFI010`, `BFI022`, `BFI028`).
- **Optimal defaults and benchmark parity:** `src/` options and registration extensions, `benchmarks/`, `eng/Bifrost.Analyzers/` (`BFI034`), and `tests/Bifrost.Architecture.Tests/`.

## Three answers

- **Construction** — Replace superseded contracts, runtime fallbacks, and SQL functions in place rather than keeping parallel `V1`/`V2` or `Legacy*` paths. Wire every new kernel lane, store method, and SQL function into live production execution across both `Bifrost.Durable` and `Bifrost.Server`. Set options and DI registrations to the fastest safe configuration out of the box without boolean fast-path disable toggles or benchmark-only throughput overrides.
- **Compilation** — `BFI032` and `BFT009` reject `[Obsolete]`, `@deprecated`, unowned `Legacy*`/`Backcompat*` symbols, coexisting `*V1`/`*V2` sibling types, and internal `out _`-discarding forwarding shims across Rings 1–3 and TypeScript. `BFI033` enforces Ring 1 reachability from production roots (allowing `[TestSeam(Reason = "...")]` only on pure read-only inspection probes), and `BFI034` bans fast-path disable booleans, unbounded or non-positive cache capacities, and degenerate `GroupCommitLane` batching settings.
- **Conformance** — `PG018` enforces at most one live `_v<N>` SQL function generation per callable stem in `ReplayActiveSchema` and `scopes.json` (`BFI001`) with zero function-name skips in `PG001`–`PG018`. `PG017` rejects unreachable SQL functions, `WorkflowCapabilityMatrixTests` enforces per-host uniqueness and dual-host `[WorkflowVerb]` parity, and `DefaultConfigurationParityTests` proves zero-config DI registrations match the benchmark runtime profile.

## Enforcement scope

- **Rings 1–3 and TypeScript (`BFI032`, `BFT009`)** — Active across all Ring 1, Ring 2, and Ring 3 C# projects and all enrolled TypeScript sources. Historical database upgrade drains exist only in declared `Bifrost.Schema` and `Bifrost.Schema.Tool` migration owners.
- **Ring 1 and PostgreSQL schema (`BFI033`–`BFI034`, `PG017`–`PG018`)** — `PG018` scans the replayed `Up()` state of `src/Bifrost.Schema/` and `eng/Bifrost.Analyzers/scopes.json`, `BFI033` and `PG017` close unwired code and dark SQL paths, and `BFI034` + `DefaultConfigurationParityTests` lock optimal defaults in `src/` and `benchmarks/`.
- **Exceptions** — [`eng/conventions/exceptions.json`](../../../eng/conventions/exceptions.json) remains empty (`allowNew: false`).

## Rationale

Retaining legacy fallback branches, unreferenced SQL functions, single-item forwarding shims, or opt-in performance flags turns every optimization campaign into recurring manual audits: benchmarks measure a tuned path that default callers do not run, one host lags behind the other, or dead compatibility branches hide serialization and indexing overhead. Enforcing single-path cutovers, production reachability, and optimal defaults in the compiler and schema gates eliminates all three drift classes at build time.

## Rule family

| Rule | Enforces | Canonical owners / entry points |
|---|---|---|
| `BFI032` | No `[Obsolete]` across Rings 1–3; no `*Legacy*` / `*Backcompat*` / `*Deprecated*` declarations outside schema migration drains; no coexisting `*V1` and `*V2` sibling types in one namespace; no internal `out _`-discarding forwarding shims | Clean-break replacements; `Bifrost.Schema` / `Bifrost.Schema.Tool` migration drains |
| `BFT009` | No `@deprecated` JSDoc tags, `*Legacy*` / `*Backcompat*` symbols, or coexisting `*V1` and `*V2` sibling declarations in enrolled TypeScript sources | Clean-break TypeSpec and SDK types |
| `PG018` | At most one live `_v<N>` SQL function generation per callable stem in `ReplayActiveSchema` and `scopes.json` (`BFI001`), with `Down()` stripped and `DROP FUNCTION` honored across all `PG*` gates | Single active `bifrost_*.*_v<N>` generation per operation |
| `BFI033` / `PG017` | Every Ring 1 internal type/member and every active SQL function is transitively reachable from live production roots (or marked `[TestSeam(Reason = "...")]` for pure read-only probes only) | Production DI, hosted services, HTTP routes, and dual-host workflow verbs |
| `BFI034` | No fast-path/substrate opt-out booleans (`Use*Cache`, `EnableEager*`, `EnableFused*`, `Fuse*`, `DisableFast*`, `*LegacyFallback*`), no nullable or non-positive cache capacities, `BifrostFusionCacheOptions.DisableTagging = true` by default, no Ring 1 `BoundedCache.Lfu(..., CacheMaintenance.Foreground)`, and no `GroupCommitLane` with constructor default `maxConcurrency < 2`, `maxBatchSize <= 1`, or `maxLinger <= TimeSpan.Zero` | Out-of-the-box `AddBifrost*` / `BoundedCache` defaults and `DefaultConfigurationParityTests` |

## Acceptance questions

- Does the change delete superseded `V1`, `Legacy*`, fallback, and forwarding paths in the same diff instead of leaving shims or `[Obsolete]` markers?
- Is every new C# method, `GroupCommitLane`, and PL/pgSQL function reachable from live production execution across both `Bifrost.Durable` and `Bifrost.Server`?
- Is the optimization active unconditionally in `src/` default options and DI registrations without requiring benchmark-only overrides?
- Does `ReplayActiveSchema` show at most one live `_v<N>` function per callable stem and zero unreachable SQL functions?

## Repo-grounded checks

- `eng/Bifrost.Analyzers/BfiCatalog.cs`: `BFI032`–`BFI034` bound to `U-23`
- `eng/Bifrost.Analyzers/scopes.json`: active enrollment across Rings 1–3 (`BFI032`) and Ring 1 (`BFI033`–`BFI034`)
- `tools/conventions/bifrost-ts-rules/`: `BFT009` clean-break TypeScript AST rule
- `tests/Bifrost.Architecture.Tests/PlPgSqlProtocolChecksTests.ConservationGates.cs`: `PG017` and `PG018` with broken controls
- `tests/Bifrost.Architecture.Tests/WorkflowCapabilityMatrixTests.cs`: per-type `BFI010` uniqueness and dual-host `[WorkflowVerb]` parity
- `tests/Bifrost.Architecture.Tests/DefaultConfigurationParityTests.cs`: zero-config runtime defaults, HTTP/2 stream limits, and benchmark parity
- `tests/Bifrost.Architecture.Tests/DeterministicChecksTests.cs`: Checks `23.1`–`23.5`
- [`deterministic-checks.md`](deterministic-checks.md): Checks 23.1 to 23.5

## Severity guide

- **HIGH:** A diff adds `[Obsolete]`, `@deprecated`, a coexisting `V1`/`V2` contract or SQL function, an unwired production store/lane/SQL function, or a fast-path opt-out flag that leaves default callers on a degraded path.
- **MEDIUM:** An internal `out _`-discarding shim, format-sniffing legacy fallback, or asymmetric single-host optimization lands without its counterpart host path.
- **LOW:** A migration drain or pure read-only `[TestSeam]` lacks clear scoping or broken-control coverage.
