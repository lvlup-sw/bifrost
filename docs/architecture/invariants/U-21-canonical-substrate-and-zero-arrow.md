# U-21: Canonical substrate and zero-arrow control flow

Each class of low-level plumbing has one canonical owner, and all other code reaches the raw API only through that owner. Every callable keeps its control flow within two levels and keeps its main path on the left margin. Both halves hold for every enrolled C# project and every enrolled TypeScript file, with no recorded exception and no suppression.

Source: the full-repository plumbing audit of December 2026, which found 14 classes of repeated plumbing and 10 latent defects in the copies. Rule family: `BFI019`–`BFI026`, the tightened `BFI001`, `BFI008`, `BFI011`, `BFI012` and `BFI018`, and `BFT000`–`BFT008`.

## Owner

The canonical owner types of `src/Shared/` and `contracts/sdk/src/` own the plumbing. `eng/Bifrost.Analyzers` and `tools/conventions/bifrost-ts-rules.mjs` own the enforcement. The author of a callable owns its geometry.

## Three answers

- **Construction** — Give each hazard class one owner type whose signature makes the defect unrepresentable: a retry transaction that has no commit method, a parameter builder that takes only a pooled column, a quoting function that returns its own type, a deadline scope that must translate its own timeout. Write each callable as guard clauses followed by one main path, and move an inner loop into a static helper.
- **Compilation** — `BFI019`–`BFI026` and the tightened `BFI001`, `BFI008`, `BFI011`, `BFI012` and `BFI018` report the raw API outside its owner and each arrow shape as a build error. `BFT000`–`BFT008` do the same for TypeScript through the type checker. `BFI000` and `BFT000` reject every suppression.
- **Conformance** — Closed-world enrollment tests compare the projects and files on disk with the scope files in both directions, so a new project or script cannot stay outside the rules. The analyzer self-host test runs the rules over the analyzer's own source. Unit tests of each owner replay the 10 defects that the audit found.

## Enforcement scope

- **v4.2.0 (Rings 1 to 3 and the TypeScript sources)** — `BFI019` is active for every Ring 1, Ring 2 and Ring 3 project. `BFI020` is active for every project that references Npgsql. `BFI021` is active for every Ring 1 and Ring 3 project. `BFI022`, `BFI023`, `BFI024` and `BFI026` are active for every Ring 1 project. `BFI025` is active for `Bifrost.Generators` and `Bifrost.Ontology.Generators`, and the self-host test applies it and `BFI019` to `eng/Bifrost.Analyzers`. `BFT000`–`BFT008` are active for `contracts/sdk/src/` and `contracts/typescript/`, and `BFT005` also covers every authored script. [`eng/conventions/exceptions.json`](../../../eng/conventions/exceptions.json) stays empty.
- **Second stack (new projects, scripts and plumbing classes)** — A new project or script is enrolled in the same change that adds it, because the enrollment tests fail until it is. A new class of plumbing gets an owner type under `src/Shared/` and a rule entry before its second copy lands.

Ring 1 is `src/`. Ring 2 is `tests/` and the test projects of `samples/`. Ring 3 is `eng/`, `benchmarks/`, `scripts/`, `verification/`, `contracts/` and the other projects of `samples/`. Ring 4 is the exact list of excluded projects in `RepositoryEnrollmentInventoryTests`; `eng/Bifrost.Analyzers` is in Ring 4, because the analyzer does not load into its own build; the self-host test covers it instead.

## Rationale

A copy of plumbing code repeats the hazard of the original and adds its own. The audit found an unbounded buffer that doubled until it overflowed, a commit inside a retry loop, a rented array that leaked on cancellation, a timeout reported as caller cancellation, a gate map that never evicted, identifiers quoted without escaping and an abort listener that missed an already-aborted signal. Each defect was in a copy and not in the best existing version of the same code. One owner for each class means one place to fix, one place to test and one name for a rule to permit.

Nested control flow hides these defects. A resource released three levels deep in a `finally` block, or a retry decided inside a `catch` inside a loop, is hard to review and easy to break with one added `continue`. A depth limit of two with guard clauses puts each exit at the left margin, where a reader sees it.

The limit does not favor slow code. A LINQ call or an array callback that takes a lambda counts as one level, the same as the loop it replaces, so an allocating chain never costs less depth than a `for` loop. The in-memory performance APIs stay free to use: `Span<T>`, `System.Buffers`, `SearchValues<T>`, `SequenceReader<T>`, `MemoryMarshal`, `BitOperations`, `TensorPrimitives` and `System.IO.Pipelines`. The rules ban only the leak-prone or unbounded patterns around them.

## Canonical owners

The C# owners are source-shared from `src/Shared/` unless the table gives another path. The TypeScript owners are in `contracts/sdk/src/`.

| # | Hazard class | Canonical owner | Rule |
|---|---|---|---|
| 1 | A raw connection open that bypasses the pool re-entrancy check | `WorkflowConnectionScope` with `OpenAsync` for scoped work, `OpenRetainedAsync` or `OpenRetainedScopeAsync` for a session handed to a long-lived owner, and `OpenDedicatedAsync` for an unpooled `LISTEN` session | `BFI011` (tightened) |
| 2 | A manual buffer that grows over a stream, hand-written NDJSON framing, or a copy of a pooled `IBufferWriter<byte>` | `BoundedStreamReader`, `BoundedNdjsonFrameReader`, `NdjsonPipeReader`, `PooledByteBufferWriter`; at the HTTP boundary, `BoundedIngress` and `Http2RelayClient` (`src/Bifrost.Server/`) | `BFI012` (tightened), `BFI021` |
| 3 | A retry loop over a transient PostgreSQL fault, or a commit inside the retried block | `PostgresTransientRetry` with `ScopedPgTransaction`, and `FencedCommit` | `BFI020` |
| 4 | A fresh array for each `UNNEST` column, a raw `IsDBNull` check, or `AddWithValue` | `PgParamBuilder`, `PooledUnnestColumn<T>`, `PooledUnnestBatch`, `PgRowReader` | `BFI020`, `BFI011` |
| 5 | A `[ThreadStatic]` `Utf8JsonWriter` cache, a second canonical JSON writer, or `JsonDocument.Parse(...).RootElement.Clone()` | `PooledJsonWriterScope`, `CanonicalJsonDigest` (`src/Bifrost.Durable/Workflow/Execution/`), `DetachedJson` | `BFI022`, `BFI011` |
| 6 | A hand-built `NpgsqlDataSource`, a hand-quoted SQL identifier, or a hand-written `LISTEN` loop | `BifrostNpgsqlDataSourceDefaults`, `PgIdentifier` (returns `QuotedPgIdentifier` or `QualifiedPgObject`), `PostgresNotificationSession` | `BFI020`, `BFI001` (tightened) |
| 7 | A raw `ArrayPool<T>.Shared.Rent` with a `try`/`finally` return | `PooledArrayLease<T>`, `ValueByteBuffer` | `BFI021`, `BFI011` |
| 8 | A linked `CancellationTokenSource` with `CancelAfter` and a hand-written test for which token fired | `DeadlineScope` (`Start` with `Translate`, or `ExecuteAsync`), `ChannelCoalesceReader` | `BFI023` |
| 9 | A raw asynchronous semaphore wait, binary gate, wake or keyed map of semaphores | `AsyncPermitGate`, `AsyncMutex`, `KeyedAsyncMutex<TKey>`, `AsyncMonotonicWakeSignal` | `BFI018` (tightened), `BFI008` (tightened), `BFI011` |
| 10 | An open-coded loop over the set bits of a word | `BitMask64` (`SetBits`, `SetBitsRotated`) | `BFI024` |
| 11 | An ad-hoc breadth-first or depth-first walk, or a recursive cycle detector, over a model type | `BoundedGraphWalk<TNode>`, `WorkflowGraphWalk`, `DirectedCycleDetector` | `BFI024` |
| 12 | A SHA-256 over `Encoding.UTF8.GetBytes(...)`, or a second cosine similarity | `Utf8Sha256`, `VectorMath` | `BFI021` |
| 13 | Roslyn plumbing: `symbol.Locations[0]`, an inline `Nullable<T>` unwrap, a wrapper-stripping loop, an unchecked attribute argument index | `RoslynUnwrap`, `RoslynSymbols` | `BFI025` and the analyzer self-host test |
| 14 | TypeScript plumbing: a raw `abort` listener, hand-written NDJSON framing, a timestamp cut out of a key by offset, a hand-written transport header check | `bindAbort`, `linkAbortController`, `BoundedUtf8StreamReader.readNdjsonLines`, `NdjsonFrameEncoder`, `ExpiryIndexKey`, `verifyFetchTransport` | `BFT001`–`BFT004`, `BFT006`, `BFT007` |
| 15 | An in-memory cache built in place: a `BitFaster.Caching` cache, builder or scheduler created with `new`, each with its own capacity, concurrency level and maintenance thread | `BoundedCache` (`Lru`, `Lfu`; `src/Shared/Caching/`) | `BFI021` |

In row 4, `BFI020` enforces the type of the column and not the origin of its array. `PgParamBuilder.Array` takes only a `PooledUnnestColumn<T>`, but `PooledUnnestColumn<T>.WrapBorrowed` and `PgParamBuilder.TextArray` accept an array that the caller owns, such as a reusable slot buffer or a small filter list. The rule does not detect a fresh array behind this borrow path, so a reviewer checks it. On a hot path, rent the column or reuse the buffer.

In row 15, `BFI021` reports the construction of a cache and not its use. Two things stay with the reviewer. A `ConcurrentDictionary` that holds computed values without a limit is a cache, and it belongs in `BoundedCache`. A read that finds a stale entry removes it with `TryRemove(new KeyValuePair<TKey, TValue>(key, stale))`, because the removal by key alone can delete a newer value. `BoundedCache` is for values that the host can compute or read again. A registry or replay history that must not lose an entry is not a cache.

Three packages back the owners of rows 2, 7 and 15 and the binary ledger format, and each has a fixed set of projects. `PackageBoundaryInventoryTests` compares the `PackageReference` items on disk with that set. `BitFaster.Caching` is referenced by `Bifrost`, `Bifrost.Infrastructure`, `Bifrost.Agents` and `Bifrost.Ontology.Embeddings`. `MemoryPack` is referenced by `Bifrost.Infrastructure` and `Bifrost.Agents` only, so no type of core `Bifrost` carries a serializer attribute. No product project references `CommunityToolkit.HighPerformance`: `PooledArrayLease<T>` and `PooledByteBufferWriter` replace its `SpanOwner<T>` and `ArrayPoolBufferWriter<T>`.

`BFI026` and `BFT008` cover the classes that this table does not name yet. In Ring 1, every `IDisposable` or `IAsyncDisposable` value is bound to a `using` declaration, stored in a field of a disposable owner, or passed on at once. A `try`/`finally` teardown is allowed only in `Dispose`, `DisposeAsync` and a type marked `[ResourcePrimitive]`. A loop that catches and retries is allowed only in a type marked `[RetryPolicy]`, or when the `ShouldRetry` method of such a type gates the `catch`. A method cannot carry that marker. `BackoffRetry` is the driver for a fault that is not a PostgreSQL transaction fault: it takes the caller's `TimeProvider` and its windows from `RetryTiming`. `PostgresTransientRetry` is the driver for the rest. `RetryPolicyInventoryTests` pins the exact set of marked types. The two marker attributes are in `eng/Bifrost.Analyzers/Markers/ConventionMarkers.cs`, and they are the only exemptions that a type can declare in source. Every other owner is one exact type name in `eng/Bifrost.Analyzers/scopes.json`.

## Zero-arrow geometry contract

`BFI019` applies five checks to each callable in C#. `BFT005` applies the first four to TypeScript and JavaScript. The limit is a constant of the rule; no scope file and no project can change it.

1. **Depth of at most two.** The depth starts at zero for each callable root; a type or a namespace adds nothing. Each of these adds one level: the body of an `if` that is not a guard clause, an `else` block, `for`, `foreach`, `while`, `do`, a `switch` statement, `try`, `catch`, `finally`, `lock`, a braced `using`, a lambda or a non-static local function inside a block that is already nested, a higher-order LINQ call that takes a lambda (in TypeScript, an array method that takes a callback), a conditional expression inside another conditional expression, and a `switch` expression inside a `switch` arm. These add nothing: a guard clause (an `if` without `else` whose body is one `return`, `continue`, `break` or `throw`), a `using` declaration, an `else if` chain and a single `switch` expression.
2. **No `else` after a terminal jump.** When the body of an `if` cannot reach its end, an `else` or `else if` branch is rejected. The C# rule decides reachability with the control-flow analysis of the compiler, so a `[DoesNotReturn]` call and a `switch` whose every section exits both count.
3. **No staircase `if`.** An `if` without `else` whose only statement is another `if` without `else` is rejected. Join the conditions with `&&`, use a recursive pattern, or write sequential guard clauses.
4. **No tail-wrapping `if`.** An `if` without `else` at the end of a callable or loop body, or followed only by `return;` or a `return` of `default` or a literal, is rejected when its body holds two or more statements or nested control flow. Invert the condition into a guard clause. One conditional statement at the end of a method, such as `if (dirty) Flush();`, is allowed.
5. **No capturing closure on the hot path.** In `Bifrost`, `Bifrost.Durable` and `Bifrost.Server`, a lambda or a non-static local function that captures a local or a parameter is rejected. Extract the inner loop into a synchronous `private static` helper, so that the fix for a depth finding does not add an async state machine.

## Acceptance questions

- Does the diff call a raw API from the table outside its owner, or add a second implementation of an owner?
- Does each new `WrapBorrowed` or `TextArray` call bind an array that the caller already owns, and not a fresh array for each command?
- Does a new kind of paired acquire and release use a `[ResourcePrimitive]` scope with a `using` declaration, and a new retry use `BackoffRetry` or `PostgresTransientRetry` instead of a new `[RetryPolicy]` type?
- Is every callable at depth two or less, with guard clauses first and no `else` after a jump?
- Did a depth finding get fixed with a static helper, and not with a LINQ chain, a capturing lambda or an `async` helper on a hot path?
- Is a new project, script or TypeScript file enrolled in the same change, and is `eng/conventions/exceptions.json` still empty?
- Does the diff add an exemption by class name, directory or file name instead of one exact owner type in `scopes.json`?

## Repo-grounded checks

- `eng/Bifrost.Analyzers/BfiCatalog.cs`: the entries `BFI019`–`BFI026`, each bound to U-21
- `eng/Bifrost.Analyzers/scopes.json`: one block for each of `BFI019`–`BFI026`, and the tightened symbols and owners of `BFI001`, `BFI008`, `BFI011`, `BFI012` and `BFI018`
- `tools/conventions/bifrost-ts-rules.mjs`: `BFT000`–`BFT008`, run by `scripts/ci/conventions.sh`
- `tests/Bifrost.Architecture.Tests/RepositoryEnrollmentInventoryTests.cs`, `NpgsqlBoundaryInventoryTests.cs` and `TypeScriptEnrollmentInventoryTests.cs`: the closed-world enrollment tests
- `tests/Bifrost.Analyzers.Tests`: the rule tests, `CatalogTests`, `ScopeFileTests` and the analyzer self-host test over `eng/Bifrost.Analyzers`
- `tests/Bifrost.Architecture.Tests/ZeroArrowPrimitivesTests.cs`: unit tests of the shared owners
- `tests/Bifrost.Architecture.Tests/RetryPolicyInventoryTests.cs`: the exact set of `[RetryPolicy]` types
- [`deterministic-checks.md`](deterministic-checks.md): Checks 21.1 to 21.7

## Severity guide

- **HIGH:** A raw API from the table is used outside its owner, an owner is copied, a suppression or an exemption by name is added, or a project or file is left out of enrollment.
- **MEDIUM:** A callable exceeds depth two or has an arrow shape, or a depth finding is fixed with an allocating chain or a capturing closure on a hot path.
- **LOW:** A new owner type has no unit test for the defect that it prevents.
