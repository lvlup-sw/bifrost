# Deterministic Checks

Mechanical grep / structural patterns that this skill can run against the diff or working tree to surface candidate findings. These are starting points for human or agent reasoning, not verdicts. A pattern match is a *signal*, not a conclusion — confirm by reading context.

Coverage is limited to invariants where mechanical detection adds value. The remaining invariants are reasoning-driven; their checks live in the corresponding `U-N-*.md` reference files.

Checks 1.1–1.4, 2.1–2.3, 3.2–3.5, 4.1, 5.1, 5.1b, 6.1, 6.2, 7.1, 7.2 and 8.3 run on every CI build as `DeterministicChecksTests` in `tests/Bifrost.Architecture.Tests` (one test per check id, anchored at the repo root so a moved path fails instead of returning zero hits); 3.1, 5.2, 5.3, 8.1 and 8.2 stay manual. Checks 10.1 to 10.5 run as `ConventionRegistrationTests` and `NpgsqlBoundaryInventoryTests` in the same project. Checks 21.1 to 21.7 run in the build of every enrolled project, in `scripts/ci/conventions.sh`, and as tests in `tests/Bifrost.Analyzers.Tests` and `tests/Bifrost.Architecture.Tests`.

## U-1: Workflows → service graphs → Bifrost.Durable

### Check 1.1: No Wolverine sagas

A class declaring `: Saga` (Wolverine's saga base) is a violation. Workflows compile to service graphs and run on `DurableCoordinator`; nothing emits or hand-writes a saga.

```bash
grep -rnE ':\s*Saga\b' src/ tests/ --include='*.cs' \
  | grep -vE '^(src|tests)/Bifrost.Generators|^tests/Bifrost.Architecture.Tests'
```

Expected: empty.

The scan covers every project under `src/` and `tests/`. Three are exempt, because each one
may contain the pattern: `src/Bifrost.Generators` and `tests/Bifrost.Generators*` quote it in
diagnostics and fixtures, and
`tests/Bifrost.Architecture.Tests` quotes every pattern it scans for. The exemptions are
written as a skip list, not as the scan's scope. Naming a handful of projects to scan is how
this gate goes blind — a saga added to any project outside that list returns zero hits.

### Check 1.2: Product projects stay free of Marten and isolate Wolverine to the opt-in adapters

No `.csproj` under `src/` (nor `Directory.Packages.props`) may reference `Marten`. Only the two opt-in adapters may reference `Wolverine`: `src/Bifrost.Durable.Wolverine/Bifrost.Durable.Wolverine.csproj` and `src/Bifrost.Durable.RabbitMQ/Bifrost.Durable.RabbitMQ.csproj`. No other project under `src/` may reference either adapter project, so no product project takes Wolverine transitively.

```bash
grep -rnE '<Package(Reference|Version)\s+Include="Marten' src/ Directory.Packages.props
grep -rnE '<PackageReference\s+Include="Wolverine' src/ \
  | grep -vE '^src/Bifrost\.Durable\.(Wolverine|RabbitMQ)/Bifrost\.Durable\.(Wolverine|RabbitMQ)\.csproj:'
grep -rnE '<ProjectReference\s+Include="[^"]*Bifrost\.Durable\.(Wolverine|RabbitMQ)\.csproj' src/ \
  | grep -vE '^src/Bifrost\.Durable\.(Wolverine|RabbitMQ)/'
```

Expected: empty.

### Check 1.3: Ad-hoc saga storage

```bash
grep -rnE 'class\s+\w*Saga(Store|Repository|Persistence)\b' src/ tests/ --include='*.cs'
```

Expected: empty.

### Check 1.4: Workflow kernel storage stays inside Bifrost.Schema, Bifrost.Durable, and Bifrost.Server

The versioned PostgreSQL workflow kernel (`bifrost_server` schema and `WorkflowKernel`) is owned by `Bifrost.Schema` and `Bifrost.Durable` (with `Bifrost.Server` as its remote HTTP adapter), and `Bifrost.Durable` takes no reference to `Bifrost.Platform.Contracts`. No other `src/` project may touch `bifrost_server.` or `WorkflowKernel`, and within `src/Bifrost.Durable` nothing outside `src/Bifrost.Durable/Workflow/` may subclass `WorkflowKernel`.

```bash
grep -rnE '\bbifrost_server\.|\bWorkflowKernel\b' src/ --include='*.cs' \
  | grep -vE '^src/(Bifrost\.Schema|Bifrost\.Durable|Bifrost\.Server)/'
grep -nE 'Bifrost\.Platform\.Contracts' src/Bifrost.Durable/Bifrost.Durable.csproj
```

Expected: empty.

## U-2: Ontology = analyzers + self-contained

### Check 2.1: Wolverine / Marten coupling in ontology projects

```bash
grep -rn 'Wolverine\|Marten' src/Bifrost.Ontology*/ \
  --include='*.cs' --include='*.csproj'
```

Expected: zero matches. (Currently zero — keep it that way.)

### Check 2.2: Source generator added to the ontology generators project

The ontology generators project must remain analyzer-only.

```bash
grep -rnE 'IIncrementalGenerator|ISourceGenerator|\[Generator\b' \
  src/Bifrost.Ontology.Generators/ \
  --include='*.cs'
```

Expected: zero matches.

### Check 2.3: Project role drift

```bash
grep -nE '<IsRoslynComponent>|<OutputItemType>|<ReferenceOutputAssembly>' \
  src/Bifrost.Ontology.Generators/Bifrost.Ontology.Generators.csproj
```

Expected: `IsRoslynComponent=true` with analyzer-style metadata. The presence of generator-specific MSBuild items (`<OutputItemType>Analyzer</OutputItemType>` combined with `[Generator]` attribute classes) flags drift.

## U-3: MCP first-class, latest spec (2026-07-28)

### Check 3.1: Response records missing `_meta` envelope

Every public response record under `Bifrost.Ontology.MCP` should expose `[JsonPropertyName("_meta")] ResponseMeta Meta`.

```bash
# Find response/result records that don't mention _meta:
grep -L '_meta' $(grep -rlE 'public\s+sealed\s+record\s+\w*(Result|Response)\b' \
  src/Bifrost.Ontology.MCP/ --include='*.cs')
```

Expected: empty (every result file mentions `_meta`).

### Check 3.2: Tool descriptors missing `OutputSchema`

```bash
grep -rL 'OutputSchema' \
  $(grep -rlE 'OntologyToolDescriptor|McpToolDescriptor' \
    src/Bifrost.Ontology.MCP/ --include='*.cs')
```

Expected: empty.

### Check 3.3: Deprecated protocol revision strings

```bash
grep -rn '2024-11-05\|2025-03-26\|2025-06-18\|2025-11-25' \
  src/Bifrost.Ontology.MCP/ src/Bifrost.Ontology.MCP.Hosting/ \
  src/Bifrost.Agents.Mcp/ \
  --include='*.cs' --include='*.md'
```

Expected: zero hits. (Modern code targets `2026-07-28` only.) The scope covers
`src/Bifrost.Agents.Mcp/` and `*.md` because the package README carries a
protocol pin and ships to the registry. Hosting is included so a pre-2026-07-28
response shape cannot be reintroduced on the SDK-bound `CallToolResult` bridge.

### Check 3.4: `CallToolResult` constructions omit `resultType`

Absent `resultType` is the pre-2026-07-28 response shape. Every
`new CallToolResult` (or `new()` inferred as one) in Hosting must assign
`ResultType`.

```bash
# Files that construct CallToolResult must mention ResultType:
grep -L 'ResultType' $(grep -rlE 'new CallToolResult|CallToolResult' \
  src/Bifrost.Ontology.MCP.Hosting/ --include='*.cs')
```

Expected: empty.

### Check 3.5: Tool descriptor missing optional `Icons`

```bash
grep -L 'Icons' src/Bifrost.Ontology.MCP/OntologyToolDescriptor.cs
```

Expected: empty. The property is optional and must stay null when unset —
do not flag a missing placeholder icon as a gap.

## U-4: Concrete workflow DSL nomenclature

### Check 4.1: Graph-theory terms in workflow DSL surface

Workflow DSL public surface must not contain `Graph`/`Node`/`Edge`/`Vertex` in code (excluding comments). Scoped to workflow DSL only — ontology DSL legitimately uses `Edge`/`Link` (domain terms).

```bash
grep -rinE '\b(graph|node|edge|vertex)\w*' \
  src/Bifrost/Builders/ src/Bifrost/Abstractions/ src/Bifrost/Definitions/ \
  --include='*.cs' \
  | grep -vE '^[^:]+:[0-9]+:\s*(//|\*)'
```

Expected: empty.


### Check 4.2 Workflow declaration names

[WorkflowVocabularyTests](../../../tests/Bifrost.Architecture.Tests/WorkflowVocabularyTests.cs) reads the shipped and unshipped API files across packages for both targets. It checks protected `Workflow<TState>` helpers, route declarations and extensions on workflow plans and routes. [UnifiedFlowParityTests](../../../tests/Bifrost.Generators.Tests/Services/UnifiedFlowParityTests.cs) compiles positive and negative examples and inspects Roslyn symbols, including generated workflow handles. Runtime operations and ontology vocabulary have separate meanings.

Use the [shared table](../../../eng/api/workflow-vocabulary.yml) for changes to either API. Keep it in the JSON subset of YAML so both checks can read it without extra dependencies. Put the rationale for any new entry here. The table reserves `Branch` for typed choices and `Scope` for repeated fragments. A reservation does not imply a shipped overload.

| Shipped declaration | Purpose |
| --- | --- |
| `Switch` and `When` | Ordered predicates with an optional fallback |
| `Parallel`, `Arm` and `RepeatWhile` | Fan-out and bounded iteration |
| `Emit`, `Compensate` and `CompensateJob` | Terminal messages and compensation |
| Route types `Sleep`, `Signal`, `Approval`, `Subworkflow` and `End` | Existing route equivalents of plan helpers `Delay`, `AwaitSignal`, `Approve`, `Call` and `Finish` |
| `Routes.NodeAttribute`, both arities of `Routes.WorkflowNode`, and `ApprovalReviewContract.Node` | Published route identities and review metadata. Keep these exact names for compatibility. New members still pass the naming check. |

The explicit controls pin the UTF-8 portable digest, three role manifest hashes, coordinator bindings and transition paths. The invoice uses six handwritten occurrence keys, nine binding attributes, nine binding methods and one policy argument. The separate control dispatches the same job under three explicit keys and ends silently. It uses four keys, four attributes, four methods and no policy argument. Only the latter exercises a path without signal or delay checkpoints. Compare execution eligibility separately against the available runtime.

## U-5: Three-tiered validation, stable diagnostic IDs

### Check 5.1: Duplicate diagnostic IDs in the authoritative catalog

A duplicate ID is a contract violation — consumers suppress by ID. AGWF identities live in the generated catalog; AONT identities are still authored constants; BFI identities of the internal analyzer live in `eng/Bifrost.Analyzers/BfiCatalog.cs`, the only file that quotes them.

```bash
grep -rhoE '"(AGWF|AONT|BFI)[0-9]{3,}"' \
  src/Bifrost.Platform.Contracts/Generated/AgwfCodes.g.cs \
  src/Bifrost.Ontology.Generators/Diagnostics/OntologyDiagnosticIds.cs \
  eng/Bifrost.Analyzers/BfiCatalog.cs \
  | sort | uniq -d
```

Expected: empty.

BF identities live in `eng/diagnostics/bf-catalog.json`: one entry for each id, with one meaning and the files that may report it. The test reads every `"BF###"` literal under `src`, also the codes that the generator turns into descriptors at run time. It fails on an id without an entry, on a file that reports an id that the catalog does not list for it, on a listed file that does not report its id, and on an id with two entries.

### Check 5.1b: Hand-authored AGWF literals in production diagnostics

Workflow descriptors must consume `AgwfCodes.*`, not quote `AGWF0xx`. This scan is the production-literal gate; it is not the catalog inventory.

```bash
grep -rhoE '"(AGWF)[0-9]{3,}"' \
  src/Bifrost.Generators/Diagnostics/ \
  --include='*.cs' \
  | sort -u
```

Expected: empty.

### Check 5.2: ID gaps (informational)

```bash
grep -rhoE '"(AGWF|AONT)[0-9]{3,}"' \
  src/Bifrost.Platform.Contracts/Generated/AgwfCodes.g.cs \
  src/Bifrost.Ontology.Generators/Diagnostics/OntologyDiagnosticIds.cs \
  | sort -u
```

Inspect output for gaps. Gaps are not violations themselves, but reusing one is. Retired IDs stay retired.

### Check 5.3: Removed IDs across releases

```bash
git diff <last-release-tag>..HEAD -- \
  'src/Bifrost.Generators/Diagnostics/' \
  'src/Bifrost.Ontology.Generators/Diagnostics/' \
  | grep -E '^-.*"(AGWF|AONT)[0-9]{3,}"'
```

Each removed ID is a back-compat break — must be gated on a major version bump.

## U-6: Sealed-by-default

### Check 6.1: Public non-sealed concrete classes in DSL/descriptor namespaces

```bash
grep -rnE '^\s*public class \w' \
  src/Bifrost/Builders/ src/Bifrost/Definitions/ src/Bifrost/Steps/ \
  src/Bifrost.Ontology/Descriptors/ \
  --include='*.cs' \
  | grep -vE '\b(sealed|static|abstract|partial)\b'
```

Expected: empty, or only audited exceptions. Note: `partial` is permitted because the SG may emit the second part — when seen, verify the emitted half is `sealed`.

### Check 6.2: Public `virtual` members in sealed-by-default surfaces

`virtual` on a class that ends up sealed is dead code; on a non-sealed class it advertises an extension point that may not be audited.

```bash
grep -rnE '^\s*public virtual ' \
  src/Bifrost/Builders/ src/Bifrost/Definitions/ src/Bifrost/Steps/ \
  src/Bifrost.Ontology/Descriptors/ \
  --include='*.cs'
```

Expected: empty unless explicitly justified.

## U-7: Immutable record state

### Check 7.1: Mutable setters in state types

Any `IWorkflowState` implementation should have `init;` properties, not `set;`.

```bash
grep -rlE ':\s*IWorkflowState\b' src/Bifrost/ samples/ --include='*.cs' \
  | xargs grep -nE '\{\s*get;\s*set;\s*\}'
```

Expected: empty.

### Check 7.2: Mutable collection types in state properties

```bash
grep -rlE ':\s*IWorkflowState\b' src/Bifrost/ samples/ --include='*.cs' \
  | xargs grep -nE '\b(List|Dictionary|HashSet)<'
```

Hits should use `ImmutableList<T>`, `ImmutableDictionary<K,V>`, or another truly immutable type. `IReadOnlyList<T>` is a view, not a substitute — only accept it when the backing collection is frozen after construction.

## U-8: Polyglot identity (`ClrType` OR `SymbolKey`)

### Check 8.1: Unconditional `ClrType` dereference

```bash
grep -rnE '\bClrType\s*!?\s*\.\w' src/Bifrost.Ontology/ --include='*.cs' \
  | grep -vE '(is\s+not\s+null|is\s+\{|\?\.)'
```

Each hit should have a preceding null check, pattern match, or null-conditional operator. If not, it's a polyglot violation.

### Check 8.2: `typeof(...)` reflection in ontology builder paths

```bash
grep -rnE '\btypeof\(' src/Bifrost.Ontology/Builder/ --include='*.cs'
```

Each hit must be reachable only when `ClrType is not null` (or equivalently gated).

### Check 8.3: Test fixture polyglot coverage

```bash
grep -rn 'SymbolKey\s*=' tests/Bifrost.Ontology.Tests/ --include='*.cs'
```

Expected: at least one match. Zero means the polyglot path is unexercised by tests.

## U-9: Idiomatic public API, fully tracked

### Check 9.1: Every packable library has PublicAPI baselines

After restore, verify the evaluated analyzer and baseline items. The build repeats this check on every target framework.

```bash
for csproj in $(find src -name '*.csproj'); do
  grep -qE '<IsPackable>\s*false|<PackAsTool>\s*true' "$csproj" && continue
  dir=$(dirname "$csproj")
  dotnet msbuild "$csproj" -nologo -t:VerifyBifrostAnalyzerProfiles -p:TargetFramework=net10.0
  for tfm in net10.0 net11.0; do
    for f in PublicAPI.Shipped.txt PublicAPI.Unshipped.txt; do
      [ -f "$dir/PublicAPI/$tfm/$f" ] || echo "$dir/PublicAPI/$tfm/$f: missing"
    done
  done
done
```

Expected: empty.

### Check 9.2: No PublicAPI tracking or overload rule is silenced

```bash
grep -rnE '<NoWarn>.*\bRS00(16|17|26|27|36|37|41)\b|dotnet_diagnostic\.RS00(16|17|26|27|36|37|41)\.severity\s*=\s*(none|silent|suggestion)|#pragma\s+warning\s+disable\b.*\bRS00(16|17|26|27|36|37|41)\b|SuppressMessage\(.*\bRS00(16|17|26|27|36|37|41)\b' \
  src/ Directory.Build.props Directory.Build.targets eng/analyzers/api-conventions.globalconfig .editorconfig \
  --include='*.csproj' --include='*.props' --include='*.targets' --include='*.globalconfig' --include='.editorconfig' --include='*.cs'
```

Expected: empty. The check includes RS0026 and RS0027 for overloads with optional parameters.

### Check 9.3: No public source-generated JSON context

```bash
grep -rnE '^\s*public\s+(\w+\s+)*class\s+\w+\s*:\s*(System\.Text\.Json\.Serialization\.)?JsonSerializerContext\b' src/ --include='*.cs'
```

Expected: empty. Generated members stay out of the baselines; another assembly that needs the context gets `InternalsVisibleTo`.

### Check 9.4: No oblivious baseline lines

```bash
grep -rn '^~' src/ --include='PublicAPI.*.txt'
```

Expected: empty.

The next four checks read the current API: the lines of `PublicAPI.Shipped.txt` and `PublicAPI.Unshipped.txt` for each `src/` project, minus the `*REMOVED*` lines. `tests/Bifrost.Architecture.Tests/DeterministicChecksTests.cs` holds the exact expressions; the commands below are the shell equivalents for a quick look. Define `current_api` first; it subtracts each pair's `*REMOVED*` lines the way the test's `CurrentPublicApi` does:

```bash
current_api() {
  find src -name PublicAPI.Unshipped.txt | while read -r u; do
    s=${u%Unshipped.txt}Shipped.txt
    cat "$s" "$u" | grep -v '^\*REMOVED\*' | grep -vxFf <(grep '^\*REMOVED\*' "$u" | cut -c10-)
  done
}
```

### Check 9.5: Cancellation tokens are named and placed by convention

```bash
current_api | grep -P 'System\.Threading\.CancellationToken (?!cancellationToken\b)\w+'
current_api | grep -P 'System\.Threading\.CancellationToken \w+(?: = [^,)]*)?, (?!params )'
```

Expected: empty. A token is named `cancellationToken` and is the last parameter, or the one before a `params` array (CA1068 does not allow that case, so this check replaces it).

### Check 9.6: Registration options are configured through callbacks

```bash
current_api | grep -P '^static [\w.]+\.(?:Add|Use)\w*(?:<[^>]*>)?\(this (?:Microsoft\.Extensions\.DependencyInjection\.IServiceCollection|Wolverine\.WolverineOptions)! .*, Bifrost[\w.]*Options[!?] \w+'
```

Expected: empty. The test also takes each options type named in `System.Action<…Options!>` and requires, in each baseline pair that declares it, a parameterless constructor (`Type.Type() -> void`) or no listed constructor at all (a record's implicit one is not listed), and no `.init ->` setter.

### Check 9.7: Extension methods extend designated receivers

```bash
current_api | grep -oP '^static [\w.]+(?:<[^>]*>)?\(this \K[\w.]+' | grep -v '^Bifrost\.' | sort -u
```

Expected: only the receivers on the test's reviewed list (`IServiceCollection`, `IHealthChecksBuilder`, `IHttpClientBuilder`, `IMcpServerBuilder`, `IEndpointRouteBuilder`, `HttpContext`, `WolverineOptions`, `IResourceBuilder`, `IServiceProvider`, `ChatClientBuilder`, `IChatClient`, `AITool`, `IEnumerable`). A new receiver is a design decision recorded in the same PR.

### Check 9.8: Connection-string seams accept a data source

```bash
current_api | grep -P '\bstring! connectionString\b'
```

Expected: each method listed also has an overload of the same name, in the same baseline pair, taking `System.Func<System.IServiceProvider!, Npgsql.NpgsqlDataSource!>!`.

### Check 9.9: No public caller-info parameters

```bash
current_api | grep -P '\bstring!? (?:file|filePath|callerFilePath|sourceFilePath|memberName|callerMemberName) = ""|\bint (?:line|lineNumber|callerLineNumber|sourceLineNumber) = 0\b'
```

Expected: only `HostConfigurationSource.CSharp`, whose purpose is to capture the caller. On a registration method, caller-info parameters are optional positional parameters a caller can fill by mistake (#441 finding 5); take a `HostConfigurationSource` instead.

### Check 9.10: Configuration types are not positional

```bash
current_api | grep -P '^[\w.]+\.(\w+(?:Options|Limits|Policy|Settings|Capacity|Watermarks))\.\1\(' # then flag two adjacent parameters of the same primitive type
```

Expected: no constructor of a configuration input has two adjacent parameters of the same primitive type (`int`, `long`, `double`, `bool`, `string`, `TimeSpan`, `Guid`), because swapping them still compiles (#441 findings 1 and 6). The test lists the always-valid value types it accepts, each with the invariant its constructor enforces.

### Check 9.11: Extension methods take no adjacent primitives

```bash
current_api | grep -P '^static [\w.]+(<[^>]*>)?\(this ' # then flag two adjacent parameters of the same primitive type after the receiver
```

Expected: no public extension method, the shape every registration and getting-started call takes, has two adjacent parameters of the same primitive type. `UseBifrostDurableWorkflow(connection, "docs", "messages", "queues", ...)` compiled with the schemas in any order (#441 audit); it takes a `DurableWorkflowSchemas` now. The test lists the signatures it accepts, each with its reason.

## U-10 to U-19: the engineering convention

U-10 to U-19 come from Part I of [the portable workflows design](../../designs/2026-12-17-portable-workflows-dotnet-runtime.md). The registration checks below apply to the whole group and are filed under U-10. All Roslyn rules (`BFI000`–`BFI018` in `eng/Bifrost.Analyzers/scopes.json`), TypeScript AST rules (`BFT001`–`BFT004` in `tools/conventions/bifrost-ts-rules.mjs`), and SQL protocol gates (`PG001`–`PG008`) are active, and `eng/conventions/exceptions.json` is permanently locked empty (`allowNew: false`).

### Check 10.1: Each of U-10 to U-21 states an owner, three answers and a scope

Each prose file `U-10-*.md` to `U-21-*.md` has a non-empty `## Owner` section, a `## Three answers` section with one bullet each for **Construction**, **Compilation** and **Conformance**, and an `## Enforcement scope` section with a **v4.2.0** bullet and a **Second stack** bullet.

Expected: no entry lacks any of them. The test also runs the same check on a deliberately incomplete entry held in the test, and requires that entry to fail.

### Check 10.2: Every Npgsql boundary is converted and enrolled in BFI001

The test reads the restored reference closure of every project under `src/` (`obj/project.assets.json`). A project has Npgsql when the closure contains the `Npgsql` package, through a direct reference, a project reference or another package. A project without restore output fails the check. Every such project that names Npgsql in its own source, or in a file that it links in, is enrolled in `BFI001` inside `eng/Bifrost.Analyzers/scopes.json`. A project that only carries the reference and names no Npgsql symbol runs no SQL of its own and is reported as soon as its source names Npgsql.

```bash
grep -lE '"Npgsql/' src/*/obj/project.assets.json
grep -rlE '\bNpgsql' --include='*.cs' src/<project>
```

Expected: every listed project is enrolled in `BFI001`, and `eng/conventions/exceptions.json` contains zero entries (`{"exceptions": []}`). Deliberately incomplete lists held in the test must fail the same check.

### Check 10.3: No stale exception

Any entry in `eng/conventions/exceptions.json` must resolve its `boundary` and `module`; with the zero-exception lock active, the array must remain empty.

Expected: empty. Deliberately stale fixtures held in the test must fail.

### Check 10.4: No exception outlives its release

The `expires` version of every exception must exceed the current product version read via MinVer.

Expected: empty. A deliberately expired entry held in the test must fail.

### Check 10.5: Zero-exception permanent lock (`allowNew: false`)

`NpgsqlBoundaryInventoryTests` asserts that `eng/conventions/exceptions.json` is `{"exceptions": []}` and rejects any newly introduced or grown exception against `BASE_SHA` and the last release tag.

Expected: empty. Any added or grown exception in test fixtures fails with one finding per violation.

### Per-invariant rules

| Invariant | Active mechanical checks in v4.2.0 |
|---|---|
| U-9 | `BFI014` across all 87 Ring 1–3 projects, `BFI000` suppression guard, `lvlup-policy` |
| U-10 | `BFI001` across all 10 Npgsql projects (0 exceptions), `PG001`–`PG008` |
| U-11 | `BFI002`, `BFI003`, `PG004` |
| U-12 | `BFI007`, `BFI027` (`WorkflowCodeGateway` / `DurableWorkflowCodeGateway`) |
| U-13 | `BFI004` (identities and wire durations), `BFI012`, `BFI017`, `BFI018`, `BFT001`–`BFT004` |
| U-14 | `BFI006`, `BFI011` (`SlotReservation` / `WorkflowConnectionScope`), `PG003`, `PG005` |
| U-15 | `BFI010` across 8 provider/runtime projects, `WorkflowCapabilityMatrixTests`, `SerializerAndExpressionDifferentialTests` |
| U-16 | `BFI005`, `BFI013` across all 37 Ring 2 test projects |
| U-17 | `BFI016` (`ContentCheckedOperation<T>`), `BFI001`, `BFI004` |
| U-18 | `BFI008` (`TrackedLoopOwner`, `BatchDrainRunner`, sync-over-async), `BFI000` (`VSTHRD002`/`VSTHRD103` ban) |
| U-19 | `BFI009`, `BFI015` |

`PG008` (`PlPgSqlProtocolChecksTests.FixtureWrites.cs`): no SQL string of a C# file in `tests/`, `benchmarks/`, `verification/` or `samples/` writes rows of two or more of the wait tables and `workflow_queue`, or writes `workflow_run` after one of them. Such a write goes through `tests/Shared/RunGatedFixtureWrite.cs`, which locks the run rows first and writes the queue row last. The check reads one C# string expression at a time, with the constants of the same file in place of their names. It does not see a transaction of several commands, and it does not read Python or SQL files.

## U-20: Benchmark parity and durability barrier enforcement

### Check 20.1: Durability barrier probes on every workflow arm

Every workflow benchmark arm in `benchmarks/engines/postgres-dispatch/` implements a black-box `BarrierProbe` verified statically by `benchmarks/engines/postgres-dispatch/test_compare.py` and at runtime by `qualify.check_session` (`step_barrier_verified == True`).

```bash
python3 -m unittest discover -s benchmarks/engines/postgres-dispatch -p 'test_*.py'
```

Expected: exit 0 with passing `BarrierProbe` and broken-control assertions.

### Check 20.2: Transport and runtime configuration parity

Harnesses suppress per-invocation diagnostic logging symmetrically and align HTTP/2 concurrency limits (`MaxConcurrentStreams` / `MaxStreamsPerConnection`), enforced by `test_compare.py` and wired into `scripts/ci/fast-gates.sh`.

Expected: exit 0 from `scripts/ci/fast-gates.sh` benchmark harness parity tests.

### Check 20.3: Fail-closed publication gate

`benchmarks/probes/postgres-dispatch-site-data.py` (`validate_parity_preflight`) refuses to publish any session lacking `parity_preflight.passed == True` or any workflow arm lacking `step_barrier_verified == True`. Broken-control tests in `test_compare.py` verify both failure paths raise `ValueError`.

## U-21: Canonical substrate and zero-arrow control flow

The checks of U-21 are compiler diagnostics, not grep patterns. A grep cannot resolve a type, so it cannot tell an owner from a caller or a model graph from an integer worklist. `BfiCatalog.cs` holds the ids `BFI019`–`BFI026`, `scopes.json` holds the projects, owners and symbols of each rule, and `tools/conventions/bifrost-ts-rules.mjs` holds `BFT000`–`BFT008`. The rules have no severity setting, and `eng/conventions/exceptions.json` is empty, so the expected result of every check below is zero diagnostics.

### Check 21.1: The rules are registered and bound to U-21

`BfiCatalog.All` has `BFI019`–`BFI026`, each with the invariant `U-21`. `ConventionAnalyzer` calls each rule class, and `scopes.json` has one block for each rule. `CatalogTests` and `SubstrateRuleScaffoldTests` assert all three.

```bash
dotnet run --project tests/Bifrost.Analyzers.Tests/Bifrost.Analyzers.Tests.csproj -- --treenode-filter "/*/*/CatalogTests/*"
dotnet run --project tests/Bifrost.Analyzers.Tests/Bifrost.Analyzers.Tests.csproj -- --treenode-filter "/*/*/SubstrateRuleScaffoldTests/*"
```

Expected: exit 0. A scope block that names an unknown list, setting or project fails `ScopeFileTests` and reports `BFI000` in the build.

### Check 21.2: Zero-arrow geometry (`BFI019`, `BFT005`)

`BFI019` runs in every Ring 1, Ring 2 and Ring 3 project. `BFT005` runs over the TypeScript sources and every authored script. Both use the same constant, a depth of two, and neither reads it from a file.

| # | Check | Rejects |
|---|---|---|
| 1 | Depth | Control flow deeper than two levels in one callable. A LINQ call or an array method that takes a lambda adds a level, and a guard clause, a `using` declaration, an `else if` chain and a single `switch` expression add none |
| 2 | `else` after a jump | An `else` or `else if` after an `if` body that cannot reach its end |
| 3 | Staircase `if` | An `if` without `else` whose only statement is another `if` without `else` |
| 4 | Tail-wrapping `if` | An `if` without `else` at the end of a callable or loop body that holds two or more statements or nested control flow |
| 5 | Hot-path closure (`BFI019` only) | A capturing lambda or non-static local function in `Bifrost`, `Bifrost.Durable` or `Bifrost.Server` |

Expected: zero `BFI019` and `BFT005` diagnostics. The rule tests hold a valid and an invalid fixture for each of the five checks.

### Check 21.3: Raw plumbing stays in its canonical owner (`BFI020`–`BFI025`)

| Rule | Active for | Rejects, outside the owners | Owners |
|---|---|---|---|
| `BFI020` | Every project that references Npgsql | A retry loop over `PostgresException` or `NpgsqlException`, `NpgsqlTransaction.CommitAsync`, `NpgsqlDataSourceBuilder` and `NpgsqlDataSource.Create`, `new NpgsqlCommandBuilder()`, `NpgsqlDbType.Array`, `IsDBNull` and `IsDBNullAsync`, every `AddWithValue`, and an interpolated command text with a hole that is not a `QuotedPgIdentifier` or a `QualifiedPgObject` | `PostgresTransientRetry`, `FencedCommit`, `BifrostNpgsqlDataSourceDefaults`, `PgParamBuilder`, `PooledUnnestColumn<T>`, `PgRowReader`, `PgIdentifier` |
| `BFI021` | Every Ring 1 and Ring 3 project | `ArrayPool<T>.Shared.Rent` and `Return`, a custom `IBufferWriter<byte>`, a `Stream.ReadAsync` loop that doubles its buffer without a limit, a `PipeReader` newline-framing loop, `SHA256.HashData` or `SHA256.Create` over converted UTF-8 text, a wrapper of `TensorPrimitives.CosineSimilarity`, and a `new` of a `BitFaster.Caching` cache, builder or scheduler | `PooledArrayLease<T>`, `ValueByteBuffer`, `PooledByteBufferWriter`, `BoundedStreamReader`, `BoundedNdjsonFrameReader`, `NdjsonPipeReader`, `Utf8Sha256`, `VectorMath`, `BoundedCache` |
| `BFI022` | Every Ring 1 project | A `[ThreadStatic]` field of `Utf8JsonWriter` or `ArrayBufferWriter<byte>`, `new Utf8JsonWriter(...)`, a sort of `JsonElement.EnumerateObject()`, and `JsonDocument.Parse(...).RootElement.Clone()` | `PooledJsonWriterScope`, `CanonicalJsonDigest`, `DetachedJson` |
| `BFI023` | Every Ring 1 project | `CancellationTokenSource.CreateLinkedTokenSource`, `CancelAfter`, `new CancellationTokenSource(TimeSpan)`, `DeadlineScope.Cutoff.Arm`, a read of a deadline token that no `catch (OperationCanceledException)` with `Translate` covers, and an unfiltered `catch (OperationCanceledException) { throw; }` beside a translating `catch (Exception)` or a `TrySetCanceled` | `DeadlineScope`, `TrackedLoopOwner`. The `cutoffArmers` list also lets `DurableWorkerDrain` and `InProcessWorkerLauncher` call `Cutoff.Arm`, and nothing else |
| `BFI024` | Every Ring 1 project | A `while (... != 0)` loop that calls `BitOperations.TrailingZeroCount`, except an `Interlocked` compare-and-swap loop, and a `Queue` or `Stack` with a `HashSet`, or a recursive visited set, over a model type (`NodeDefinition`, `ServiceDefinition`, `WorkflowDefinition`, `ObjectTypeDescriptor`, `OntologyNodeRef`, `ITypeSymbol`, `JsonTypeInfo`) | `BitMask64`, `BoundedGraphWalk<TNode>`, `DirectedCycleDetector` |
| `BFI025` | `Bifrost.Generators`, `Bifrost.Ontology.Generators` | `symbol.Locations[0]`, an inline `SpecialType.System_Nullable_T` unwrap, a `while` loop over `ParenthesizedExpressionSyntax` or `IConversionOperation`, and an unchecked `AttributeData.ConstructorArguments[i]` | `RoslynUnwrap`, `RoslynSymbols` |

`BFI020` does not report a fresh array that reaches a command through `PooledUnnestColumn<T>.WrapBorrowed` or `PgParamBuilder.TextArray`. These two are the borrow path for an array that the caller owns, and review covers them.

Five existing rules are tightened for the same owners:

| Rule | Added restriction | Owners |
|---|---|---|
| `BFI001` | `NpgsqlConnection.Notification` and `NpgsqlConnection.WaitAsync` | `PostgresNotificationSession` |
| `BFI008` | In every Ring 1 project, an unawaited `Task` stored in a field or a collection | `TrackedLoopOwner` |
| `BFI011` | `OpenConnectionAsync`, `OpenConnection`, `CreateConnection` and `new NpgsqlConnection` | `WorkflowConnectionScope` |
| `BFI012` | In every Ring 1 project, `HttpRequest.BodyReader`, `HttpContent.ReadAsStreamAsync`, `HttpContent.ReadAsByteArrayAsync`, `HttpContent.ReadFromJsonAsync` and `ReadFromJsonAsAsyncEnumerable`, and `HttpClient.GetStringAsync`, `GetByteArrayAsync`, `GetStreamAsync`, `GetFromJsonAsync`, `GetFromJsonAsAsyncEnumerable` and `DeleteFromJsonAsync` | `BoundedIngress`, `Http2RelayClient`, `BoundedStreamReader` |
| `BFI018` | In every Ring 1 project, `new SemaphoreSlim(0, ...)`, `new SemaphoreSlim(1, 1)`, `SemaphoreSlim.WaitAsync` and a `ConcurrentDictionary` whose values are `SemaphoreSlim` | `AsyncMonotonicWakeSignal`, `AsyncMutex`, `KeyedAsyncMutex<TKey>` |

Expected: zero diagnostics. An owner is one exact type in `scopes.json`; a class name, a directory or a file name grants nothing. The in-memory APIs (`Span<T>`, `System.Buffers`, `SearchValues<T>`, `SequenceReader<T>`, `MemoryMarshal`, `BitOperations`, `TensorPrimitives`, `System.IO.Pipelines`) are not restricted.

### Check 21.4: Lifecycle and retry ceremony (`BFI026`, `BFT008`)

In every Ring 1 project, `BFI026` and the generalized `BFI011` reject three shapes:

- an `IDisposable` or `IAsyncDisposable` value that is not bound to a `using` declaration, stored in a field of a disposable owner, or passed on or returned at once;
- a `try`/`finally` teardown outside `Dispose`, `DisposeAsync` and a type marked `[ResourcePrimitive]`;
- a `for`, `while` or `do` loop whose `catch` runs the attempt again, outside a type marked `[RetryPolicy]`, when no `ShouldRetry` call of such a type gates the `catch`.

`BFI026` reports a `catch` in a loop as a retry in each of these cases:

- the `catch` leaves with `continue` or `goto`;
- the `catch` reaches its end, and the `try` block cannot (`return` or `break` on success);
- the `catch` reaches its end after a backoff call: a method whose name starts with `Delay`, `TryDelay` or `Sleep`, or is `Backoff` or `BackoffAsync`;
- the `catch` reaches its end, the `try` block has a conditional `return` or `break`, and a backoff call is in the loop outside the `try` block;
- the `catch` reaches its end, and the `try` block writes a Boolean flag that the loop condition reads. The flag is a local, a parameter, a field or a property of the type `bool`. A write is an assignment, an element on the left side of a tuple assignment, or an `out` or `ref` argument.

The flag case does not cover a condition on another type, such as `while (result is null)`, or a write inside a lambda, a local function or a called method. Review covers these loops.

These loops are valid: a `foreach` over isolated items, an indexed loop whose `catch` stores a later due time for one item, a `catch` that always leaves the loop, and a poll or drain loop whose `catch` only logs and whose `try` block does not end the loop. A loop that waits between passes and also returns from its `try` block needs a driver, because the compiler cannot tell it from a retry.

The marker applies to a type and never to a method. `RetryPolicyInventoryTests` pins the exact set of marked types and rejects a using alias of the marker:

| Driver | Retries |
|---|---|
| `BackoffRetry` (`src/Shared/BifrostTransport/`) | Every fault that is not a PostgreSQL transaction fault: HTTP, file locks, listeners, supervised loops |
| `PostgresTransientRetry` (`src/Shared/Postgres/`) | A transient PostgreSQL fault before an uncertain commit |
| `DeploymentRegistrationRetry` (`src/Bifrost.Server.Sdk/`) | The startup registration of a handler deployment |

`TrackedLoopOwner`, `BatchDrainRunner` and `RetryAfterHandler` carry no marker, because none of them has a loop that catches and retries.

`BFT008` rejects the second and the third shape in `contracts/sdk/src/`.

Expected: zero diagnostics. `[ResourcePrimitive]` and `[RetryPolicy]` are the only exemptions that a type declares in source.

### Check 21.5: TypeScript rules (`BFT000`–`BFT008`)

The rules resolve types with the TypeScript type checker, so an alias such as `const source = stream` does not hide a stream.

| Rule | Rejects | Owner |
|---|---|---|
| `BFT000` | `oxlint-disable`, `eslint-disable`, `@ts-ignore` and a `@ts-expect-error` without a reason | None |
| `BFT001`–`BFT004` | Raw reads, listeners, `for await` loops and responses on `ServerHttp2Stream`, `ClientHttp2Stream`, `ClientHttp2Session`, `Readable`, `Buffer` and `Uint8Array` values, `new StringDecoder(...)` and `.iterator({ destroyOnReturn })` | `BoundedUtf8StreamReader`, `Http2Responder`, `AttemptController.runFenced` |
| `BFT005` | The four geometry checks of Check 21.2 | None |
| `BFT006` | `addEventListener("abort", ...)` and `removeEventListener("abort", ...)` on an `AbortSignal` | `bindAbort`, `linkAbortController` |
| `BFT007` | A header-bag loop that repeats `verifyTransport`, and a timestamp cut out of a key with `.slice(...)` offsets | `verifyTransport` and `verifyFetchTransport` in `wire.ts`, `ExpiryIndexKey` |
| `BFT008` | A `try`/`finally` teardown of a listener or a resource, and a loop that catches and retries | The scope and retry helpers of `contracts/sdk/src/` |

```bash
npm --prefix contracts run conventions:check
npm --prefix contracts/sdk run conventions:check
```

Expected: exit 0 from both. `scripts/ci/conventions.sh` runs them when a JavaScript, TypeScript or convention file changes.

### Check 21.6: Closed-world enrollment

Each test compares the tree with the scope in both directions and holds a broken control.

- `RepositoryEnrollmentInventoryTests`: every tracked `.csproj` is in exactly one of the four rings, the Ring 4 list has no stale entry, and no Ring 1, Ring 2 or Ring 3 project disables or replaces the analyzer. The tracked `Directory.Build.*` files are an exact list, because a nested file hides the root import of the analyzer. The project templates (`*.csproj.in`) and the directories of C# sources without a project are two more exact lists; they belong to Ring 4, because a script builds them outside the repository.
- `ScopeFileTests` and the enrollment tests: every project of a ring is listed under each rule that covers that ring (`BFI019` and `BFI032` for Rings 1 to 3, `BFI021` for Rings 1 and 3, `BFI011`, `BFI022`, `BFI023`, `BFI024`, `BFI026`, `BFI033`, `BFI034`, and `BFI036` for Ring 1), and no rule lists a project that does not exist.
- `NpgsqlBoundaryInventoryTests`: every project whose restored closure contains Npgsql and whose source names Npgsql is listed under `BFI001` and `BFI020`, and `eng/conventions/exceptions.json` is `{"exceptions": []}`.
- `PackageBoundaryInventoryTests`: the projects that reference `BitFaster.Caching`, `MemoryPack` and `CommunityToolkit.HighPerformance` are an exact list for each package. Core `Bifrost` references no serializer, and no product project references the toolkit.
- `TypeScriptEnrollmentInventoryTests`: every tracked JavaScript or TypeScript file is enrolled, is an authored script that the geometry check covers, or is on the exact list of generated and vendored files.

```bash
dotnet restore bifrost.slnx
dotnet run --project tests/Bifrost.Architecture.Tests/Bifrost.Architecture.Tests.csproj -- --treenode-filter "/*/*/RepositoryEnrollmentInventoryTests/*"
dotnet run --project tests/Bifrost.Architecture.Tests/Bifrost.Architecture.Tests.csproj -- --treenode-filter "/*/*/NpgsqlBoundaryInventoryTests/*"
dotnet run --project tests/Bifrost.Architecture.Tests/Bifrost.Architecture.Tests.csproj -- --treenode-filter "/*/*/PackageBoundaryInventoryTests/*"
dotnet run --project tests/Bifrost.Architecture.Tests/Bifrost.Architecture.Tests.csproj -- --treenode-filter "/*/*/TypeScriptEnrollmentInventoryTests/*"
```

Expected: exit 0. A new project, script or source file that is not enrolled fails the test of its kind.

### Check 21.7: The analyzer checks its own source

`eng/Bifrost.Analyzers` is a Ring 4 project, because the analyzer does not load into its own build. The self-host test in `tests/Bifrost.Analyzers.Tests` compiles the source files of `eng/Bifrost.Analyzers` and runs `BFI019` and `BFI025` over them.

Expected: zero diagnostics. The test fails when it finds no source file, so a moved directory cannot pass as an empty run.

## U-22: Representation conservation and amortized execution

The runtime, compilation, caching, and PostgreSQL kernel invariants of U-22 are enforced by Roslyn rules (`BFI005`, `BFI021`, `BFI022`, `BFI028`–`BFI031`, `BFI036`), SQL protocol gates (`PG006`, `PG014`–`PG016`), and the mechanical repository checks below.

### Check 22.1: Single-representation `WorkflowResultDocument`

`WorkflowResultDocument` carries `JsonElement Payload` directly without a parallel double-encoded `string Json` property or `JsonbPreserves` fallback shim.

Expected: zero matches in `src/` for `WorkflowResultDocument` carrying `string Json` or `JsonbPreserves`.

### Check 22.2: Compile-time manifest digests without runtime re-hashing flags

`RoleArtifacts` and `RoleArtifactSpec` emit contract-scoped manifest digests at compile time; `CarriesOwnDigest` does not exist in `src/Bifrost/` or `src/Bifrost.Generators/`.

Expected: zero matches for `CarriesOwnDigest` in `src/Bifrost/` and `src/Bifrost.Generators/`.

### Check 22.3: Precomputed compilation/continuation lookups and `EnumMap` budgets

`WorkflowBudget` stores resource usage in `EnumMap<ResourceKind, ...>` rather than cloning `Dictionary<ResourceKind, ...>` in `With*` methods, and compilation/continuation types under `src/Bifrost/Services/Compilation/` and `src/Bifrost/Execution/Continuation/` do not declare `ImmutableDictionary<,>` fields.

Expected: `WorkflowBudget.cs` references `EnumMap` with zero `new Dictionary<` calls, and zero `ImmutableDictionary<` field declarations appear in compilation/continuation sources.

### Check 22.4: Pooled-connection safety in active SQL kernel functions

Active `bifrost_server` functions in `src/Bifrost.Schema/Workflow/Migrations/` execute under `NoResetOnClose=true` pooled connections and never issue `CREATE TEMP TABLE`.

Expected: zero `CREATE TEMP TABLE` statements in active `bifrost_server` kernel functions.

### Check 22.5: `BFI029`–`BFI031`, `BFI036`, and `PG006`/`PG014`–`PG016` enrollment

`BfiCatalog.cs` registers `BFI029`–`BFI031` and `BFI036` bound to `U-22`, `eng/Bifrost.Analyzers/scopes.json` activates all four, `PlPgSqlProtocolChecksTests.cs` enforces `PG006` and `PG014`–`PG016`, and `eng/conventions/exceptions.json` remains empty.

```bash
dotnet run --project tests/Bifrost.Analyzers.Tests/Bifrost.Analyzers.Tests.csproj -- --treenode-filter "/*/*/CatalogTests/*"
dotnet run --project tests/Bifrost.Architecture.Tests/Bifrost.Architecture.Tests.csproj -- --treenode-filter "/*/*/PlPgSqlProtocolChecksTests/*"
```

Expected: exit 0 with zero convention findings and zero exceptions.

## U-23: Single-path cutover, live production wiring, and optimal defaults

The clean-break, live-wiring, and default-parity invariants of U-23 are enforced by Roslyn rules (`BFI032`–`BFI034`), TypeScript AST rule `BFT009`, SQL protocol gates (`PG017`–`PG018`), and the mechanical repository checks below.

### Check 23.1: Zero `[Obsolete]` or `@deprecated` shims across C#, TypeSpec, and TypeScript

No tracked C# source uses `[Obsolete]` or `ObsoleteAttribute`, and no TypeSpec or TypeScript source uses `@deprecated`.

Expected: zero matches across `src/`, `tests/`, `samples/`, `benchmarks/`, `contracts/`, and `tools/`.

### Check 23.2: Single SQL function generation per callable stem (`PG018`)

Replaying `Up()` across `src/Bifrost.Schema/` (with `Down()` stripped and `DROP FUNCTION` honored) yields at most one active `_v<N>` callable function per stem, `eng/Bifrost.Analyzers/scopes.json` (`BFI001`) carries no retired or duplicate `_v<N>` entries, and `PlPgSqlProtocolChecksTests` carries zero retired function-name skips.

Expected: exit 0 from `PlPgSqlProtocolChecksTests`.

### Check 23.3: `BFI032` and `BFT009` enrollment

`BfiCatalog.cs` registers `BFI032` bound to `U-23`, `eng/Bifrost.Analyzers/scopes.json` activates `BFI032` across Rings 1–3, `tools/conventions/bifrost-ts-rules/` enforces `BFT009`, and `eng/conventions/exceptions.json` remains empty.

Expected: exit 0 with zero convention findings and zero exceptions.

### Check 23.4: Live production wiring enrollment and shared helper reachability (`BFI033`, `PG017`)

`BfiCatalog.cs` registers `BFI033` bound to `U-23`, `eng/Bifrost.Analyzers/scopes.json` activates `BFI033` across every Ring 1 product assembly, `PlPgSqlProtocolChecksTests.ConservationGates.cs` enforces `PG017` across all active schema stores, `WorkflowCapabilityMatrixTests` enforces dual-host `[WorkflowVerb]` parity, and every `internal` method in `src/Shared/` has at least one caller in `src/` (or a read-only `[TestSeam(Reason = "...")]`).

Expected: exit 0 with zero unwired Ring 1 methods, zero unreachable SQL functions, and symmetric dual-host workflow verbs.

### Check 23.5: Optimal defaults and benchmark configuration parity (`BFI034`)

`BfiCatalog.cs` registers `BFI034` bound to `U-23`, `eng/Bifrost.Analyzers/scopes.json` activates `BFI034` across every Ring 1 product assembly, and `DefaultConfigurationParityTests` verifies bounded caches, `BifrostFusionCacheOptions.DisableTagging == true`, `BoundedCache.Lfu` thread-pool maintenance, batched durable dispatcher/route defaults, HNSW + `StrictOrder` iterative pgvector defaults, Kestrel HTTP/2 stream limits (`>= 1024`), `BifrostClient.CreateHttp2Client`, and zero opt-out toggle assignments or sub-1024 HTTP/2 caps in `benchmarks/`.

Expected: exit 0 from `Bifrost.Analyzers.Tests` and `Bifrost.Architecture.Tests`.

## U-24: Bounded verification cost and amortized CI

The build, pipeline, coverage, and test-substrate invariants of U-24 are enforced by Roslyn rule `BFI035`, tightened `BFI013`, `VerificationCostArchitectureTests`, `CoverageGateTests`, and `PipelineCostGuardTests`.

### Check 24.1: Analyzer and MSBuild target roster

MSBuild evaluates the product `Bifrost.Durable`, the test project `Bifrost.Server.Tests` and the tool `Bifrost.Coverage`. The effective compiler inputs must suppress `VSTHRD010`, `VSTHRD108`, `VSTHRD109` and `VSTHRD012` globally. The current owner is `eng/analyzers/vs-ide-threading.globalconfig`. The product retains ConfigureAwait rewriting. The other two projects skip rewriting and MinVer. The root `.editorconfig` has no file-level `dotnet_diagnostic.*.severity = none` entries.

Expected: exit 0 from `VerificationCostArchitectureTests`.

### Check 24.2: `AnalyzerTelemetryInfo` and initialization

Load the restored `VSTHRD010MainThreadUsageAnalyzer` from the test project's compiler inputs. With the rule enabled, the real analyzer must register actions and report VSTHRD010 on a known violation. Under the effective global policy, every registered action count must be zero and the diagnostic must be absent. A separate forwarding probe observes descriptor reads in both runs and requires one call to `Initialize` in the enabled control and zero calls under suppression. Record raw execution ticks for profiling. Roslyn includes descriptor discovery in the timer even when the analyzer never initializes.

Expected: exit 0 from `VerificationCostArchitectureTests`.

### Check 24.3: `pack.slnf` closed-world equality

`eng/release/pack.slnf` equals the exact set of `.csproj` files in `bifrost.slnx` with `IsPackable != false`, covers every package in `eng/release/roster.json`, contains zero `tests/`, `samples/`, or `benchmarks/` projects, and zero scripts in `scripts/` or `eng/` contain `dotnet pack bifrost.slnx`.

Expected: exit 0 from `VerificationCostArchitectureTests`.

### Check 24.4: Test-suite sharding and LOC ceiling

No single Ring 2 test project exceeds the pinned source-line ratchet ceiling in `VerificationCostArchitectureTests`.

Expected: exit 0 from `VerificationCostArchitectureTests`.

### Check 24.5: Canary PR vCPU-budget matrix and script invariants

`PipelineCostGuardTests` in `scripts/ci/test_local_pipeline.py` (run with stdlib-only YAML parsing even when `PyYAML` is absent) verifies: `docs/operations/local-ci.md` triggers 0 `pr-large` jobs and at most 4 vCPUs; `eng/release/candidate.json` and `CHANGELOG.md` trigger 0 `coverage`, `package-consumers`, or `samples` jobs; `src/Bifrost.Ontology/OntologyGraph.cs` triggers 0 `schema-migrations`, `dispatch-benchmarks`, `queue-mutations`, or `release-dry-run` jobs; no `queue: pr-large` step contains bare `"eng/**"`, `"docs/**"`, or `"scripts/**"` without an `exclude` list; zero `UseSharedCompilation=false` occurrences exist in `scripts/` or `.buildkite/`; and Buildkite step timeouts match their ratcheted ceilings.

Expected: exit 0 from `python3 -m unittest scripts/ci/test_local_pipeline.py`.

### Check 24.6: Cobertura module boundary and per-test duration ceiling

`eng/Bifrost.Coverage` rejects any Cobertura `<package name="...">` outside shipping `src/` assemblies, supports `TRX_ONLY` meta-suites without `--allow-empty`, prints the top 5 slowest tests per project, and fails closed if any test exceeds 10.0s (or 25.0s for exact allowlisted entries in `scripts/ci/slow-test-cases.tsv`, failing on stale allowlist entries). `CoverageGateTests` exercises both gates and broken controls.

Expected: exit 0 from `CoverageGateTests` and `scripts/ci/coverage.sh`.
