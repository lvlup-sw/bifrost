# Deterministic Checks

Mechanical grep / structural patterns that this skill can run against the diff or working tree to surface candidate findings. These are starting points for human or agent reasoning, not verdicts. A pattern match is a *signal*, not a conclusion — confirm by reading context.

Coverage is limited to invariants where mechanical detection adds value. The remaining invariants are reasoning-driven; their checks live in the corresponding `U-N-*.md` reference files.

Checks 1.1–1.4, 2.1–2.3, 3.2–3.5, 4.1, 5.1, 5.1b, 6.1, 6.2, 7.1, 7.2 and 8.3 run on every CI build as `DeterministicChecksTests` in `tests/Bifrost.Architecture.Tests` (one test per check id, anchored at the repo root so a moved path fails instead of returning zero hits); 3.1, 5.2, 5.3, 8.1 and 8.2 stay manual. Checks 10.1 to 10.5 run as `ConventionRegistrationTests` and `NpgsqlBoundaryInventoryTests` in the same project.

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

```bash
for csproj in $(find src -name '*.csproj'); do
  grep -qE '<IsPackable>\s*false|<PackAsTool>\s*true' "$csproj" && continue
  dir=$(dirname "$csproj")
  grep -q 'Include="Microsoft.CodeAnalysis.PublicApiAnalyzers"' "$csproj" || echo "$csproj: no analyzer"
  for tfm in net10.0 net11.0; do
    for f in PublicAPI.Shipped.txt PublicAPI.Unshipped.txt; do
      [ -f "$dir/PublicAPI/$tfm/$f" ] || echo "$dir/PublicAPI/$tfm/$f: missing"
    done
  done
done
```

Expected: empty. `contracts/` is exempt: its records are generated from TypeSpec and gated by `scripts/contracts-schema-diff.mjs`.

### Check 9.2: No PublicAPI tracking rule is silenced

```bash
grep -rnE '<NoWarn>.*\bRS00(16|17|36|37|41)\b|dotnet_diagnostic\.RS00(16|17|36|37|41)\.severity\s*=\s*(none|silent|suggestion)|#pragma\s+warning\s+disable\b.*\bRS00(16|17|36|37|41)\b|SuppressMessage\(.*\bRS00(16|17|36|37|41)\b' \
  src/ Directory.Build.props Directory.Build.targets .editorconfig \
  --include='*.csproj' --include='*.props' --include='*.targets' --include='*.globalconfig' --include='.editorconfig' --include='*.cs'
```

Expected: empty. RS0026 and RS0027 (optional-parameter overload rules) are still suppressed. Turning them on is a separate API change across many optional-parameter overloads.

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

U-10 to U-19 come from Part I of [the portable workflows design](../../designs/2026-12-17-portable-workflows-dotnet-runtime.md). The registration checks below apply to the whole group and are filed under U-10. The per-invariant rules are analyzer diagnostics (`BFI*`, active through `eng/Bifrost.Analyzers/scopes.json`) and conformance suites; a rule that the analyzer does not yet enforce for a project is covered by the exception list.

### Check 10.1: Each of U-10 to U-19 states an owner, three answers and a scope

Each prose file `U-10-*.md` to `U-19-*.md` has a non-empty `## Owner` section, a `## Three answers` section with one bullet each for **Construction**, **Compilation** and **Conformance**, and an `## Enforcement scope` section with a **v4.2.0** bullet and a **Second stack** bullet.

Expected: no entry lacks any of them. The test also runs the same check on a deliberately incomplete entry held in the test, and requires that entry to fail.

### Check 10.2: Every Npgsql boundary is converted or listed

The test reads the restored reference closure of every project under `src/` (`obj/project.assets.json`). A project has Npgsql when the closure contains the `Npgsql` package, through a direct reference, a project reference or another package. A project without restore output fails the check. Each such project that names Npgsql in its own source, or in a file that it links in, is either in the workflow path (`src/Bifrost`, `src/Bifrost.Durable`, `src/Bifrost.Server`) or has an entry in `eng/conventions/exceptions.json`. A project that only carries the reference and names no Npgsql symbol runs no SQL of its own. It is reported as soon as its source names Npgsql.

```bash
grep -lE '"Npgsql/' src/*/obj/project.assets.json
grep -rlE '\bNpgsql' --include='*.cs' src/<project>
```

Expected: each listed project is in the workflow path or in `exceptions.json`. Deliberately incomplete lists held in the test must fail the same check: one without the agent session entry, one without the entry of `src/Bifrost.Quartz`, which has Npgsql only through its reference to `Bifrost.Durable`, and one in which `src/Bifrost.Aspire` starts to use Npgsql.

### Check 10.3: No stale exception

The `boundary` of every exception in `eng/conventions/exceptions.json` is an existing path, and its `module` (the accountable owner) resolves inside that boundary: it is the name of a project file there, or a namespace-qualified type that a source file there declares. Each exception has an id, invariants, rules, a module, a reason, a compensating check and an expiry.

Expected: empty. A deliberately stale boundary, a renamed owner type, an owner type in a moved namespace and a project of another boundary, held in the test, must each fail.

### Check 10.4: No exception outlives its release

The `expires` version of every exception is greater than the current product version. The current version is the highest `v*` tag, read the way MinVer reads it.

Expected: empty. A deliberately expired entry held in the test must fail.

### Check 10.5: No exception grows

The test compares `eng/conventions/exceptions.json` with the same file at the base commit (`BASE_SHA`, the first parent of a tested merge, or the merge base with `main`) and at the last release tag. An exception of the baseline grows when its boundary leaves the old boundary, when it gains an invariant or a rule, or when its expiry moves later. Against the last release that has the file, a new id is growth too: the exceptions of a release stay fixed until they expire. A boundary inside the old one, and fewer invariants or rules, are a shrink and pass.

Expected: empty. A deliberately grown list held in the test (wider boundary, new invariant, new rule, later expiry, new id) must fail with one finding for each.

### Per-invariant rules

| Invariant | Mechanical check in v4.2.0 | Manual until the second stack |
|---|---|---|
| U-10 | BFI001 for the workflow path | The agent session store (exception) |
| U-11 | None | BFI002, BFI003 |
| U-12 | BFI007 for the workflow path | Positions outside the workflow path |
| U-13 | BFI004 for the workflow path | Provider identities |
| U-14 | None | BFI006 |
| U-15 | None | BFI010 |
| U-16 | BFI005 for the planner, evaluator and canonical codec | Schedule providers and local timeouts |
| U-17 | BFI001 and BFI004 for the workflow path | Provider receipts |
| U-18 | None | BFI008 |
| U-19 | BFI009 for the workflow path | Outcomes outside the workflow path |

## U-20: Benchmark parity and durability barrier enforcement

### Check 20.1: Durability barrier probes on every workflow arm

Every workflow benchmark arm in `verification/benchmarks/postgres-dispatch/` implements a black-box `BarrierProbe` verified statically by `verification/benchmarks/postgres-dispatch/test_compare.py` and at runtime by `qualify.check_session` (`step_barrier_verified == True`).

```bash
python3 -m unittest discover -s verification/benchmarks/postgres-dispatch -p 'test_*.py'
```

Expected: exit 0 with passing `BarrierProbe` and broken-control assertions.

### Check 20.2: Transport and runtime configuration parity

Harnesses suppress per-invocation diagnostic logging symmetrically and align HTTP/2 concurrency limits (`MaxConcurrentStreams` / `MaxStreamsPerConnection`), enforced by `test_compare.py` and wired into `scripts/ci/fast-gates.sh`.

Expected: exit 0 from `scripts/ci/fast-gates.sh` benchmark harness parity tests.

### Check 20.3: Fail-closed publication gate

`scripts/benchmarks/postgres-dispatch-site-data.py` (`validate_parity_preflight`) refuses to publish any session lacking `parity_preflight.passed == True` or any workflow arm lacking `step_barrier_verified == True`. Broken-control tests in `test_compare.py` verify both failure paths raise `ValueError`.


