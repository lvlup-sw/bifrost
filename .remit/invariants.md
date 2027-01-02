---
# Bifrost architectural invariants — user tier, schema-version 3.
#
# This is the machine-readable twin of docs/architecture/invariants/U-*.md. The
# prose files carry the acceptance questions, repo-grounded checks, severity
# guide and worked examples; this catalog carries the enforcement contract that
# remit loads at design and review time (registered in .remit.yml).
#
# Ids are U-N because remit reserves INV-* for its own substrate catalog and
# rejects INV-* ids in a user catalog. U-N here is the invariant this repo wrote
# as INV-N before 2026-09-10 (specs, CHANGELOG entries and issues keep the old
# spelling as history). Change an entry here and its U-N-*.md together;
# tests/Bifrost.Architecture.Tests asserts the two stay paired and that every
# path under `references` exists.
#
# Every entry is `mode: audit`. The mechanical grep gates live in
# docs/architecture/invariants/deterministic-checks.md and run as tests in
# tests/Bifrost.Architecture.Tests rather than as `mode: check` trees, so a
# gate that goes blind fails loudly in CI instead of returning zero hits.
schema-version: 3
invariants:
  - id: U-1
    dimension: workflow-durability
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/**
      - tests/**
      - samples/**
    summary: >
      Workflows lower through Bifrost.Generators into portable ServiceDefinition
      graphs and role manifests, and execute durably through pure-SQL
      Bifrost.Durable (DurableCoordinator over LevelUp.Bifrost.Schema tables,
      the versioned PostgreSQL workflow kernel, VisitAndResultStore, and
      PostgresDurableMessageTransport). Marten is not referenced anywhere under
      src/, Wolverine is isolated to the opt-in adapter packages
      Bifrost.Durable.Wolverine and Bifrost.Durable.RabbitMQ, which no other
      product project references, no class derives from
      Wolverine's Saga, and no durable workflow state lives outside
      Bifrost.Durable's transactional PostgreSQL storage.
    references:
      - docs/architecture/invariants/U-1-workflow-durability-via-wolverine-marten.md
      - docs/architecture/invariants/deterministic-checks.md
      - src/Bifrost.Generators/Services/ServiceDeclarationPipeline.cs
      - src/Bifrost.Durable/Workflow/Coordinator/DurableCoordinator.cs
      - src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.cs
      - src/Bifrost.Durable.Wolverine/Bifrost.Durable.Wolverine.csproj
      - src/Bifrost.Durable.RabbitMQ/Bifrost.Durable.RabbitMQ.csproj
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff introduce durable workflow runtime state outside
        Bifrost.Durable's PostgreSQL tables, bypass DurableCoordinator on an
        embedded workflow path, declare a class deriving from Wolverine's Saga
        or an ad-hoc *SagaStore, add a Marten PackageReference anywhere under
        src/, add a Wolverine PackageReference to any src/ project other than
        the adapters src/Bifrost.Durable.Wolverine and
        src/Bifrost.Durable.RabbitMQ, or make a product project reference one
        of those adapters? Cite the offending file + line.

  - id: U-2
    dimension: ontology-self-containment
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/Bifrost.Ontology/**
      - src/Bifrost.Ontology.*/**
    summary: >
      The ontology subsystem is a runtime descriptor model plus Roslyn analyzers
      (AONT* diagnostics). It never becomes a source generator and never takes a
      Wolverine or Marten dependency; integration with workflows is expressed at
      the workflow surface, one way.
    references:
      - docs/architecture/invariants/U-2-ontology-analyzer-only-self-contained.md
      - docs/architecture/invariants/deterministic-checks.md
      - src/Bifrost.Ontology.Generators/Analyzers/OntologyDefinitionAnalyzer.cs
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff add a Wolverine or Marten PackageReference or using
        directive to any Bifrost.Ontology* project, add an IIncrementalGenerator
        or ISourceGenerator (or a [Generator] class) under
        Bifrost.Ontology.Generators, or couple the ontology back into the
        workflow runtime instead of the workflow surface consuming the ontology?
        Cite the offending file + line.

  - id: U-3
    dimension: mcp-protocol-currency
    axis: substrate
    cost-of-load: reference-only
    integrity-class: user
    applies-to:
      - src/Bifrost.Ontology.MCP/**
      - src/Bifrost.Ontology.MCP.Hosting/**
      - src/Bifrost.Agents.Mcp/**
    summary: >
      MCP is first-class and tracks the current protocol revision (2026-07-28):
      every response record carries a _meta envelope, every tool descriptor an
      OutputSchema, every CallToolResult a resultType, and no code path downgrades
      to an older wire shape for compatibility.
    references:
      - docs/architecture/invariants/U-3-mcp-first-class-latest-spec.md
      - docs/architecture/invariants/deterministic-checks.md
      - src/Bifrost.Ontology.MCP/ToolAnnotations.cs
      - src/Bifrost.Ontology.MCP/OntologyToolDescriptor.cs
    severity:
      default: advisory
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff add an MCP response record without a [JsonPropertyName("_meta")]
        ResponseMeta member, a tool descriptor without OutputSchema, a
        CallToolResult construction without ResultType, a placeholder icon where
        Icons should stay null, a pre-2026-07-28 protocol revision string, or a
        branch that omits any of these "for older clients"? Cite the offending
        file + line.

  - id: U-4
    dimension: dsl-nomenclature
    axis: substrate
    cost-of-load: reference-only
    integrity-class: user
    applies-to:
      - src/Bifrost/Builders/**
      - src/Bifrost/Abstractions/**
      - src/Bifrost/Definitions/**
    summary: >
      The public workflow DSL uses the words workflow authors think in (Step,
      Dispatch, Switch, When, Parallel, Arm, RepeatWhile, Call, Approve, Finish,
      Emit, Compensate, CompensateJob) and never exposes graph-theory terms
      (Node, Edge, Vertex, Graph) in src/Bifrost/{Builders,Abstractions,Definitions},
      in diagnostics, exception messages or trace names. The ontology DSL is a
      different surface and is out of scope.
    references:
      - docs/architecture/invariants/U-4-concrete-dsl-nomenclature.md
      - docs/architecture/invariants/deterministic-checks.md
      - src/Bifrost/Services/Workflow.cs
    severity:
      default: advisory
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff add a public type, member, diagnostic message, exception
        message or trace name under src/Bifrost/{Builders,Abstractions,Definitions}
        whose name contains Node, Edge, Vertex or Graph, or borrow a name from
        the generator's internal model rather than from what a workflow author is
        doing? Cite the offending file + line and propose the domain-aligned name.

  - id: U-5
    dimension: tiered-validation-stable-ids
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/Bifrost/Builders/**
      - src/Bifrost.Generators/**
      - src/Bifrost.Ontology.Generators/**
      - src/Bifrost.Platform.Contracts/**/*.tsp
    summary: >
      Validation happens at three tiers (builder-runtime throw, Roslyn analyzer,
      emitter-time guard), preferring the earliest tier that can catch the error,
      and every validation case carries a stable AGWF*/AONT* diagnostic id.
      Ids are never reused, renumbered or removed outside a major; AGWF ids are
      single-sourced from AgwfCatalog.tsp, never hand-quoted in production code.
    references:
      - docs/architecture/invariants/U-5-three-tiered-validation-stable-diagnostic-ids.md
      - docs/architecture/invariants/deterministic-checks.md
      - src/Bifrost.Generators/Diagnostics/WorkflowDiagnostics.cs
      - src/Bifrost.Ontology.Generators/Diagnostics/OntologyDiagnosticIds.cs
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff add a validation case without a new AGWF*/AONT* id, reuse or
        renumber an existing id, remove an id outside a major version, quote an
        AGWF literal in production diagnostics instead of consuming AgwfCodes.*,
        add a fourth validation tier without justification, or throw at runtime
        where an analyzer diagnostic could catch the same case at compile time?
        Cite the offending file + line.

  - id: U-6
    dimension: sealed-by-default
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/Bifrost/Builders/**
      - src/Bifrost/Definitions/**
      - src/Bifrost.Ontology/Descriptors/**
    summary: >
      DSL and descriptor types are sealed records or sealed classes by default.
      The source generator targets concrete types, so an override the generator
      does not know about is silently bypassed at the generated-code boundary;
      extension is expressed through interfaces, fluent extension methods and
      IOntologySource, not subclassing.
    references:
      - docs/architecture/invariants/U-6-sealed-by-default.md
      - docs/architecture/invariants/deterministic-checks.md
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff add a public non-sealed, non-static, non-abstract class or
        a public virtual member under src/Bifrost/{Builders,Definitions} or
        src/Bifrost.Ontology/Descriptors without a documented reason and an
        audit of the generator path that consumes the type? Could the extension
        point be an interface or extension method instead? Cite the offending
        file + line.

  - id: U-7
    dimension: immutable-state
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/Bifrost/**
      - src/Bifrost.Generators/**
      - samples/**
    summary: >
      Workflow state implementations (including IWorkflowState) are records with
      init-only properties and immutable collections; step and dispatch reducers
      return a new state instance (state with { ... }) and never mutate their
      input, because durable checkpoint replay, compensation, and snapshots all
      assume deterministic functional state transitions.
    references:
      - docs/architecture/invariants/U-7-immutable-record-state.md
      - docs/architecture/invariants/deterministic-checks.md
      - src/Bifrost/Abstractions/IWorkflowState.cs
      - src/Bifrost/Services/Workflow.cs
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff add an IWorkflowState type with a settable property or a
        mutable collection (List, Dictionary, HashSet) in state, or a step whose
        ExecuteAsync writes through a reference held by the input state instead
        of returning a new record? Cite the offending file + line.

  - id: U-8
    dimension: polyglot-identity
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/Bifrost.Ontology/**
      - src/Bifrost.Ontology.*/**
    summary: >
      Ontology descriptor identity is ClrType or SymbolKey, both first-class; at
      least one is present, SymbolKey wins at merge. Builder, graph, evaluator
      and MCP code never unconditionally dereference ClrType or reach for
      typeof(...) on a descriptor, and every new descriptor feature has a
      SymbolKey path or an explicit CLR-only diagnostic.
    references:
      - docs/architecture/invariants/U-8-polyglot-identity.md
      - docs/architecture/invariants/deterministic-checks.md
      - src/Bifrost.Ontology/Descriptors/ObjectTypeDescriptor.cs
      - src/Bifrost.Ontology/Sources/IOntologySource.cs
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff dereference descriptor.ClrType (including with the
        null-forgiving operator) or call typeof(...) on a descriptor's CLR side
        without a SymbolKey fallback or an explicit CLR-only diagnostic, type a
        new public API over descriptors in terms of System.Type, or add ontology
        tests with no SymbolKey-only descriptor? Cite the offending file + line.

  - id: U-9
    dimension: idiomatic-public-api
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/**
    summary: >
      Every public member of a packable src/ project follows the Framework
      Design Guidelines and the Microsoft.Extensions DI, options, hosting and
      logging patterns. Every packable project tracks its whole public surface
      in PublicAPI.Shipped.txt and PublicAPI.Unshipped.txt with nullable
      annotations, no PublicAPI tracking rule is silenced, and
      source-generated code (such as JSON contexts) stays internal and out of
      the baseline. Convention fixes are clean breaks, never [Obsolete] shims.
    references:
      - docs/architecture/invariants/U-9-idiomatic-dotnet-public-api.md
      - docs/architecture/invariants/deterministic-checks.md
      - docs/designs/2026-12-08-idiomatic-api-audit.md
      - docs/architecture/api-review-checklist.md
      - src/Bifrost/PublicAPI/net10.0/PublicAPI.Shipped.txt
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff add a packable project without PublicAPI baselines, silence
        RS0016, RS0017, RS0036, RS0037 or RS0041, add a public JsonSerializerContext
        or a ~ (oblivious) baseline line, keep an old public shape behind
        [Obsolete] instead of replacing it, or add a public seam, registration
        method or options type that does not follow the audit design's D1-D11
        criteria (name the BCL or ecosystem API it should mirror)? Cite the
        offending file + line.

  - id: U-10
    dimension: current-owner-mutation
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/Bifrost.Durable/**
      - src/Bifrost.Server/**
      - src/Bifrost.Agents.AgentFramework.Npgsql/**
    summary: >
      Owner: The store that holds the protected resource: the allocator for
      intents and carriers, the workflow kernel for runs, the session store for
      agent turns, the server step store for memos and effects. A write to
      protected state (a lease, a claim, a generation, a revision, a turn token)
      goes through one store operation that locks the row, checks the expected
      claim and samples storage time once. A caller supplies a claim, never an
      expiry, a skip-fence flag or a bare identifier. A stale claim writes
      nothing: no journal entry, counter, cursor, memo, attempt or wake.
      Enforcement in v4.2.0: BFI001 is active across all 10 Npgsql-bearing
      projects with zero exceptions (`eng/conventions/exceptions.json` is empty
      and locked with `allowNew: false`). PG001–PG008 check SQL protocol safety
      (PG008: a test fixture writes wait and queue rows only behind the run
      gate), and the lease suite covers carriers, kernel runs, agent sessions,
      and server memos.
    references:
      - docs/architecture/invariants/U-10-only-a-current-owner-mutates-protected-state.md
      - docs/architecture/invariants/deterministic-checks.md
      - docs/designs/2026-12-17-portable-workflows-dotnet-runtime.md
      - eng/conventions/exceptions.json
      - src/Bifrost.Durable/Workflow/Execution/DirectStepExecutionService.cs
      - src/Bifrost.Server/Storage/ServerStepStore.cs
      - src/Bifrost.Agents.AgentFramework.Npgsql/PostgresDurableAgentSessionStore.cs
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff add or change a write to a lease, claim, generation, revision
        or turn token outside the store operation that owns it, accept an expiry or
        current time from the caller, check the lease before taking the row lock, or
        turn a stale result into a retry, timeout or authorization error? Cite the
        offending file + line.

  - id: U-11
    dimension: committed-effects-only
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/Bifrost.Durable/**
      - src/Bifrost.Server/**
    summary: >
      Owner: The transaction owner: the code that opened the transaction, or the
      caller that enlisted the participant. Only the owner issues the commit
      receipt that a publisher accepts. A notification, delivery, acknowledgement
      or other effect that leaves a transaction exists only after the commit that
      owns it. An enlisted participant stages work and never commits, rolls back
      or extracts the transaction. A lost commit acknowledgement is reconciled by
      the original identity, never by minting a replacement. Enforcement in
      v4.2.0: BFI002, BFI003, and PG004 are active alongside the owned, enlisted,
      and batched transaction suites.
    references:
      - docs/architecture/invariants/U-11-only-committed-changes-escape.md
      - docs/architecture/invariants/deterministic-checks.md
      - docs/designs/2026-12-17-portable-workflows-dotnet-runtime.md
      - eng/conventions/exceptions.json
      - src/Bifrost.Durable/Workflow/Transactions/WorkflowTransactionContext.cs
      - src/Bifrost.Durable/Workflow/Transactions/WorkflowTransactions.CallerOwned.cs
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff publish, dispatch or acknowledge from a staging path before
        the owning commit, give an enlisted participant a way to commit, roll back
        or extract the native transaction, create a CommitReceipt outside the commit
        owner, or reissue a command after an unknown commit without looking up the
        original identity? Cite the offending file + line.

  - id: U-12
    dimension: durable-recovery
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/Bifrost.Durable/**
      - src/Bifrost.Server/**
    summary: >
      Owner: The transition and recovery owner: the kernel transition that writes
      the position, and the recovery sweep that discovers it. Every durable
      position (queued, executing, sleeping, awaiting a signal or approval,
      awaiting a child or effect, paused, registration interrupted) is committed
      with the evidence that a fresh host needs to find the next action. A
      position without that evidence, or without a binding for persistence,
      discovery and recovery, does not build. Workflow-authored code executes
      only through WorkflowCodeGateway / DurableWorkflowCodeGateway returning
      closed WorkflowCodeOutcome<T> values (BFI027), and repeated non-database
      host faults on one run revision are bounded by a stored turns-without-progress
      limit (record_no_progress_fault_v1) that moves the run to ReviewRequired
      with evidence. Enforcement in v4.2.0: BFI007 is active for the workflow
      path and BFI027 across Ring 1. The recovery suite covers the server, the
      embedded host, the supervisor and managed recovery. The lifecycle cases for
      kernel lanes and sweepers apply.
    references:
      - docs/architecture/invariants/U-12-every-durable-nonterminal-state-has-a-recovery-path.md
      - docs/architecture/invariants/deterministic-checks.md
      - docs/designs/2026-12-17-portable-workflows-dotnet-runtime.md
      - eng/conventions/exceptions.json
      - src/Bifrost.Durable/Workflow/Kernel/EmbeddedWorkflowKernelStore.WaitInputs.cs
      - docs/architecture/kernel-v1.md
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff add a durable position, wait or parked state without committed
        evidence, a discovery path that works with empty local queues, and a
        recovery action bound to the same revision? Can an old generation or
        callback consume a new obligation, or does a failed evaluation clear
        evidence? Cite the offending file + line.

  - id: U-13
    dimension: identity-lifetime
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/Bifrost.Durable/**
      - src/Bifrost.Server/**
      - src/Bifrost/**
    summary: >
      Owner: The domain that issues the identity: it owns the constructor, the
      primitive extraction and the rules for what changes on retry, handoff and
      rerun. Each identifier has one scope and one lifetime. A historical
      reference is not an active command. Identifiers of different kinds are
      different types, so swapping them does not compile, and `default`, empty and
      malformed values are rejected at ingress and on storage reads. Enforcement
      in v4.2.0: BFI004 (identities and wire durations), BFI012, BFI017, BFI018,
      and BFT001–BFT004 are active alongside the workflow and replay suites.
    references:
      - docs/architecture/invariants/U-13-identities-describe-one-lifetime-and-scope.md
      - docs/architecture/invariants/deterministic-checks.md
      - docs/designs/2026-12-17-portable-workflows-dotnet-runtime.md
      - eng/conventions/exceptions.json
      - src/Bifrost.Durable/Workflow/Execution/DirectStepExecutionService.cs
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff pass a bare string, Guid or long where a protected boundary
        needs a typed identity, add an implicit conversion between identifiers, let
        a history result drive a stop, renewal or write, accept default or empty
        identities, or change which identifiers survive a retry, handoff or rerun
        without updating the identity table? Cite the offending file + line.

  - id: U-14
    dimension: admission-conservation
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/Bifrost.Durable/**
      - src/Bifrost.Server/**
      - src/Bifrost.Infrastructure/**
    summary: >
      Owner: The owner of the physical budget: the allocator and kernel pools for
      durable work, the local pool for in-process work, the budget guard for
      spending. Each physical budget has one admission owner. Execution takes a
      reservation or runs inside that owner. Reserved and active units stay
      disjoint, nonnegative and within the effective limit. Each accepted
      reservation is transferred to active use, durably queued or released exactly
      once, including on cancellation and late callbacks. Enforcement in v4.2.0:
      BFI006, BFI011 (`SlotReservation` and `WorkflowConnectionScope`), PG003,
      and PG005 are active alongside the allocator and kernel pool suites.
    references:
      - docs/architecture/invariants/U-14-admission-conserves-resources.md
      - docs/architecture/invariants/deterministic-checks.md
      - docs/designs/2026-12-17-portable-workflows-dotnet-runtime.md
      - eng/conventions/exceptions.json
      - src/Bifrost.Durable.EntityFrameworkCore/ProducerAdmission.cs
      - tests/Bifrost.Concurrency.Tests/GeneratedQueueInvariantTests.cs
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff execute or dispatch work in a capacity-managed component
        without a reservation, add a route that charges a slot twice or releases it
        twice, count pending starts before taking the pool lock, or use a budget
        estimate as spending authority? Cite the offending file + line.

  - id: U-15
    dimension: provider-conformance
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/Bifrost.Testing/**
      - src/Bifrost.WorkerRunner.Testing/**
      - src/Bifrost.Durable/**
    summary: >
      Owner: The provider and the contract owner: the provider implements each
      capability it declares, and the contract owner names the scenarios that
      prove it. A provider declares the capabilities it supports as narrow
      interfaces with required members and named behavioral contracts. A required
      operation has no silent fallback. An unsupported combination is rejected at
      registration or startup. The test oracle is independent of the engines it
      checks. Enforcement in v4.2.0: BFI010 is active across eight provider and
      runtime projects alongside `WorkflowCapabilityMatrixTests` and
      `SerializerAndExpressionDifferentialTests`.
    references:
      - docs/architecture/invariants/U-15-providers-conform-to-advertised-capabilities.md
      - docs/architecture/invariants/deterministic-checks.md
      - docs/designs/2026-12-17-portable-workflows-dotnet-runtime.md
      - eng/conventions/exceptions.json
      - src/Bifrost.WorkerRunner.Testing/WorkerIsolationConformance.cs
      - src/Bifrost.Testing/ControlledDelivery.cs
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff add or change a provider, backend or optional capability
        without required members and named scenarios, add a silent fallback for a
        required operation, accept an unsupported combination at startup, or check
        an engine only against another engine? Cite the offending file + line.

  - id: U-16
    dimension: time-sources
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/Bifrost/**
      - src/Bifrost.Durable/**
      - src/Bifrost.Server/**
    summary: >
      Owner: The planner, host or store that makes the decision. Live ownership
      commands accept no caller-supplied instant. Each time decision uses its
      designated clock: the storage clock for leases and live eligibility, an
      explicit calendar instant for schedules, a recorded instant for workflow
      replay, an injected `TimeProvider` for local timeouts, and the host clock
      for telemetry only. Deterministic code reads no ambient clock and no ambient
      entropy. Enforcement in v4.2.0: BFI005 is active for the planner, evaluator
      and canonical codec, and BFI013 is active across all 37 Ring 2 test
      projects (`DeterministicLatch` and `AsyncResourceStack`).
    references:
      - docs/architecture/invariants/U-16-each-time-decision-has-one-source.md
      - docs/architecture/invariants/deterministic-checks.md
      - docs/designs/2026-12-17-portable-workflows-dotnet-runtime.md
      - eng/conventions/exceptions.json
      - src/Bifrost/Execution/Continuation/ContinuationPlanner.cs
      - src/Bifrost/Services/Scheduling/ScheduleOccurrenceCalculator.cs
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff read DateTime.UtcNow, DateTimeOffset.UtcNow, Guid.NewGuid,
        Random or another ambient source in a planner, evaluator or codec, accept a
        caller-supplied now on a lease or admission command, or use a host clock to
        decide a mutation? Cite the offending file + line.

  - id: U-17
    dimension: replay-intent
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/Bifrost.Durable/**
      - src/Bifrost.Server/**
      - src/Bifrost.Durable.RabbitMQ/**
    summary: >
      Owner: The request codec and the receipt store that persists the decision
      with its effects. A request that can be replayed declares one deduplication
      policy: identity-only or content-checked. A content-checked request carries
      one immutable object that binds scope, key, version, normalized payload and
      fingerprint. An exact replay returns the original decision, a changed
      payload under the same identity is a conflict, and an ambiguous commit is
      reconciled and never replaced with a new key. Enforcement in v4.2.0: BFI016
      (`ContentCheckedOperation<T>`) is active alongside the replay and terminal
      delivery suites.
    references:
      - docs/architecture/invariants/U-17-replays-preserve-intent.md
      - docs/architecture/invariants/deterministic-checks.md
      - docs/designs/2026-12-17-portable-workflows-dotnet-runtime.md
      - eng/conventions/exceptions.json
      - src/Bifrost.Durable/Workflow/Execution/CanonicalJsonDigest.cs
      - src/Bifrost.Durable.RabbitMQ/DeliveryReceiver.cs
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff accept a replayable request without declaring identity-only or
        content-checked deduplication, omit the fingerprint on a content-checked
        request, return success for changed content under an existing identity, or
        mint a new key after an ambiguous commit? Cite the offending file + line.

  - id: U-18
    dimension: lifecycle-ownership
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/Bifrost.Durable/**
      - src/Bifrost.Server/**
      - src/Bifrost.WorkerRunner.Hosting/**
    summary: >
      Owner: The host lifecycle owner: the component that tracks launched tasks
      and revokes the current generation on stop. Background work starts and stops
      under a lifecycle owner. Only the running view admits work. On stop, the
      owner revokes the running generation, stops new admissions, starts a bounded
      drain and signals tracked tasks. An old reference or callback cannot act on
      a replacement generation or touch a disposed resource. Enforcement in
      v4.2.0: BFI008 (`TrackedLoopOwner`, `BatchDrainRunner`, and sync-over-async
      checking) is active across 12 projects, and BFI000 bans `VSTHRD002` and
      `VSTHRD103` suppressions.
    references:
      - docs/architecture/invariants/U-18-lifecycle-owners-control-background-work.md
      - docs/architecture/invariants/deterministic-checks.md
      - docs/designs/2026-12-17-portable-workflows-dotnet-runtime.md
      - eng/conventions/exceptions.json
      - src/Bifrost.Durable/Workflow/Hosting/DurableHostResources.cs
      - tests/Bifrost.Architecture.Tests/SupervisorLauncherGuardTests.cs
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff start a timer, loop or task outside its lifecycle owner, admit
        work through a draining view, let a stale callback act on a replacement
        generation, or dispose a primitive that a pending callback still uses? Cite
        the offending file + line.

  - id: U-19
    dimension: closed-outcomes
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/Bifrost/**
      - src/Bifrost.Durable/**
      - src/Bifrost.Server/**
    summary: >
      Owner: The domain that defines the transition and its legal outcomes. An
      outcome carries exactly the data its valid operations need. A finite set of
      outcomes is a closed type with a required `Match` or visitor, so adding a
      case breaks every consumer at compile time. Contradictory external values
      are rejected at the adapter and never enter the normalized model.
      Enforcement in v4.2.0: BFI009 and BFI015 are active for the workflow path,
      and BFI014 enforces justified null-forgiving operators across all 87 Ring
      1–3 projects.
    references:
      - docs/architecture/invariants/U-19-state-determines-available-operations.md
      - docs/architecture/invariants/deterministic-checks.md
      - docs/designs/2026-12-17-portable-workflows-dotnet-runtime.md
      - eng/conventions/exceptions.json
      - src/Bifrost/Execution/Continuation/ContinuationPlanner.cs
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff add an outcome as a flag or optional field instead of a closed
        case, consume a protected outcome with a catch-all switch or default, accept
        a contradictory external value, or treat an unknown commit as a new request?
        Cite the offending file + line.

  - id: U-20
    dimension: benchmark-parity
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - benchmarks/engines/**
      - benchmarks/probes/**
      - benchmarks/site/**
    summary: >
      Owner: The benchmark harness owner for each workflow arm and publication
      pipeline. Cross-engine and internal workflow benchmarks compare equivalent
      durability semantics, symmetric transport and runtime configurations
      (zero per-invocation diagnostic logging and matched HTTP/2 concurrency
      ceilings), and fail-closed publication gates. Every workflow arm proves a
      per-step durability barrier via a black-box BarrierProbe and passes
      validate_parity_preflight before results are published.
    references:
      - docs/architecture/invariants/U-20-benchmark-parity.md
      - docs/architecture/invariants/deterministic-checks.md
      - scripts/ci/fast-gates.sh
      - benchmarks/probes/postgres-dispatch-site-data.py
      - benchmarks/engines/postgres-dispatch/test_compare.py
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff introduce a workflow benchmark arm without a black-box
        BarrierProbe, leave per-invocation diagnostic logging enabled or HTTP/2
        stream limits asymmetric across harnesses, weaken test_compare.py or
        fast-gates.sh coverage, or bypass validate_parity_preflight during
        benchmark publication? Cite the offending file + line.

  - id: U-21
    dimension: canonical-substrate-and-zero-arrow
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/**
      - tests/**
      - samples/**
      - eng/**
      - scripts/**
      - verification/**
      - benchmarks/**
      - contracts/sdk/**
      - contracts/typescript/**
      - tools/conventions/**
    summary: >
      Owner: The canonical owner types of src/Shared and contracts/sdk/src for
      the plumbing, and the author of each callable for its geometry. Each class
      of low-level plumbing (connection scopes, pooled buffers and bounded
      readers, PostgreSQL retry, commit, parameters and identifiers, pooled JSON
      writers, deadline scopes, async gates and wake signals, bitset and graph
      walks, digests and vector math, bounded caches, Roslyn helpers, and the
      TypeScript abort, NDJSON, expiry-key and transport helpers) has one
      canonical owner, and no other code calls the raw API. Every callable
      keeps its control flow within
      two levels, with no else after a terminal jump, no staircase if, no
      tail-wrapping if and, in the hot-path assemblies, no capturing closure.
      Enforcement in v4.2.0: BFI019 to BFI026, the tightened BFI001, BFI008,
      BFI011, BFI012 and BFI018, and BFT000 to BFT008 are build errors across
      Rings 1 to 3 and the TypeScript sources, closed-world enrollment tests
      keep every project and file inside the rules, the analyzer self-host test
      covers eng/Bifrost.Analyzers, and eng/conventions/exceptions.json stays
      empty.
    references:
      - docs/architecture/invariants/U-21-canonical-substrate-and-zero-arrow.md
      - docs/architecture/invariants/deterministic-checks.md
      - eng/Bifrost.Analyzers/BfiCatalog.cs
      - eng/Bifrost.Analyzers/scopes.json
      - eng/conventions/exceptions.json
      - tools/conventions/bifrost-ts-rules.mjs
      - src/Shared/Postgres/WorkflowConnectionScope.cs
      - src/Shared/Concurrency/DeadlineScope.cs
      - src/Shared/Buffers/PooledArrayLease.cs
      - contracts/sdk/src/wire.ts
      - tests/Bifrost.Architecture.Tests/RepositoryEnrollmentInventoryTests.cs
      - tests/Bifrost.Architecture.Tests/TypeScriptEnrollmentInventoryTests.cs
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff call a raw plumbing API outside its canonical owner (a raw
        connection open, ArrayPool rental, Npgsql retry loop or commit,
        AddWithValue, Utf8JsonWriter, linked or timed CancellationTokenSource,
        SemaphoreSlim gate, bitset or graph walk, or an abort listener in
        TypeScript), copy an owner, add a try/finally teardown or a
        loop-and-catch retry outside a [ResourcePrimitive] or [RetryPolicy] type,
        nest control flow deeper than two levels, leave an else after a jump, a
        staircase if or a tail-wrapping if, add a suppression or an exemption by
        name, or leave a new project or file out of enrollment? Cite the
        offending file + line.

  - id: U-22
    dimension: representation-conservation-and-amortized-execution
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/Bifrost/**
      - src/Bifrost.Durable/**
      - src/Bifrost.Server/**
      - src/Bifrost.Infrastructure/**
      - src/Bifrost.Caching.Fusion/**
      - src/Bifrost.Ontology.Embeddings/**
      - src/Bifrost.Generators/**
      - src/Bifrost.Schema/**
      - src/Shared/**
      - eng/Bifrost.Analyzers/**
    summary: >
      Owner: Runtime, caching, schema and analyzer owners across src/Bifrost,
      src/Bifrost.Durable, src/Bifrost.Server, src/Bifrost.Caching.Fusion,
      src/Bifrost.Schema and eng/Bifrost.Analyzers. Hot-path payloads stay in
      one canonical UTF-8 or sealed [ImmutableObject(true)] typed representation
      across execution, HybridCache L1/L2, and storage boundaries without
      redundant parses, double encoding, or per-hit defensive L1 clones;
      topology, closed-enum maps and digests are precomputed once; and
      PostgreSQL OLTP mutations amortize shared contention rows in UNNEST
      batches under force_generic_plan with guarded update triggers and zero
      hot-write jsonb conversions. Enforced by BFI005, BFI021, BFI022, BFI028 to
      BFI031, BFI036, PG006 and PG014 to PG016 with eng/conventions/exceptions.json
      kept empty.
    references:
      - docs/architecture/invariants/U-22-representation-conservation-and-amortized-execution.md
      - docs/architecture/invariants/deterministic-checks.md
      - eng/Bifrost.Analyzers/BfiCatalog.cs
      - eng/Bifrost.Analyzers/scopes.json
      - src/Shared/Collections/EnumMap.cs
      - src/Bifrost/Services/PortableIdentity.cs
      - src/Bifrost/Execution/Portable/PortableFrame.cs
      - src/Bifrost.Durable/Workflow/Execution/CanonicalJsonDigest.cs
      - src/Bifrost.Durable/Workflow/Kernel/GroupCommitLane.cs
      - src/Bifrost.Schema/Workflow/Migrations/20261231000024_AmortizedUtf8KernelAndGenericPlans.cs
      - tests/Bifrost.Architecture.Tests/PlPgSqlProtocolChecksTests.cs
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff re-parse or double-encode JSON on a hot path, use UTF-16
        JsonDocument.Parse or Encoding.UTF8.GetBytes->JSON readers outside
        authoring loaders, cache a mutable or unsealed reference type in
        HybridCache without [ImmutableObject(true)], suppress HybridCache L1
        population with DisableUnderlyingData | DisableLocalCacheWrite outside
        dualL1Owners, allocate ThreadStatic or unbounded static
        ConcurrentDictionary memoization caches, compare computed hex digest
        strings instead of MatchesHex, clone enum dictionaries in record With*
        transitions, add unconditional yields or unguarded Activity.SetTag
        boxing, add an unbatched hot-path SQL write or an unguarded FOR EACH
        ROW UPDATE trigger, or introduce ::jsonb/jsonb_agg/force_custom_plan on
        hot OLTP kernel functions? Cite the offending file + line.

  - id: U-23
    dimension: single-path-cutover-live-wiring-and-optimal-defaults
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - src/**
      - tests/**
      - benchmarks/**
      - contracts/**
      - eng/Bifrost.Analyzers/**
      - tools/conventions/**
    summary: >
      Owner: Contract, schema, runtime, options, and analyzer owners across
      src/, contracts/, benchmarks/, eng/Bifrost.Analyzers, and
      tools/conventions. Every change cuts over cleanly to a single live code
      path and SQL function generation with zero [Obsolete] attributes,
      @deprecated tags, unowned Legacy* types, coexisting V1/V2 stacks, or
      internal out-discarding forwarding shims; every new runtime path and SQL
      function is wired into live production execution across hosts; and every
      optimization runs by default in src/ without fast-path disable toggles or
      benchmark-only overrides. Enforced by BFI032 to BFI034, BFT009, PG017, and
      PG018 alongside DefaultConfigurationParityTests, with
      eng/conventions/exceptions.json kept empty.
    references:
      - docs/architecture/invariants/U-23-single-path-cutover-live-wiring-and-optimal-defaults.md
      - docs/architecture/invariants/deterministic-checks.md
      - eng/Bifrost.Analyzers/BfiCatalog.cs
      - eng/Bifrost.Analyzers/scopes.json
      - tools/conventions/bifrost-ts-rules.mjs
      - tests/Bifrost.Architecture.Tests/PlPgSqlProtocolChecksTests.ConservationGates.cs
      - tests/Bifrost.Architecture.Tests/WorkflowCapabilityMatrixTests.cs
      - tests/Bifrost.Architecture.Tests/DefaultConfigurationParityTests.cs
      - tests/Bifrost.Architecture.Tests/DeterministicChecksTests.cs
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff add [Obsolete], @deprecated, an unowned Legacy*/Backcompat*
        symbol, coexisting *V1/*V2 contracts or SQL functions, an internal
        out-discarding forwarding shim, an unwired internal runtime path or SQL
        function with zero production callers, or an opt-in/opt-out boolean flag
        or benchmark-only override that leaves src/ defaults suboptimal? Cite
        the offending file + line.

  - id: U-24
    dimension: bounded-verification-cost
    axis: substrate
    cost-of-load: always-load
    integrity-class: user
    applies-to:
      - Directory.Build.*
      - .editorconfig
      - .buildkite/**
      - eng/**
      - scripts/**
      - tests/**
    summary: >
      Owner: Build, pipeline, coverage, and test-substrate owners across
      Directory.Build.*, .buildkite/, eng/, scripts/, and tests/Shared/.
      Verification cost scales with the real work under test, never with
      IDE-only analyzers, nested full-solution builds inside tests, static
      Mono.Cecil coverage rewriting, unpooled database creation, or unbounded
      30-second test host teardown. Enforced by BFI035, tightened BFI013,
      VerificationCostArchitectureTests, CoverageGateTests, and
      PipelineCostGuardTests (Checks 24.1 to 24.6), with
      eng/conventions/exceptions.json kept empty.
    references:
      - docs/architecture/invariants/U-24-bounded-verification-cost-and-amortized-ci.md
      - docs/architecture/invariants/deterministic-checks.md
      - eng/analyzers/vs-ide-threading.globalconfig
      - eng/release/pack.slnf
      - eng/Bifrost.Analyzers/BfiCatalog.cs
      - eng/Bifrost.Analyzers/scopes.json
      - eng/Bifrost.Coverage/Program.cs
      - scripts/ci/coverage-settings.xml
      - scripts/ci/slow-test-cases.tsv
      - scripts/ci/test_local_pipeline.py
      - tests/Shared/InMemoryCompilationHost.cs
      - tests/Shared/AsyncResourceStack.WebApp.cs
      - tests/Shared/PostgresTestTemplateDatabase.cs
      - tests/Bifrost.Architecture.Tests/VerificationCostArchitectureTests.cs
      - tests/Bifrost.Architecture.Tests/CoverageGateTests.cs
      - tests/Bifrost.Architecture.Tests/DeterministicChecksTests.cs
    severity:
      default: blocking
    enforcement:
      mode: audit
      audit-prompt: >
        Does the diff re-enable VSTHRD010/108/109/012 or file-glob none
        severities in .editorconfig, enable LvlupConfigureAwait on Rings 2-3,
        use dotnet pack bifrost.slnx or UseSharedCompilation=false, widen
        pr-large if_changed globs without excludes, call CSharpCompilation.Create
        outside InMemoryCompilationHost, spawn nested dotnet build/msbuild/pack/
        publish/run/test outside declared owners, call raw WebApplication.StopAsync
        outside AsyncResourceStack, or collect coverage over non-shipping modules?
        Cite the offending file + line.
---
