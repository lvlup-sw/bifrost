---
# Bifrost architectural invariants — user tier, schema-version 3.
#
# This is the machine-readable twin of docs/architecture/invariants/U-*.md. The
# prose files carry the acceptance questions, repo-grounded checks, severity
# guide and worked examples; this catalog carries the enforcement contract that
# exarchos loads at design and review time (registered in .exarchos.yml).
#
# Ids are U-N because exarchos reserves INV-* for its own substrate catalog and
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
      the versioned PostgreSQL workflow kernel, DurableRecordStore, and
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
      - src/Bifrost.Durable/Workflow/DurableCoordinator.cs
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
      annotations, no PublicAPI tracking rule is silenced, and generated code
      (such as source-generated JSON contexts) stays internal and out of the
      baseline. Convention fixes are clean breaks, never [Obsolete] shims.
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
---
