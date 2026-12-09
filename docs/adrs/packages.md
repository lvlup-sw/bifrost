# Package Ecosystem

This document is the plain-markdown mirror of the published [Package Ecosystem](../src/content/docs/reference/packages.md) reference. It is kept here for links from the design and plan records; the site builds from the published copy.

Adopt only the tier your service needs. Start with `LevelUp.Bifrost` in a single process, or `LevelUp.Bifrost.Client` in an HTTP caller.

## Tier 1: Core Pacing & Durable Workflows

| NuGet package | License | What it does | Use it when… |
| --- | --- | --- | --- |
| `LevelUp.Bifrost` | BSL 1.1 | Generates typed job handles and workflows, validates workflows at build time, and runs bounded pools in memory. | You define jobs or workflows and run them in your .NET 10 app. |
| `LevelUp.Bifrost.Durable` | BSL 1.1 | Persists work, receipts, leases, and workflow state in PostgreSQL. | Accepted work or paused workflows must survive restarts. |
| `LevelUp.Bifrost.Durable.Redis` | BSL 1.1 | Adds an opt-in Redis pub/sub wake backplane for durable workers. PostgreSQL stays the system of record. | A large durable worker cluster needs faster wakes than PostgreSQL notifications give. |
| `LevelUp.Bifrost.Quartz` | BSL 1.1 | Wakes cron, interval, and one-shot schedules and delivers due occurrences. | Your service runs scheduled work alongside on-demand pools. |
| `LevelUp.Bifrost.Testing` | BSL 1.1 | Controls virtual time, transaction boundaries, and redelivery deterministically. | You test retries, lease expiry, or schedule recovery. |

## Tier 2: Distributed HTTP Host, Client & Aspire UX

| Package / Module | License | What it does | Use it when… |
| --- | --- | --- | --- |
| `LevelUp.Bifrost.AspNetCore` | BSL 1.1 | Maps authenticated HTTP endpoints for job submission, status, lineage, and operator actions. | You host a Bifrost job or workflow service over HTTP. |
| `LevelUp.Bifrost.Client` | **Apache-2.0** | Submits jobs, recovers receipts, and reads status and results over HTTP. | Your .NET app calls a Bifrost service in another process. |
| `LevelUp.Bifrost.Aspire` | **Apache-2.0** | Wires Bifrost hosts, OTLP meters/traces, and HTTP operator commands into `.NET Aspire` ([starter template](https://github.com/lvlup-sw/bifrost/blob/main/templates/Bifrost.Templates/content/bifrost-aspire/README.md)). | You orchestrate Bifrost services locally with `.NET Aspire`. |
| `LevelUp.Bifrost.Caching.Fusion` | BSL 1.1 | Registers FusionCache as the `HybridCache`, with optional Redis L2, backplane invalidation and a distributed locker. | Several replicas share cached results, beliefs or embeddings. |
| `LevelUp.Bifrost.Inspector` | BSL 1.1 | Renders an Aspire-matched Fluent v5 workflow SVG state graph, keyed pool matrix, and approval console ([`src/Bifrost.Inspector`](https://github.com/lvlup-sw/bifrost/blob/main/src/Bifrost.Inspector/README.md)). | You inspect queues, leases, and approvals locally or in production. |

## Tier 3: Verified AI Agents, Knowledge Ontology & MCP

| NuGet package | License | What it does | Use it when… |
| --- | --- | --- | --- |
| `LevelUp.Bifrost.Agents` | BSL 1.1 | Runs inference workers with confidence routing, budgets, Thompson Sampling selection, and decision events. | Workflows call LLMs and require reproducible audit trails. |
| `LevelUp.Bifrost.Agents.AgentFramework` | BSL 1.1 | Runs Microsoft Agent Framework `AIAgent` turns as durable workflow steps, memoizing each turn and tool call. | You build agents with Microsoft Agent Framework and need them to survive restarts. |
| `LevelUp.Bifrost.Knowledge` | BSL 1.1 | Provides scoped domain queries, action preconditions, and compile-time ontology analyzers (`AONT*`). | Agents or workflows query and mutate a typed domain model. |
| `LevelUp.Bifrost.Knowledge.Npgsql` | BSL 1.1 | Stores ontology objects and vector indexes in PostgreSQL with `pgvector`. | Domain queries need persistent storage and hybrid vector search. |
| `LevelUp.Bifrost.Knowledge.Embeddings` | BSL 1.1 | Generates vectors through an OpenAI-compatible embeddings endpoint. | Domain or RAG queries compute embeddings from that provider. |
| `LevelUp.Bifrost.Mcp` | BSL 1.1 | Exposes and calls typed tools over the Model Context Protocol (`2026-07-28`). | Your app serves MCP tools or workers call external MCP servers. |

## Wire Contracts & Operations CLI Tools

| Package | License | What it provides | Use it when… |
| --- | --- | --- | --- |
| `LevelUp.Bifrost.Contracts` (NuGet) | **Apache-2.0** | Portable C# records and JSON Schemas for jobs, workflows, SDLC events, and domain models. | Your .NET integration exchanges or validates Bifrost wire documents. |
| `@lvlup-sw/bifrost-contracts` (npm) | **Apache-2.0** | TypeScript types, Ajv/Zod validators, and JSON Schemas (`/` and `/platform`). | Your JavaScript or TypeScript app exchanges Bifrost wire documents. |
| `LevelUp.Bifrost.Schema` | BSL 1.1 | Versioned PostgreSQL migrations for Bifrost runtime stores. | Your .NET migration host manages database upgrades in code. |
| `LevelUp.Bifrost.Schema.Tool` | BSL 1.1 | CLI tool (`dotnet tool`) to inspect, plan, and apply Bifrost PostgreSQL migrations. | You apply schema migrations from CI/CD or a terminal. |
| `LevelUp.Bifrost.Recovery.Tool` | BSL 1.1 | CLI tool to archive and restore PostgreSQL write-ahead logs (WAL). | You operate backups or rehearse point-in-time recovery. |

---

## Bifrost

The core package containing the property declarations for workflows and all foundational abstractions.

### Key Types

| Type | Purpose |
|------|---------|
| `[Service]` catalog | Property declaration of pools, jobs, schedules and workflows |
| `IWorkflowStep<TState>` | Interface for implementing workflow steps |
| `IWorkflowDefinition<TState>` | Interface for workflow definition classes |
| `StepResult<TState>` | Result type returned from step execution |
| `StepContext` | Execution context passed to steps, including workflow, phase, retry, and rollback-delivery identity |

### Thompson Sampling Types

| Type | Purpose |
|------|---------|
| `AgentBelief` | Beta(alpha, beta) distribution representing agent performance belief |
| `TaskCategory` | Enumeration of task categories (Analysis, Coding, Research, etc.) |
| `TaskFeatures` | Extracted features from task descriptions |
| `IAgentSelector` | Interface for agent selection strategies |
| `IBeliefStore` | Interface for persisting agent beliefs |

### State Attributes

| Attribute | Purpose |
|-----------|---------|
| `[Append]` | Merge lists by appending new items to existing |
| `[Merge]` | Merge dictionaries, new values overwrite existing keys |
| `[WorkflowState]` | Marks a record as workflow state (enables source generation) |

### Installation

```bash
dotnet add package LevelUp.Bifrost
```

---

## Bifrost.Generators

Roslyn source generators that transform property declarations into type-safe artifacts at compile time.

### Generated Artifacts

| Artifact | Description |
|----------|-------------|
| Service graph and digest | The validated `ServiceDefinition` a host activates |
| Role manifest | The coordinator, dispatcher or worker manifest selected by `BifrostServiceRole` |
| Typed handles | Job and workflow handles for binding and starting work |
| Continuation bindings | `{Catalog}ContinuationBindings`, which calls the workflows' `[Binding]` methods |

### Compiler Diagnostics

The generator reports errors and warnings at compile time. See [Diagnostics Reference](../src/content/docs/reference/diagnostics/index.md) for the complete list.

| Code | Severity | Description |
|------|----------|-------------|
| AGWF001 | Error | Workflow name cannot be empty |
| AGWF002 | Warning | No steps found in workflow |
| AGWF003 | Error | Duplicate step name (use instance names) |
| AGWF009 | Error | Workflow must begin with `StartWith<T>()` |
| AGWF010 | Warning | Workflow should end with `Finally<T>()` |
| AGWF012 | Error | Every `Fork` must be followed by `Join<T>()` |

### Installation

```bash
dotnet add package LevelUp.Bifrost
```

:::note[Development dependency]
This is a compile-time dependency. It runs during build and produces no runtime overhead.
:::

---

## Bifrost.Contracts

The cross-product schema substrate. TypeSpec is canonical; the contracts are emitted both as C# records (this assembly) and as JSON Schema shipped as package content for non-.NET consumers.

The package covers SDLC event contracts, the workflow wire-IR that `WorkflowDefinitionProjection.ToContract()` exports, and the invariant and diagnostic catalogs. It versions independently of the workflow packages.

It arrives transitively with `LevelUp.Bifrost`; install it directly when a project consumes the schemas without the DSL.

### Installation

```bash
dotnet add package LevelUp.Bifrost.Contracts
```

---

## Bifrost.Infrastructure

Production-ready implementations of core abstractions including Thompson Sampling, loop detection, and budget enforcement.

### Thompson Sampling

| Type | Purpose |
|------|---------|
| `ContextualAgentSelector` | Selects agents using Thompson Sampling with contextual bandits |
| `InMemoryBeliefStore` | In-memory persistence for agent beliefs (dev/testing) |
| `KeywordTaskFeatureExtractor` | Extracts task features for category classification |

### Loop Detection

Detects stuck workflows using four strategies:

| Detector | Description |
|----------|-------------|
| `ExactRepetitionDetector` | Identical action sequences |
| `SemanticRepetitionDetector` | Similar outputs (cosine similarity > threshold) |
| `OscillationDetector` | A-B-A-B patterns |
| `NoProgressDetector` | Activity without state change |

### Budget Guard

| Type | Purpose |
|------|---------|
| `BudgetGuard` | Enforces resource limits (steps, tokens, wall time) |
| `ScarcityLevel` | Abundant, Normal, Scarce, Critical |
| `BudgetOptions` | Configuration for budget thresholds |

### Installation

```bash
dotnet add package LevelUp.Bifrost.Infrastructure
```

### Usage

```csharp
services.AddBifrost()
    .AddThompsonSampling(options => options
        .WithPrior(alpha: 2, beta: 2))
    .AddLoopDetection()
    .AddBudgetGuard(options => options
        .WithMaxSteps(100)
        .WithMaxTokens(50_000));
```

---

## Bifrost.Agents

Integration with Microsoft.Extensions.AI for LLM-powered workflow steps.

### Key Types

| Type | Purpose |
|------|---------|
| `IAgentStep<TState, TResult>` | Workflow-step marker for an LLM-powered step with a typed result |
| `AgentStepBuilder<TState, TResult>` | Fluent construction path for agent steps |
| `AgentStepContext` | Optional agent-services value for the legacy specialist-agent surface |
| `IConversationalState` | State with serialized conversation threads keyed by agent type |
| `IConversationThreadManager` | Restores and serializes conversation threads |
| `IStreamingHandler` | Streaming observer configured through `AgentStepBuilder.WithStreaming` |
| `IStreamingCallback` | Streaming callback for the legacy specialist-agent surface |

### Dependencies

- `Microsoft.Extensions.AI` (10.11.1)
- `Microsoft.Extensions.AI.Abstractions` (10.11.1)

### Installation

```bash
dotnet add package LevelUp.Bifrost.Agents
```

### Usage

```csharp
IAgentStep<DocumentState, string> step =
    new AgentStepBuilder<DocumentState, string>()
        .WithSystemPrompt(_ => "You are a document analyst.")
        .WithUserPrompt(state => $"Analyze this document: {state.Content}")
        .WithApplyResult((state, result, _) =>
            Task.FromResult((state with { Analysis = result }).AsResult()))
        .Build(chatClient);
```

---

## Bifrost.Agents.Mcp

The Model Context Protocol adapter for `Bifrost.Agents`. It supplies `McpToolSource`, an `IToolSource` implementation wrapping the ModelContextProtocol C# SDK, so a Bifrost agent can consume an external MCP server as a skill provider.

It ships separately from `Bifrost.Agents` on purpose: the core agents package stays free of MCP dependencies, which keeps the port and the adapter apart.

### Installation

```bash
dotnet add package LevelUp.Bifrost.Agents.Mcp
```

---

## Bifrost.Ontology

The type-safe ontology definition layer for domain modeling. It provides descriptors, builders, and a fluent DSL for defining object types, links, actions, events, and interfaces across domains.

### Key Types

| Type | Purpose |
|------|---------|
| `IObjectSetProvider` | Port a backing store implements to serve object sets |
| `InMemoryObjectSetProvider` | In-memory provider for development and testing |
| `IEmbeddingProvider` | Port for producing embedding vectors |
| `ITextChunker` | Chunking strategies: sentence, paragraph, and fixed-size |
| `IngestionPipeline` | Chunk, embed, and load source text into an object set |

See the [Ontology Reference](../src/content/docs/reference/ontology/index.md) for the modeling guide.

### Installation

```bash
dotnet add package LevelUp.Bifrost.Ontology
```

---

## Bifrost.Ontology.Generators

Roslyn diagnostic analyzers for ontology definitions. They validate domain ontology declarations at compile time across the core, precondition, lifecycle, derivation, interface-action, and extension-point rules.

The analyzers report the `AONT` diagnostic series; see [AONT001-AONT099](../src/content/docs/reference/diagnostics/aont-001-aont-099.md), [AONT100-AONT199](../src/content/docs/reference/diagnostics/aont-100-aont-199.md), and the [AONT200 series](../src/content/docs/reference/diagnostics/aont-200-series.md).

### Installation

```bash
dotnet add package LevelUp.Bifrost.Ontology.Generators
```

:::note[Development dependency]
Analyzers run during build and produce no runtime overhead.
:::

---

## Bifrost.Ontology.Npgsql

A PostgreSQL pgvector-backed `IObjectSetProvider`, for ontologies that need a durable object set with vector search rather than the in-memory provider.

### Key Types

| Type | Purpose |
|------|---------|
| `PgVectorObjectSetProvider` | The pgvector-backed object set provider |
| `PgVectorOptions` | Connection, schema, and search configuration |
| `IterativeScanOptions` | Iterative-scan tuning for filtered vector search |

See the [Npgsql provider reference](../src/content/docs/reference/ontology/npgsql.md) for schema and index setup.

### Installation

```bash
dotnet add package LevelUp.Bifrost.Ontology.Npgsql
```

---

## Bifrost.Ontology.Embeddings

An OpenAI-compatible embedding provider for ontology vector search. It targets any endpoint that speaks the OpenAI embeddings API shape.

### Key Types

| Type | Purpose |
|------|---------|
| `OpenAiCompatibleEmbeddingProvider` | `IEmbeddingProvider` over an OpenAI-compatible endpoint |
| `OpenAiEmbeddingOptions` | Endpoint, model, and dimension configuration |

### Installation

```bash
dotnet add package LevelUp.Bifrost.Ontology.Embeddings
```

---

## Bifrost.Ontology.MCP

The MCP tool surface for the ontology. It exposes exploration, querying, and action dispatch as MCP tools so external agents can read and act on the domain model.

### Key Types

| Type | Purpose |
|------|---------|
| `OntologyExploreTool` | Walks object types, links, and actions |
| `OntologyQueryTool` | Runs object-set queries, including hybrid retrieval |
| `OntologyActionTool` | Dispatches an ontology action |
| `OntologyToolDescriptor` | Tool descriptor carrying title, output schema, and annotations |

This package carries the tool definitions only. Registering them on a server is `Bifrost.Ontology.MCP.Hosting`.

### Installation

```bash
dotnet add package LevelUp.Bifrost.Ontology.MCP
```

---

## Bifrost.Ontology.MCP.Hosting

The hosting bridge. It adapts ontology tool descriptors into ModelContextProtocol server tools and registers them on an MCP server builder.

### Key Types

| Type | Purpose |
|------|---------|
| `OntologyMcpServerBuilderExtensions` | Registration surface on the MCP server builder |
| `OntologyServerToolFactory` | Builds server tools from ontology descriptors |
| `LoggingOntologyAuditSink` | Audit sink that writes tool invocations to the logger |

### Installation

```bash
dotnet add package LevelUp.Bifrost.Ontology.MCP.Hosting
```

---

## Bifrost.Rag

:::caution[Deprecated]
`Bifrost.Rag` is deprecated. Use `Bifrost.Ontology` with an `IObjectSetProvider` instead — it covers the same retrieval need with a typed object model, and it is where the pgvector and embedding work landed.
:::

Vector store adapters for Retrieval-Augmented Generation patterns.

### Implemented Adapters

| Adapter | Status | Use Case |
|---------|--------|----------|
| `InMemoryVectorSearchAdapter` | Available | Development and testing |

### Key Interfaces

| Type | Purpose |
|------|---------|
| `IVectorSearchAdapter` | Interface for vector similarity search |
| `SearchResult` | Result containing content, score, and metadata |

### Installation

```bash
dotnet add package LevelUp.Bifrost.Rag
```

---

## Installation Scenarios

### Minimal (Non-AI Workflows)

For workflows that don't involve LLM agents:

```bash
dotnet add package LevelUp.Bifrost
```

### Standard (LLM-Powered Workflows)

Most common setup for AI agent workflows:

```bash
dotnet add package LevelUp.Bifrost
dotnet add package LevelUp.Bifrost.Agents
dotnet add package LevelUp.Bifrost.Infrastructure
```

### Ontology (Domain Modeling)

For a typed domain model with compile-time validation:

```bash
dotnet add package LevelUp.Bifrost.Ontology
dotnet add package LevelUp.Bifrost.Ontology.Generators
```

### Ontology with Durable Retrieval

Adds a pgvector-backed object set and an embedding provider:

```bash
dotnet add package LevelUp.Bifrost.Ontology
dotnet add package LevelUp.Bifrost.Ontology.Generators
dotnet add package LevelUp.Bifrost.Ontology.Npgsql
dotnet add package LevelUp.Bifrost.Ontology.Embeddings
```

### Ontology over MCP

Exposes the ontology to external agents:

```bash
dotnet add package LevelUp.Bifrost.Ontology
dotnet add package LevelUp.Bifrost.Ontology.MCP
dotnet add package LevelUp.Bifrost.Ontology.MCP.Hosting
```

---

## Package Dependencies

```plaintext
Bifrost (core)
+-- Bifrost.Contracts
+-- MemoryPack

Bifrost.Contracts
+-- No dependencies

Bifrost.Generators
+-- Microsoft.CodeAnalysis.CSharp
+-- [Compile-time only; ships in the analyzer folder of LevelUp.Bifrost]

Bifrost.Infrastructure
+-- Bifrost
+-- BitFaster.Caching
+-- CommunityToolkit.HighPerformance
+-- MemoryPack
+-- Microsoft.Extensions.Caching.Memory
+-- Microsoft.Extensions.DependencyInjection.Abstractions
+-- Microsoft.Extensions.Logging.Abstractions

Bifrost.Agents
+-- Bifrost
+-- Microsoft.Extensions.AI
+-- Microsoft.Extensions.AI.Abstractions
+-- Microsoft.Extensions.DependencyInjection.Abstractions

Bifrost.Agents.Mcp
+-- Bifrost.Agents
+-- Microsoft.Extensions.AI
+-- Microsoft.Extensions.AI.Abstractions
+-- ModelContextProtocol

Bifrost.Ontology
+-- Microsoft.Extensions.DependencyInjection.Abstractions
+-- Microsoft.Extensions.Logging.Abstractions

Bifrost.Ontology.Generators
+-- Microsoft.CodeAnalysis.CSharp
+-- [Compile-time only]

Bifrost.Ontology.Npgsql
+-- Bifrost.Ontology
+-- Npgsql
+-- Pgvector
+-- Microsoft.Extensions.Logging.Abstractions
+-- Microsoft.Extensions.Options

Bifrost.Ontology.Embeddings
+-- Bifrost.Ontology
+-- Microsoft.Extensions.Http
+-- Microsoft.Extensions.Logging.Abstractions
+-- Microsoft.Extensions.Options

Bifrost.Ontology.MCP
+-- Bifrost.Ontology
+-- Microsoft.Extensions.Logging.Abstractions

Bifrost.Ontology.MCP.Hosting
+-- Bifrost.Ontology.MCP
+-- ModelContextProtocol

Bifrost.Rag  [deprecated]
+-- Bifrost.Agents
+-- Microsoft.Extensions.DependencyInjection.Abstractions
```
