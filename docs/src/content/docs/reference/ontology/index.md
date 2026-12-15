---
title: Ontology API
sidebar:
  order: 1
---

`Bifrost.Ontology` is a type-safe semantic graph for domain modelling: Object Types, Properties, Links, Actions, Events, Lifecycles, and Interfaces declared in C# and validated at compile time by Roslyn analyzers. Agents and dispatchers query the composed graph at runtime through `IOntologyQuery`. This section documents the public API surface for each package — for task-oriented walkthroughs see the [Ontology guide](/bifrost/guide/ontology/).

The fluent `Object<T>` / `Interface<T>` surface stays CLR-generic.
`ObjectTypeFromDescriptor` / `ApplyDelta` is the first-class CLR-free path. A
SymbolKey-only interface fan-out is not expressible — see
[Polyglot Descriptors](/bifrost/guide/ontology/polyglot-descriptors/#clr-free-and-polymorphic-cannot-combine).
Actions use immutable typed predicates through fluent `Requires`,
`RequiresSoft`, and `Ensures` overloads or descriptor-first
`ActionPrecondition` / `ActionGuarantee` values.

## Package map

| Package | Contains | Use when |
|---|---|---|
| `LevelUp.Bifrost.Knowledge` | `DomainOntology`, fluent builders (`IOntologyBuilder`, `IObjectTypeBuilder<T>`, ...), descriptor records, `IOntologyQuery`, `IObjectSetProvider`, `IObjectSetWriter`, expression nodes, `IActionDispatcher`, `IEmbeddingProvider`, `IOntologySource`, `OntologyGraph` | You define domain ontologies or write a runtime consumer (e.g. an MCP tool, a dispatcher decorator). |
| `LevelUp.Bifrost.Knowledge.Npgsql` | `PgVectorObjectSetProvider`, `PgVectorOptions`, schema-creation helpers. Implements `IObjectSetProvider` + `IObjectSetWriter` against PostgreSQL with the `pgvector` extension. | You run similarity search against a PostgreSQL instance with `pgvector`. |
| `LevelUp.Bifrost.Knowledge.Embeddings` | OpenAI-compatible `IEmbeddingProvider` implementation. | You need a production embedding provider without writing your own. |
| `LevelUp.Bifrost.Mcp` | Progressive disclosure MCP integration (`OntologyToolDescriptor`, `_meta` envelope). | You expose ontology actions over MCP. |

## Reference pages

The pages below are sourced directly from the `.cs` files under `src/Bifrost.Ontology/` and `src/Bifrost.Ontology.Npgsql/`. Each page lists members with signatures, return types, and the XML-doc summary attached to the member.

- [`IOntologyQuery`](/bifrost/reference/ontology/api/ontology-query/) — runtime query surface (types, actions, links, lifecycle, blast radius, pattern violations).
- [`IObjectSetProvider` & expressions](/bifrost/reference/ontology/api/object-set-provider/) — read/write paths against an object backend and the expression tree they consume.
- [`IEmbeddingProvider`](/bifrost/reference/ontology/api/embedding-provider/) — embedding generation contract.
- [Action Dispatcher](/bifrost/reference/ontology/api/dispatcher/) — `IActionDispatcher`, `DispatchReadOnlyAsync`, `ActionResult`, `IActionDispatchObserver`.
- [`IOntologySource` & Builder](/bifrost/reference/ontology/api/source/) — external-source extension contract and the `IOntologyBuilder` DSL.
- [Graph Versioning](/bifrost/reference/ontology/graph-versioning/) — `OntologyGraph.Version` hash and cache invalidation.
- [`Bifrost.Ontology.Npgsql`](/bifrost/reference/ontology/npgsql/) — pgvector-backed provider, `PgVectorOptions`, `EnsureSchemaAsync`.

The NuGet package uses the Knowledge name. C# namespaces remain under `Bifrost.Ontology`.

## Where to go from here

- **Building your first ontology:** start with [Getting Started with Ontology](/bifrost/guide/ontology/).
- **Similarity search setup:** [Similarity search guide](/bifrost/guide/ontology/similarity-search/) walks through `IEmbeddingProvider` + `pgvector` end to end.
- **Diagnostic code lookup:** [Diagnostics index](/bifrost/reference/diagnostics/) lists every `AONT` code with severity and fix.
