# Strategos.Ontology.MCP.Hosting

MCP server hosting bridge for Strategos ontology. Adapts ontology tool descriptors into [ModelContextProtocol](https://www.nuget.org/packages/ModelContextProtocol) server tools and registers them on an MCP server builder.

## Installation

```bash
dotnet add package LevelUp.Strategos.Ontology.MCP.Hosting
```

Brings in `LevelUp.Strategos.Ontology.MCP` (the SDK-free core) and the `ModelContextProtocol` server SDK.

## Why a separate package

The core `Strategos.Ontology.MCP` package stays free of any `ModelContextProtocol` dependency so it can be referenced by AOT-published and SDK-agnostic consumers. This companion package carries the server-SDK bridge.

## Usage

```csharp
using Microsoft.Extensions.DependencyInjection;
using Strategos.Ontology.MCP.Hosting;

builder.Services
    .AddOntology(o => o.AddDomain<MyDomain>())   // registers OntologyGraph + IObjectSetProvider
    .AddMcpServer()
    .AddOntologyTools();                          // resolves the graph + providers from DI
```

`AddOntologyTools` discovers the four ontology tools (`ontology_explore`, `ontology_query`, `ontology_action`, `ontology_validate`) and registers them as **provider-bound** MCP server tools: each tool dispatches against the host's DI-resolved `IObjectSetProvider` (and, where applicable, `IActionDispatcher`, `IEventStreamProvider`, `IOntologyQuery`), resolved per call from the request's `IServiceProvider`. So `ontology_query` executes against the configured provider and returns real rows.

`ontology_action` is fail-closed: it dispatches only when the MCP transport supplies an authenticated `ClaimsPrincipal` that can be bound to an ontology principal. The default resolver reads the principal ID from `ClaimTypes.NameIdentifier` (or `sub`) and requires an `ActionPrincipalClaimTypes.PrincipalType` claim whose value is the caller's ontology descriptor name. Register a custom `IActionPrincipalResolver` when the host uses different claims:

```csharp
builder.Services.AddSingleton<IActionPrincipalResolver, MyActionPrincipalResolver>();
```

Missing authentication, principal type, or principal ID returns a failed action result without invoking `IActionDispatcher`.

Actions marked `RequiresConfirmation` are refused without invoking `IActionDispatcher` unless the host registers an `IActionConfirmationVerifier` that holds a server-side confirmation for that caller, action and object:

```csharp
builder.Services.AddSingleton<IActionConfirmationVerifier, MyActionConfirmationVerifier>();
```

It also registers `ontology_traverse` — an instance-anchored traversal tool that walks from a specific object instance across a reified association to a far endpoint, with edge-attribute filtering. Its inputs are closed-vocabulary (a `linkName` from the graph, an integer `depth` ≤ 3, a `direction` of `ToDestination`/`ToSource`); malformed arguments return `isError: true` (never a thrown protocol error), and a large subgraph returns a `resource_link` plus an opaque cursor. Use the `ontology_explore` `associations` scope to discover the reified associations and endpoints to traverse.

The no-argument overload resolves the `OntologyGraph` from the service collection. Pass a graph explicitly when it is not registered there:

```csharp
builder.Services
    .AddMcpServer()
    .AddOntologyTools(ontologyGraph);
```

To obtain the adapted tools directly:

```csharp
IEnumerable<McpServerTool> tools = OntologyServerToolFactory.CreateServerTools(ontologyGraph);
```

Each tool preserves the originating descriptor's `OutputSchema`, annotations, and action constraint summaries (carried in the tool's `_meta`). The query path requires an `IObjectSetProvider` in the host's service provider; register one (e.g. via `AddOntology`) before serving traffic.

## License

MIT

For a tenant-scoped MCP endpoint, use `AddScopedOntologyTools` with a map of
tool names to required grants. The transport supplies one authenticated identity
with one `strategos:tenant` claim and a consistent actor identifier. Bind services
for that tenant and actor. The scoped catalog requires
`IScopedOntologyToolAuthorizer` and checks its live grant at discovery and execution.

Register the shared `KnowledgeQuery` with `AddKnowledgeQueries<TPolicy>()` and
the same graph passed to the MCP catalog. `ontology_query` supports bounded
structural reads and a named direct link. Knowledge applies its tenant and actor
policy to the root and every returned link target before paging. Pass
`nextCursor` back as `cursor` with identical query arguments and the same
authenticated caller. The scoped catalog protects continuations for its
own host lifetime by default. Each page reapplies the live grant and Knowledge
policy. New sessions in the same catalog can continue.

To continue on a replacement host or another instance of the same catalog,
pass a stable, unique `cursorCatalog` and the same host-owned 32-byte
`cursorKey` to `AddScopedOntologyTools`. Keep the key in the application's
protected secret storage and supply it at registration. The catalog copies
the supplied key. Changing the catalog name or key requires callers to request
a new first page. The cursor still requires an identical graph, query and
authenticated scope. These are offset pages over current results, so concurrent
changes can shift pages.

To expose `ontology_action`, also register `IScopedOntologyActionDispatcher`.
Both explicit-ID and batch calls check Knowledge visibility. The host dispatcher
receives the server's exact tool grant. It must authorize the tenant, actor,
grant and target within the mutation boundary. For PostgreSQL, register
`PostgresScopedOntologyActionDispatcher` from the Npgsql package and supply
an `IPostgresScopedOntologyActionBinder` for the application's canonical store.
The binder locks the live grant and target and returns the current authorities
and action pipeline bound to the supplied transaction. Keep the discovery
authorizer on the same authoritative grant store.

The pgvector provider supports `ontology_traverse` when the host grants it and
the ontology declares a link to the exact reified association. Knowledge applies
the live scope to the source, every association row and every endpoint in one
query before paging. PostgreSQL reads currently valid association rows. The
graph-backed memory provider reads its active attributed relations. The
association and both endpoints need visibility rules. Repeated hops require both
roles to use the same descriptor. Pass the issued `nextCursor` with the same
anchor, link, direction, depth, edge filter, and authenticated scope. These
continuations use the catalog's cursor protection and apply all three visibility
rules again on each page. Existing scoped traversal cursors from earlier hosts
require a fresh first page. A provider without scoped association reads keeps
the tool unavailable.

An `ontology_query` filter compares declared, stored properties. Use
single-quoted equality or inequality for strings, such as `Symbol == 'AAPL'`
or `Symbol != 'AAPL'`. For decimal
properties use `==`, `<`, `<=`, `>`, or `>=` with an unquoted fixed-point
literal, such as `Amount > 0`. The literal must be exactly representable as a
.NET decimal. Combine comparisons with `&&` and `||`. Conjunctions bind more
tightly than disjunctions unless parentheses group the comparisons explicitly.
Groups can be nested up to 16 levels. A null string differs from a quoted value. An operator or parenthesis inside a quoted string is part of its
value.

Structural reads apply the filter to the root before traversing any link.
Semantic reads apply it before either ranking leg. For a structural query
with one direct `traverseLink`, use `targetFilter` with the same syntax
to filter the visible linked objects before paging. For example, `filter: "Symbol == 'AAPL'"`,
`traverseLink: "Orders"`, and `targetFilter: "Amount > 0"` select visible
positive orders linked to that visible position. Repeat both filters on
continuation requests. A structural query can supply `linkPath` with two to
four declared direct link names in traversal order. Each step resolves its
target from the current descriptor. The source filter and every descriptor's
visibility policy apply before selection, and the target filter applies to
the final objects before paging. Repeat the ordered path and both filters on
continuation requests. A structural query can also follow a second declared
direct link with `traverseLink` and `thenTraverseLink`. The second link belongs to the descriptor reached
by `traverseLink`, and the response lists the final visible objects. The source
filter applies before the first hop. An optional target filter applies after the
second hop and before paging. Repeat both link names and filters on continuation
requests. Use `include: "Properties"` to request the default
property shape explicitly. Use `interfaceName` with the exact published
interface name to narrow the requested object type. The scoped query returns
the same object shape for an implementor, or an empty result when the type
does not implement the registered interface. This option applies to structural
and semantic root queries. It cannot be combined with link traversal.
For one authorized source object, use `include: "LinkedObjects"`, a
`traverseLink` to one declared direct link, and equality on the source's
string key, such as `Id == 'position-42'`. The response carries the source in
`items` and up to ten visible target objects in `linkedObjects.items`.
`linkedObjects.truncated` marks additional visible targets. The inclusion
does not support reified associations, interface narrowing, or semantic
search. Other inclusion facets and validation remain unavailable.

A scoped server can register one `AddScopedOntologySearch<T>` binding per
domain-qualified descriptor. The binding pins the retrieval profile, ranking
mode, result limit, and lexical field where required. A caller supplies the
search text in `ontology_query.semanticQuery`. The optional semantic `topK`
accepts a positive bound up to the host's registered limit. Knowledge applies
the current tenant and actor visibility before ranking and uses that bound
for each leg and the fused result.
A hybrid query reports reciprocal fusion and the available leg scores in
`_meta.hybrid`. If the lexical leg returns no visible matches, it reports
`sparse-empty` and returns the visible vector hits with their original scores.
