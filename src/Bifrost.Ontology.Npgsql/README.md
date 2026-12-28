# Bifrost.Ontology.Npgsql

A PostgreSQL object-set provider for Bifrost.Ontology, backed by pgvector. It runs ontology queries and traversals as SQL.

The in-memory provider and this provider answer the same queries. Move from one to the other without a change to the query code.

## Requirements

- PostgreSQL 13 or later.
- The `vector` extension, for similarity search.

## Installation

```bash
dotnet add package LevelUp.Bifrost.Ontology.Npgsql
```

## Register the provider

<!-- snippet: pgvector-object-sets -->
```csharp
services.AddPgVectorObjectSets(options =>
{
    options.ConnectionString = configuration.GetConnectionString("Ontology") ?? throw new InvalidOperationException("Set ConnectionStrings:Ontology in the configuration.");
    options.Schema = "ontology";
    options.AutoCreateSchema = true;
    options.IndexType = PgVectorIndexType.Hnsw;
});
```

The call registers three services: the provider, `IObjectSetProvider` and `IObjectSetWriter`.

## Options

| Option | Default | Purpose |
|---|---|---|
| `ConnectionString` | (none) | The PostgreSQL connection string. Required. |
| `Schema` | `public` | The schema that holds the ontology tables |
| `AutoCreateSchema` | `false` | Creates the schema and the tables at start-up |
| `IndexType` | `IvfFlat` | The vector index type. `Hnsw` is the other value. |
| `IterativeScan` | (none) | Iterative-scan settings for a filtered similarity query |

Set `AutoCreateSchema` in development only. In production, apply the schema through the migration process.

## Generated identifiers

PostgreSQL truncates an identifier at 63 bytes. A long descriptor name or role name can therefore collide with another one, or can name a table that does not exist.

This provider sends every table name, endpoint column and index name through one truncate-and-hash function. The data-definition statements and the data-manipulation statements therefore derive the same identifier from the same logical name. A name within the limit is unchanged.

## Related packages

- `LevelUp.Bifrost.Ontology` — the descriptor model and the query surface.
- `LevelUp.Bifrost.Ontology.Embeddings` — an embedding provider for similarity search.


## Scoped ontology actions

Register `PostgresScopedOntologyActionDispatcher` as
`IScopedOntologyActionDispatcher` for a PostgreSQL-backed scoped action host.
Bind `IPostgresScopedOntologyActionBinder` to the application's domain store
and provide the data source that owns the target and grant records. The binder
uses the supplied transaction to verify the exact tenant, actor, grant, action
and target. Hold the grant lock and the target write lock until the transaction ends. Return
the existing ontology action pipeline with its facts, relation reads and
writes bound to that transaction. The dispatcher reuses the authenticated
actor identity, intersects its claims with current grants, and commits after
the action succeeds. A denied or failed action rolls back.
