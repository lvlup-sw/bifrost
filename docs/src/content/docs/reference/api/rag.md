---
title: "Migrate vector retrieval"
---

`IVectorSearchAdapter`, `VectorSearchResult` and the `Bifrost.Rag` assembly are removed in 4.2.0. For a new provider implement `IObjectSetProvider.ExecuteSimilarityAsync` and return scored objects through `ScoredObjectSetResult<T>`.

1. Identify the domain type and the text used for embedding. Preserve source IDs when migrating existing chunks.
2. Register an [embedding provider](/bifrost/reference/ontology/api/embedding-provider/) that matches the dimensions of the stored vectors.
3. Apply the caller’s scope and filters to the object set. Follow [similarity search](/bifrost/guide/ontology/similarity-search/) to materialize results.
4. Compare returned IDs, ranking and empty results with a fixed set of queries before replacing the adapter.

See [PostgreSQL storage](/bifrost/reference/ontology/npgsql/) for persistent indexes.
