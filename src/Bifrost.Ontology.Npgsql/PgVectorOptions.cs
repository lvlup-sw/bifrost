namespace Bifrost.Ontology.Npgsql;

/// <summary>
/// Configuration options for the pgvector-backed object set provider.
/// </summary>
public sealed class PgVectorOptions
{
    /// <summary>
    /// PostgreSQL connection string.
    /// </summary>
    public string ConnectionString { get; set; } = string.Empty;

    /// <summary>
    /// Database schema to use for tables. Defaults to "public".
    /// </summary>
    public string Schema { get; set; } = "public";

    /// <summary>
    /// When true, automatically creates tables and indexes on first use.
    /// </summary>
    public bool AutoCreateSchema { get; set; }

    /// <summary>
    /// The type of pgvector index to create. Defaults to HNSW.
    /// </summary>
    public PgVectorIndexType IndexType { get; set; } = PgVectorIndexType.Hnsw;

    /// <summary>
    /// Optional pgvector ITERATIVE-SCAN knobs (DR-13/R8) applied per similarity
    /// query via transaction-scoped <c>SET LOCAL</c>. Defaults to
    /// <see cref="IterativeScanMode.StrictOrder"/> so filtered HNSW similarity
    /// queries never under-return rows out of the box. Set to <c>null</c> to use
    /// the session default without <c>SET LOCAL</c>.
    /// </summary>
    public IterativeScanOptions? IterativeScan { get; set; } = new() { Mode = IterativeScanMode.StrictOrder };

    /// <summary>
    /// The row limit applied to a structural read (<c>ExecuteAsync</c> /
    /// <c>StreamAsync</c>) that is not wrapped in a
    /// <see cref="Bifrost.Ontology.ObjectSets.PageExpression"/>. Defaults to 100;
    /// must be at least 1. Read larger sets page by page with a
    /// <see cref="Bifrost.Ontology.ObjectSets.PageExpression"/>.
    /// </summary>
    public int DefaultReadLimit { get; set; } = Internal.SqlGenerator.DefaultSelectLimit;
}

/// <summary>
/// Supported pgvector index types.
/// </summary>
public enum PgVectorIndexType
{
    /// <summary>IVFFlat index — good balance of build time and query performance.</summary>
    IvfFlat,

    /// <summary>HNSW index — faster queries, slower builds, more memory.</summary>
    Hnsw,
}
