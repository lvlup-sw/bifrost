using System.Collections.Immutable;
using Marten;

namespace Strategos.Durable.Hosting;

/// <summary>Declares the document mappings applied to a durable PostgreSQL host.</summary>
public sealed class MartenDefinition(string schema)
{
    /// <summary>Gets the document schema.</summary>
    public string Schema { get; } = schema;

    /// <summary>Gets native store configuration applied before the application documents.</summary>
    public ImmutableArray<Action<StoreOptions>> Include { get; init; } = [];

    /// <summary>Gets the application document mappings.</summary>
    public ImmutableArray<DocumentMapping> Documents { get; init; } = [];

    /// <summary>Applies the declarations using Marten's native mapping API.</summary>
    public void Apply(StoreOptions store)
    {
        ArgumentNullException.ThrowIfNull(store);
        store.DatabaseSchemaName = Schema;
        foreach (var configure in Include)
        {
            configure(store);
        }

        foreach (var document in Documents)
        {
            document.Apply(store);
        }
    }
}

/// <summary>A document type registered with Marten.</summary>
public abstract class DocumentMapping
{
    internal abstract void Apply(StoreOptions store);
}

/// <summary>Maps a CLR document using Marten conventions and optional native refinements.</summary>
public sealed class Document<T>(Action<MartenRegistry.DocumentMappingExpression<T>>? configure = null) : DocumentMapping
{
    internal override void Apply(StoreOptions store)
    {
        var mapping = store.Schema.For<T>();
        configure?.Invoke(mapping);
    }
}
