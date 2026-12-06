namespace Strategos.Ontology.Builder;

/// <summary>A named, reusable object declaration for a domain's native ontology builder.</summary>
public sealed class ObjectType<T>(Action<IObjectTypeBuilder<T>> configure)
    where T : class
{
    /// <summary>Configures the key, properties, links and actions through the native typed builder.</summary>
    public Action<IObjectTypeBuilder<T>> Configure { get; } =
        configure ?? throw new ArgumentNullException(nameof(configure));
}
