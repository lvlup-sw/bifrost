namespace Bifrost.Experimental;

/// <summary>Identifies an experimental declaration for lowering by the isolated compiler.</summary>
[AttributeUsage(AttributeTargets.Method)]
public sealed class DurableBodyAttribute(string key, int version, string stateId) : Attribute
{
    /// <summary>Marks a standalone guard experiment with no durable identity.</summary>
    public DurableBodyAttribute()
        : this(string.Empty, 0, string.Empty)
    {
    }

    /// <summary>Gets the workflow key.</summary>
    public string Key { get; } = key;

    /// <summary>Gets the workflow version.</summary>
    public int Version { get; } = version;

    /// <summary>Gets the immutable state schema.</summary>
    public string StateId { get; } = stateId;
}

/// <summary>Names the immutable slot that carries a result across a suspension.</summary>
[AttributeUsage(AttributeTargets.Method, AllowMultiple = true)]
public sealed class PersistedResultAttribute(string member, string schema, int version) : Attribute
{
    /// <summary>Gets the state member.</summary>
    public string Member { get; } = member;

    /// <summary>Gets the payload schema.</summary>
    public string Schema { get; } = schema;

    /// <summary>Gets the payload version.</summary>
    public int Version { get; } = version;

    /// <summary>Gets the stable key of the producing dispatch.</summary>
    public string? Producer { get; init; }
}
