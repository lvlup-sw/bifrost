namespace Bifrost.Core;

/// <summary>Bounds the lifetime of a durable external effect, independently of inbox admission.</summary>
public sealed record DispatchExternalWorkOptions
{
    /// <summary>Sets the lifetime and whether to retain one dependency permit while waiting.</summary>
    public DispatchExternalWorkOptions(TimeSpan lifetime, bool retainDependencyPermit = false)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(lifetime, TimeSpan.FromMicroseconds(1));
        Lifetime = lifetime;
        RetainDependencyPermit = retainDependencyPermit;
    }

    /// <summary>Gets the time allowed from durable acceptance to the external deadline.</summary>
    public TimeSpan Lifetime { get; }

    /// <summary>Gets whether the trusted dependency capacity must survive a wait or a worker loss.</summary>
    public bool RetainDependencyPermit { get; }
}
