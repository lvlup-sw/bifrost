namespace Bifrost.AspNetCore;

/// <summary>Options for the versioned job protocol that <see cref="JobHttpEndpoints.MapBifrostJobHttp"/> maps.</summary>
public sealed class JobHttpOptions
{
    /// <summary>Gets or sets the maximum UTF-8 body size of a request envelope, in bytes. Defaults to 1 MiB.</summary>
    public int MaxBodyBytes { get; set; } = 1_048_576;
}
