namespace Bifrost.Contracts;

/// <summary>The carrier and receipt guarantees available for this registered job.</summary>
public sealed record JobCarrierCapabilities(
    bool Durable,
    TimeSpan ReceiptRetention,
    bool DependencyLimits,
    bool ExternalWait,
    bool Scheduling,
    bool Management);

/// <summary>Describes guarantees that a host has validated during registration and startup.</summary>
public interface IJobCapabilities
{
    /// <summary>Returns the guarantees advertised for a registered job visible in this scope.</summary>
    ValueTask<JobCarrierCapabilities?> GetCapabilitiesAsync(JobKeyV1 job, CancellationToken cancellationToken = default);
}
