using Microsoft.Extensions.Logging;

namespace Bifrost.Durable.Workflow.Supervisor;

/// <summary>Writes identifier-only lifecycle events and optionally enriches a separate protected host sink.</summary>
public sealed partial class WorkerLogPolicy
{
    private readonly Func<string, string, bool>? authorize;
    private readonly Action<Guid, string, string, bool>? protectedSink;

    /// <summary>Enables sanitized production logging without identity enrichment.</summary>
    public WorkerLogPolicy()
    {
    }

    /// <summary>Checks the trusted tenant and ingress actor on each event before invoking the protected sink.</summary>
    public WorkerLogPolicy(Func<string, string, bool> authorize, Action<Guid, string, string, bool> protectedSink)
    {
        ArgumentNullException.ThrowIfNull(authorize);
        ArgumentNullException.ThrowIfNull(protectedSink);
        this.authorize = authorize;
        this.protectedSink = protectedSink;
    }

    internal void Report(ILogger logger, IsolatedWorkerRequest request, bool failed)
    {
        try
        {
            if (failed) Failed(logger, request.LaunchId);
            else Started(logger, request.LaunchId);
        }
        catch (Exception)
        {
        }

        try
        {
            var tenant = request.Address.Tenant;
            if (request.IngressActor is { Length: > 0 and <= 256 } actor && tenant.Length <= 256 &&
                this.authorize?.Invoke(tenant, actor) == true)
                this.protectedSink!(request.LaunchId, tenant, actor, failed);
        }
        catch (Exception)
        {
            // Authorization and observer failures cannot alter the handler outcome.
        }
    }

    [LoggerMessage(EventId = 1211, Level = LogLevel.Information, Message = "Worker launch {LaunchId} started.")]
    private static partial void Started(ILogger logger, Guid launchId);

    [LoggerMessage(EventId = 1212, Level = LogLevel.Error, Message = "Worker launch {LaunchId} failed.")]
    private static partial void Failed(ILogger logger, Guid launchId);
}
