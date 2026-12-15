using System.Collections.Frozen;
using System.Text.Json;

using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

/// <summary>Delivers an authorized signal using the serializer pinned to the receiving activation.</summary>
internal sealed class DurableWorkflowSignalAdapter(
    DurableCoordinator coordinator,
    RemoteJobPrincipal principal,
    IReadOnlyDictionary<string, WorkflowSignalCatalog> catalogs) : IRunSignals
{
    private readonly FrozenDictionary<string, WorkflowSignalCatalog> bound = catalogs.ToFrozenDictionary(StringComparer.Ordinal);

    private const string PayloadConflict = "The signal delivery identity already exists with a different payload or schema.";

    public async ValueTask<WorkflowSignalDisposition> SendAsync<TPayload>(WorkflowRunIdentity run,
        WorkflowSignal<TPayload> signal, TPayload payload, string deliveryKey, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(signal);
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryKey);
        cancellationToken.ThrowIfCancellationRequested();
        if (string.IsNullOrWhiteSpace(principal.ActorId) || string.IsNullOrWhiteSpace(principal.TenantId) ||
            principal.TenantId != run.Tenant)
        {
            throw new UnauthorizedAccessException("Workflow unavailable.");
        }

        if (run.ActivationId is null || !this.bound.TryGetValue(run.ActivationId, out var catalog) ||
            catalog.Digest != run.GraphDigest || !coordinator.MatchesSignalCatalog(run.ActivationId, catalog))
        {
            throw new NotSupportedException("Register the signal catalog for this run's retained activation.");
        }

        if (!catalog.TryResolve(run.Workflow, signal, out var reader))
        {
            return WorkflowSignalDisposition.Conflict;
        }

        var value = JsonSerializer.SerializeToElement(payload, reader);
        var delivery = new WorkflowSignal
        {
            Name = signal.Name,
            PayloadSchema = signal.Contract.Schema,
            DeliveryKey = deliveryKey,
        };
        try
        {
            var result = await coordinator.DeliverSignalAsync(run, delivery, value, principal.ActorId, cancellationToken);
            return result.Status switch
            {
                DurableSignalDeliveryStatus.Buffered => WorkflowSignalDisposition.Buffered,
                DurableSignalDeliveryStatus.Consumed => WorkflowSignalDisposition.Consumed,
                DurableSignalDeliveryStatus.Duplicate => WorkflowSignalDisposition.Duplicate,
                DurableSignalDeliveryStatus.Ignored => WorkflowSignalDisposition.Ignored,
                _ => throw new InvalidOperationException($"Unknown signal disposition '{result.Status}'."),
            };
        }
        catch (InvalidOperationException conflict) when (conflict.GetType() == typeof(InvalidOperationException) &&
            conflict.Message == PayloadConflict)
        {
            return WorkflowSignalDisposition.Conflict;
        }
    }
}

public sealed partial class DurableCoordinator
{
    internal bool MatchesSignalCatalog(string identity, WorkflowSignalCatalog catalog) => catalog.Matches(activations.Find(identity));
}
