using System.Text.Json;
using System.Text.Json.Serialization;

namespace Strategos.Durable.Workflow.Recovery;

/// <summary>Reads scoped rewind evidence from the installed recovery provider controller.</summary>
public sealed class ControllerRecoveryReconciliationAuthority : IRecoveryReconciliationAuthority
{
    private const string Contract = "strategos-runtime-scope/v1";
    private const int MaximumResponseBytes = 16 * 1024 * 1024;
    private readonly PostgresRecoveryRuntimeGate gate;
    private readonly RecoveryControllerObserver observer;

    /// <summary>Binds the local control gate to an operator-selected absolute executable path and fixed arguments.</summary>
    /// <remarks>The executable must implement the read-only observe-runtime-scope controller operation.</remarks>
    public ControllerRecoveryReconciliationAuthority(PostgresRecoveryRuntimeGate gate, string executable,
        IEnumerable<string>? arguments = null, TimeSpan? timeout = null)
    {
        this.gate = gate ?? throw new ArgumentNullException(nameof(gate));
        this.observer = new(executable, arguments, timeout);
    }

    /// <inheritdoc/>
    public async ValueTask<RecoveryScopeEvidence> ReadScopeAsync(RecoveryEpoch epoch, RecoveryScope scope, CancellationToken cancellationToken)
    {
        var fence = await this.gate.ReadScopeFenceAsync(epoch, scope, cancellationToken).ConfigureAwait(false);
        var request = new ControllerScopeRequest(Contract, epoch.Installation, epoch.Value, scope.Tenant, scope.Scope,
            fence.EvidenceId, fence.RestorePointId, fence.RestoredThrough, fence.FencedAt);
        var input = JsonSerializer.SerializeToUtf8Bytes(request, ControllerScopeJson.Default.ControllerScopeRequest);
        var response = await this.observer.ObserveAsync("observe-runtime-scope", input, MaximumResponseBytes, cancellationToken)
            .ConfigureAwait(false);
        if (response is null)
        {
            throw new RecoveryGateException("The recovery controller did not provide bounded scope evidence.");
        }

        ControllerScopeObservation? observation;
        try
        {
            observation = JsonSerializer.Deserialize(response, ControllerScopeJson.Default.ControllerScopeObservation);
        }
        catch (JsonException)
        {
            throw new RecoveryGateException("The recovery controller returned malformed scope evidence.");
        }

        if (observation is null || !observation.Matches(request))
        {
            throw new RecoveryGateException("The recovery controller evidence does not match the recorded fence and scope.");
        }

        return new(epoch, scope, observation.EvidenceId, fence.RestorePointId, fence.RestoredThrough,
            observation.ObservedThrough, observation.RequiredDestinations, observation.Enumerations,
            observation.Mutations, observation.Effects);
    }
}

internal sealed record ControllerScopeRequest(string Contract, string Installation, long Epoch, string Tenant, string Scope,
    string FenceEvidenceId, string RestorePointId, DateTimeOffset RestoredThrough, DateTimeOffset FencedAt);

internal sealed record ControllerScopeObservation(ControllerScopeRequest Request, string EvidenceId, DateTimeOffset ObservedThrough,
    string[] RequiredDestinations, RecoveryEnumeration[] Enumerations, RecoveryMutationEvidence[] Mutations, RecoveryEffectEvidence[] Effects)
{
    internal bool Matches(ControllerScopeRequest request) =>
        this.Request == request && this.Request.RestoredThrough.EqualsExact(request.RestoredThrough)
        && this.Request.FencedAt.EqualsExact(request.FencedAt) && this.ObservedThrough.Offset == TimeSpan.Zero
        && this.ObservedThrough >= request.FencedAt && !string.IsNullOrWhiteSpace(this.EvidenceId)
        && Array.TrueForAll(this.RequiredDestinations, static value => value is not null)
        && Array.TrueForAll(this.Enumerations, static value => value is not null)
        && Array.TrueForAll(this.Mutations, static value => value is not null)
        && Array.TrueForAll(this.Effects, static value => value is not null);
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.SnakeCaseLower,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow, AllowDuplicateProperties = false,
    RespectNullableAnnotations = true, RespectRequiredConstructorParameters = true)]
[JsonSerializable(typeof(ControllerScopeRequest))]
[JsonSerializable(typeof(ControllerScopeObservation))]
internal sealed partial class ControllerScopeJson : JsonSerializerContext;
