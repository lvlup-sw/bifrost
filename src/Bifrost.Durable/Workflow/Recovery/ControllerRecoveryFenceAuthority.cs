using System.Text.Json;
using System.Text.Json.Serialization;

namespace Strategos.Durable.Workflow.Recovery;

/// <summary>Verifies a recorded runtime fence through the installed recovery provider controller.</summary>
public sealed class ControllerRecoveryFenceAuthority : IRecoveryFenceAuthority
{
    private const string Contract = "strategos-runtime-fence/v1";
    private const int MaximumResponseBytes = 16 * 1024;
    private readonly RecoveryControllerObserver observer;

    /// <summary>Uses an operator-selected absolute executable path and fixed arguments.</summary>
    /// <remarks>The executable must implement the read-only observe-runtime-fence controller operation.</remarks>
    public ControllerRecoveryFenceAuthority(string executable, IEnumerable<string>? arguments = null, TimeSpan? timeout = null) =>
        this.observer = new(executable, arguments, timeout);

    /// <inheritdoc/>
    public async ValueTask<bool> VerifyRevocationAsync(RecoveryFenceEvidence evidence, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(evidence);
        cancellationToken.ThrowIfCancellationRequested();
        if (evidence.Epoch.Value is < 1 or long.MaxValue || evidence.RestorePoint.Offset != TimeSpan.Zero)
        {
            return false;
        }

        var request = new ControllerFenceRequest(Contract, evidence.Epoch.Installation, evidence.Epoch.Value,
            evidence.EvidenceId, evidence.RestorePointId, evidence.RestorePoint);
        var input = JsonSerializer.SerializeToUtf8Bytes(request, ControllerFenceJson.Default.ControllerFenceRequest);
        var response = await this.observer.ObserveAsync("observe-runtime-fence", input, MaximumResponseBytes, cancellationToken)
            .ConfigureAwait(false);
        if (response is null)
        {
            return false;
        }

        try
        {
            return JsonSerializer.Deserialize(response, ControllerFenceJson.Default.ControllerFenceObservation)?.Proves(request) == true;
        }
        catch (JsonException)
        {
            return false;
        }
    }
}

internal sealed record ControllerFenceRequest(string Contract, string Installation, long PreviousEpoch, string EvidenceId,
    string RestorePointId, DateTimeOffset RestorePoint);

internal sealed record ControllerFenceObservation(string Contract, string Installation, long PreviousEpoch, long FencedEpoch,
    string EvidenceId, string RestorePointId, DateTimeOffset RestorePoint, bool WriterRouteClosed, bool FormerWriterFenced,
    bool OldDatabaseSessionsRevoked, bool OldDatabaseCredentialsRevoked, bool OldIngressCredentialsRevoked, bool OldSchedulerCredentialsRevoked,
    bool OldWorkerCredentialsRevoked, bool OldCallbackCredentialsRevoked, bool OldPublisherCredentialsRevoked, bool RestorePointVerified)
{
    internal bool Proves(ControllerFenceRequest request) =>
        this.Contract == request.Contract && this.Installation == request.Installation && this.PreviousEpoch == request.PreviousEpoch &&
        this.FencedEpoch == request.PreviousEpoch + 1 && this.EvidenceId == request.EvidenceId && this.RestorePointId == request.RestorePointId &&
        this.RestorePoint.EqualsExact(request.RestorePoint) && this.WriterRouteClosed && this.FormerWriterFenced && this.OldDatabaseSessionsRevoked &&
        this.OldDatabaseCredentialsRevoked && this.OldIngressCredentialsRevoked && this.OldSchedulerCredentialsRevoked && this.OldWorkerCredentialsRevoked &&
        this.OldCallbackCredentialsRevoked && this.OldPublisherCredentialsRevoked && this.RestorePointVerified;
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.SnakeCaseLower,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow, AllowDuplicateProperties = false)]
[JsonSerializable(typeof(ControllerFenceRequest))]
[JsonSerializable(typeof(ControllerFenceObservation))]
internal sealed partial class ControllerFenceJson : JsonSerializerContext;
