using System.ComponentModel;
using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Strategos.Durable.Workflow.Recovery;

/// <summary>Verifies a recorded runtime fence through the installed recovery provider controller.</summary>
public sealed class ControllerRecoveryFenceAuthority : IRecoveryFenceAuthority
{
    private const string Contract = "strategos-runtime-fence/v1";
    private const int MaximumResponseBytes = 16 * 1024;
    private readonly string executable;
    private readonly string[] arguments;
    private readonly TimeSpan timeout;

    /// <summary>Uses an operator-selected absolute executable path and fixed arguments.</summary>
    /// <remarks>The executable must implement the read-only observe-runtime-fence controller operation.</remarks>
    public ControllerRecoveryFenceAuthority(string executable, IEnumerable<string>? arguments = null, TimeSpan? timeout = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(executable);
        if (!Path.IsPathFullyQualified(executable))
        {
            throw new ArgumentException("Use the full path of the installed recovery controller.", nameof(executable));
        }

        this.executable = executable;
        this.arguments = arguments?.ToArray() ?? [];
        this.timeout = timeout ?? TimeSpan.FromSeconds(15);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(this.timeout, TimeSpan.Zero, nameof(timeout));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(this.timeout, TimeSpan.FromMinutes(1), nameof(timeout));
    }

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
        var start = new ProcessStartInfo(this.executable)
        {
            UseShellExecute = false,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        foreach (var argument in this.arguments)
        {
            start.ArgumentList.Add(argument);
        }

        start.ArgumentList.Add("observe-runtime-fence");
        using var process = new Process { StartInfo = start };
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(this.timeout);
        if (!TryStart(process))
        {
            return false;
        }

        try
        {
            var response = ReadResponseAsync(process.StandardOutput.BaseStream, deadline);
            await Task.WhenAll(response, WriteRequestAsync(process, input, deadline.Token),
                process.StandardError.BaseStream.CopyToAsync(Stream.Null, deadline.Token), process.WaitForExitAsync(deadline.Token))
                .ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            return process.ExitCode == 0 && (await response.ConfigureAwait(false)) is { } observation && observation.Proves(request);
        }
        catch (Exception error) when (error is OperationCanceledException or IOException or JsonException)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return false;
        }
        finally
        {
            await StopAsync(process).ConfigureAwait(false);
        }
    }

    private static bool TryStart(Process process)
    {
        try
        {
            return process.Start();
        }
        catch (Win32Exception)
        {
            return false;
        }
    }

    private static async Task WriteRequestAsync(Process process, byte[] input, CancellationToken cancellationToken)
    {
        await using var stream = process.StandardInput.BaseStream;
        await stream.WriteAsync(input, cancellationToken).ConfigureAwait(false);
    }

    private static async Task<ControllerFenceObservation?> ReadResponseAsync(Stream output, CancellationTokenSource deadline)
    {
        var buffer = new byte[MaximumResponseBytes + 1];
        var size = await output.ReadAtLeastAsync(buffer, buffer.Length, false, deadline.Token).ConfigureAwait(false);
        if (size > MaximumResponseBytes)
        {
            await deadline.CancelAsync().ConfigureAwait(false);
            return null;
        }

        return JsonSerializer.Deserialize(buffer.AsSpan(0, size), ControllerFenceJson.Default.ControllerFenceObservation);
    }

    private static async Task StopAsync(Process process)
    {
        if (process.HasExited)
        {
            return;
        }

        try
        {
            process.Kill(entireProcessTree: true);
        }
        catch (InvalidOperationException) when (process.HasExited)
        {
            return;
        }

        using var stopDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        try
        {
            await process.WaitForExitAsync(stopDeadline.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stopDeadline.IsCancellationRequested)
        {
            throw new RecoveryGateException("The recovery controller did not exit after its evidence check was stopped.");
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
