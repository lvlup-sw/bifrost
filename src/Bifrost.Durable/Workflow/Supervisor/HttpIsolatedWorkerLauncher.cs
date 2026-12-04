using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using System.Text.Json.Serialization;

using Strategos.Durable.Workflow.Recovery;

namespace Strategos.Durable.Workflow.Supervisor;

/// <summary>Calls a private runner implementing the fenced idempotent launch contract.</summary>
/// <remarks>The supervisor's client credential is transport-only. Configure the private client without redirects.</remarks>
public sealed class HttpIsolatedWorkerLauncher : IIsolatedWorkerLauncher
{
    private readonly HttpClient client;

    /// <summary>Uses a private launcher endpoint whose fencing contract the deployment has verified.</summary>
    public HttpIsolatedWorkerLauncher(HttpClient client, bool enforcesLaunchAuthority, bool enforcesRecoveryEpoch = false)
    {
        ArgumentNullException.ThrowIfNull(client);
        if (client.BaseAddress is not { IsAbsoluteUri: true, Scheme: "https" } address ||
            !address.AbsolutePath.EndsWith('/') || address.UserInfo.Length != 0 ||
            address.Query.Length != 0 || address.Fragment.Length != 0)
        {
            throw new ArgumentException("Use a private HTTPS base address ending in a slash.", nameof(client));
        }

        this.client = client;
        this.EnforcesLaunchAuthority = enforcesLaunchAuthority;
        this.EnforcesRecoveryEpoch = enforcesRecoveryEpoch;
    }

    /// <inheritdoc/>
    public bool EnforcesLaunchAuthority { get; }

    /// <inheritdoc/>
    public bool EnforcesRecoveryEpoch { get; }

    /// <inheritdoc/>
    public async ValueTask<IsolatedWorkerObservation> LookupAsync(Guid launchId, CancellationToken cancellationToken)
    {
        using var call = new HttpRequestMessage(HttpMethod.Get, Path(launchId));
        return await this.SendAsync(call, lookup: true, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<IsolatedWorkerObservation> StartAsync(
        IsolatedWorkerRequest request, SupervisedClaim authority, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(authority);
        using var call = new HttpRequestMessage(HttpMethod.Put, Path(request.LaunchId))
        {
            Content = JsonContent.Create(new WorkerLaunchCommand(request, authority), SupervisorWireContext.Default.WorkerLaunchCommand),
        };
        return await this.SendAsync(call, lookup: false, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<IsolatedWorkerObservation> StopAsync(
        Guid launchId, SupervisedClaim authority, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(authority);
        using var call = new HttpRequestMessage(HttpMethod.Put, Path(launchId) + "/stop")
        {
            Content = JsonContent.Create(authority, SupervisorWireContext.Default.SupervisedClaim),
        };
        return await this.SendAsync(call, lookup: false, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<IsolatedWorkerObservation> StopRetiredAsync(Guid launchId, CancellationToken cancellationToken)
    {
        using var call = new HttpRequestMessage(HttpMethod.Put, Path(launchId) + "/retire");
        return await this.SendAsync(call, lookup: false, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<IsolatedWorkerObservation> StopAsync(
        Guid launchId, SupervisedClaim authority, RecoveryEpoch epoch, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(authority);
        ArgumentNullException.ThrowIfNull(epoch);
        using var call = new HttpRequestMessage(HttpMethod.Put, Path(launchId) + "/stop")
        {
            Content = JsonContent.Create(new WorkerStopCommand(authority, epoch), SupervisorWireContext.Default.WorkerStopCommand),
        };
        return await this.SendAsync(call, lookup: false, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<IsolatedWorkerObservation> StopRetiredAsync(
        Guid launchId, RecoveryScope scope, RecoveryEpoch epoch, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentNullException.ThrowIfNull(epoch);
        using var call = new HttpRequestMessage(HttpMethod.Put, Path(launchId) + "/retire")
        {
            Content = JsonContent.Create(new WorkerRetireCommand(scope, epoch), SupervisorWireContext.Default.WorkerRetireCommand),
        };
        return await this.SendAsync(call, lookup: false, cancellationToken).ConfigureAwait(false);
    }

    private static string Path(Guid launchId)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(launchId, Guid.Empty);
        return $"launches/{launchId:N}";
    }

    private async Task<IsolatedWorkerObservation> SendAsync(HttpRequestMessage call, bool lookup, CancellationToken ct)
    {
        try
        {
            using var response = await this.client.SendAsync(call, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
            if (response.StatusCode == HttpStatusCode.NotFound)
            {
                return new(lookup ? IsolatedWorkerState.Missing : IsolatedWorkerState.Unknown);
            }

            if (response.StatusCode is HttpStatusCode.RequestTimeout or HttpStatusCode.TooManyRequests || (int)response.StatusCode >= 500)
            {
                return new(IsolatedWorkerState.Unknown);
            }

            response.EnsureSuccessStatusCode();
            var observed = await response.Content.ReadFromJsonAsync(SupervisorWireContext.Default.IsolatedWorkerObservation, ct)
                .ConfigureAwait(false);
            return observed is not null && Enum.IsDefined(observed.State) ? observed : new(IsolatedWorkerState.Unknown);
        }
        catch (HttpRequestException error) when (error.StatusCode is null)
        {
            throw new WorkerLaunchUncertainException("The runner did not confirm its operation.", error);
        }
        catch (OperationCanceledException error) when (!ct.IsCancellationRequested)
        {
            throw new WorkerLaunchUncertainException("The runner response elapsed.", error);
        }
        catch (JsonException error)
        {
            throw new WorkerLaunchUncertainException("The runner did not return a known observation.", error);
        }
    }
}

/// <summary>The private runner command for accepting one worker launch.</summary>
public sealed record WorkerLaunchCommand(IsolatedWorkerRequest Worker, SupervisedClaim Authority);

/// <summary>The private runner command for stopping an active independently fenced launch.</summary>
public sealed record WorkerStopCommand(SupervisedClaim Authority, RecoveryEpoch RecoveryEpoch);

/// <summary>The private runner command for retiring a superseded launch.</summary>
public sealed record WorkerRetireCommand(RecoveryScope Scope, RecoveryEpoch RecoveryEpoch);

/// <summary>The JSON contract shared by the trusted worker runner and its client.</summary>
[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase, UseStringEnumConverter = true,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingDefault, UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
    AllowDuplicateProperties = false)]
[JsonSerializable(typeof(WorkerLaunchCommand))]
[JsonSerializable(typeof(SupervisedClaim))]
[JsonSerializable(typeof(WorkerStopCommand))]
[JsonSerializable(typeof(WorkerRetireCommand))]
[JsonSerializable(typeof(IsolatedWorkerObservation))]
public sealed partial class SupervisorWireContext : JsonSerializerContext;
