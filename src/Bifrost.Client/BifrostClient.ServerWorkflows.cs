// =============================================================================
// <copyright file="BifrostClient.ServerWorkflows.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers.Text;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Buffers;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;

namespace Bifrost.Client;

/// <summary>
/// Typed correlation handle representing an external callback token projected onto a named workflow signal edge.
/// </summary>
/// <typeparam name="TPayload">The typed payload expected when resolving this awakeable.</typeparam>
public sealed record Awakeable<TPayload>
{
    /// <summary>Gets the HMAC-authenticated URL-safe awakeable identifier (<c>baw1.&lt;claims&gt;.&lt;sig&gt;</c>).</summary>
    [JsonPropertyName("id")]
    public required string Id { get; init; }

    /// <summary>Gets the target workflow signal name.</summary>
    [JsonPropertyName("signalName")]
    public required string SignalName { get; init; }

    /// <summary>Gets the deterministic correlation and deduplication identifier.</summary>
    [JsonPropertyName("correlationId")]
    public required string CorrelationId { get; init; }
}

/// <summary>Immutable claims bound inside a signed <see cref="Awakeable{TPayload}"/> token.</summary>
public sealed record AwakeableClaims
{
    /// <summary>Gets the owning tenant identifier.</summary>
    [JsonPropertyName("t")]
    public required string Tenant { get; init; }

    /// <summary>Gets the target workflow name.</summary>
    [JsonPropertyName("w")]
    public required string WorkflowName { get; init; }

    /// <summary>Gets the target workflow version.</summary>
    [JsonPropertyName("v")]
    public required int WorkflowVersion { get; init; }

    /// <summary>Gets the workflow run scope.</summary>
    [JsonPropertyName("s")]
    public required string Scope { get; init; }

    /// <summary>Gets the fenced workflow generation under which the awakeable was minted.</summary>
    [JsonPropertyName("g")]
    public required long Generation { get; init; }

    /// <summary>Gets the named workflow signal.</summary>
    [JsonPropertyName("n")]
    public required string SignalName { get; init; }

    /// <summary>Gets the deterministic deduplication correlation identifier.</summary>
    [JsonPropertyName("c")]
    public required string CorrelationId { get; init; }
}

/// <summary>Mints and verifies HMAC-SHA256 authenticated <see cref="Awakeable{TPayload}"/> tokens.</summary>
public sealed class AwakeableTokenCodec
{
    private const string Prefix = "baw1.";
    private readonly byte[] key;

    /// <summary>Initializes a new instance of the <see cref="AwakeableTokenCodec"/> class.</summary>
    /// <param name="signingKey">A 32+-byte HMAC-SHA256 signing key.</param>
    public AwakeableTokenCodec(ReadOnlyMemory<byte> signingKey)
    {
        if (signingKey.Length < 32)
        {
            throw new ArgumentOutOfRangeException(nameof(signingKey), "Signing key must be at least 32 bytes.");
        }

        this.key = signingKey.ToArray();
    }

    /// <summary>Derives a deterministic correlation ID from <paramref name="effectScope"/> and <paramref name="signalName"/>.</summary>
    /// <param name="effectScope">The invariant visit effect scope.</param>
    /// <param name="signalName">The named workflow signal.</param>
    /// <returns>A 32-character hex correlation identifier.</returns>
    public static string DeriveCorrelationId(string effectScope, string signalName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(effectScope);
        ArgumentException.ThrowIfNullOrWhiteSpace(signalName);
        Span<byte> digest = stackalloc byte[32];
        Utf8Sha256.WriteDigest($"awakeable\0{effectScope}\0{signalName}", digest);
        return Convert.ToHexStringLower(digest[..16]);
    }

    /// <summary>Mints a URL-safe HMAC-SHA256 authenticated awakeable identifier for <paramref name="claims"/>.</summary>
    /// <param name="claims">The claims to bind.</param>
    /// <returns>The signed awakeable token string.</returns>
    public string Mint(AwakeableClaims claims)
    {
        ArgumentNullException.ThrowIfNull(claims);
        byte[] jsonBytes = JsonSerializer.SerializeToUtf8Bytes(claims, ClientServerWireJsonContext.Default.AwakeableClaims);
        string encodedClaims = Base64Url.EncodeToString(jsonBytes);
        byte[] mac = HMACSHA256.HashData(this.key, Encoding.ASCII.GetBytes(encodedClaims));
        string encodedSig = Base64Url.EncodeToString(mac);
        return string.Concat(Prefix, encodedClaims, ".", encodedSig);
    }

    /// <summary>Verifies the HMAC-SHA256 signature on <paramref name="awakeableId"/> and decodes its claims.</summary>
    /// <param name="awakeableId">The candidate awakeable token.</param>
    /// <param name="claims">The decoded claims when valid.</param>
    /// <returns><see langword="true"/> if the token signature is authentic and well-formed.</returns>
    public bool TryValidate(string? awakeableId, out AwakeableClaims? claims)
    {
        claims = null;
        if (string.IsNullOrWhiteSpace(awakeableId) || !awakeableId.StartsWith(Prefix, StringComparison.Ordinal))
        {
            return false;
        }

        ReadOnlySpan<char> body = awakeableId.AsSpan(Prefix.Length);
        int dot = body.IndexOf('.');
        if (dot <= 0 || dot >= body.Length - 1)
        {
            return false;
        }

        ReadOnlySpan<char> payloadPart = body[..dot];
        ReadOnlySpan<char> sigPart = body[(dot + 1)..];

        byte[] providedSig;
        byte[] payloadBytes;
        try
        {
            providedSig = Base64Url.DecodeFromChars(sigPart);
            payloadBytes = Base64Url.DecodeFromChars(payloadPart);
        }
        catch (FormatException)
        {
            return false;
        }

        byte[] expectedMac = HMACSHA256.HashData(this.key, Encoding.ASCII.GetBytes(payloadPart.ToString()));
        if (!CryptographicOperations.FixedTimeEquals(expectedMac, providedSig))
        {
            return false;
        }

        try
        {
            claims = JsonSerializer.Deserialize(payloadBytes, ClientServerWireJsonContext.Default.AwakeableClaims);
            return claims is not null;
        }
        catch (JsonException)
        {
            return false;
        }
    }
}

/// <summary>Client request payload for <see cref="BifrostClient.SignalWithStartWorkflowAsync"/>.</summary>
public sealed record ClientSignalWithStartRequest
{
    /// <summary>Gets the workflow name.</summary>
    [JsonPropertyName("workflowName")]
    public required string WorkflowName { get; init; }

    /// <summary>Gets the workflow version.</summary>
    [JsonPropertyName("workflowVersion")]
    public int WorkflowVersion { get; init; } = 1;

    /// <summary>Gets the workflow run scope.</summary>
    [JsonPropertyName("scope")]
    public required string Scope { get; init; }

    /// <summary>Gets the initial <c>U-7</c> state envelope used when the run does not yet exist.</summary>
    [JsonPropertyName("initialState")]
    public required StateEnvelopeV1 InitialState { get; init; }

    /// <summary>Gets the signal name to deliver or buffer.</summary>
    [JsonPropertyName("signalName")]
    public required string SignalName { get; init; }

    /// <summary>Gets the signal deduplication key.</summary>
    [JsonPropertyName("signalDeduplicationId")]
    public required string SignalDeduplicationId { get; init; }

    /// <summary>Gets the signal payload.</summary>
    [JsonPropertyName("signalPayload")]
    public object? SignalPayload { get; init; }

    /// <summary>Gets an optional target deployment identifier when starting a new run.</summary>
    [JsonPropertyName("deploymentId")]
    public string? DeploymentId { get; init; }
}

/// <summary>Client request payload for <see cref="BifrostClient.PauseWorkflowAsync"/>.</summary>
public sealed record ClientWorkflowPauseRequest
{
    /// <summary>Gets an optional expected generation fence.</summary>
    [JsonPropertyName("expectedGeneration")]
    public long? ExpectedGeneration { get; init; }

    /// <summary>Gets the operator reason recorded in the audit trail.</summary>
    [JsonPropertyName("reason")]
    public string? Reason { get; init; }

    /// <summary>Gets the operator actor identity.</summary>
    [JsonPropertyName("actor")]
    public string? Actor { get; init; }
}

/// <summary>Client request payload for <see cref="BifrostClient.ResumeWorkflowAsync"/>.</summary>
public sealed record ClientWorkflowResumeRequest
{
    /// <summary>Gets an optional expected generation fence.</summary>
    [JsonPropertyName("expectedGeneration")]
    public long? ExpectedGeneration { get; init; }

    /// <summary>Gets an optional target deployment identifier to migrate and upcast onto.</summary>
    [JsonPropertyName("targetDeploymentId")]
    public string? TargetDeploymentId { get; init; }

    /// <summary>Gets the operator reason recorded in the audit trail.</summary>
    [JsonPropertyName("reason")]
    public string? Reason { get; init; }

    /// <summary>Gets the operator actor identity.</summary>
    [JsonPropertyName("actor")]
    public string? Actor { get; init; }
}

/// <summary>Client request payload for <see cref="BifrostClient.RestartWorkflowAsync"/>.</summary>
public sealed record ClientWorkflowRestartRequest
{
    /// <summary>Gets the historical workflow node key whose <c>U-7</c> pre-step snapshot should be restored.</summary>
    [JsonPropertyName("fromNode")]
    public required string FromNode { get; init; }

    /// <summary>Gets a value indicating whether sub-step memos recorded at <see cref="FromNode"/> should be cleared (defaults to <see langword="false"/>).</summary>
    [JsonPropertyName("clearMemos")]
    public bool ClearMemos { get; init; }

    /// <summary>Gets an optional expected generation fence.</summary>
    [JsonPropertyName("expectedGeneration")]
    public long? ExpectedGeneration { get; init; }

    /// <summary>Gets an optional target deployment identifier to migrate and upcast onto.</summary>
    [JsonPropertyName("targetDeploymentId")]
    public string? TargetDeploymentId { get; init; }

    /// <summary>Gets the operator reason recorded in the audit trail.</summary>
    [JsonPropertyName("reason")]
    public string? Reason { get; init; }

    /// <summary>Gets the operator actor identity.</summary>
    [JsonPropertyName("actor")]
    public string? Actor { get; init; }
}

/// <summary>Committed <c>Bifrost.Server</c> workflow snapshot returned by operator and awakeable client verbs.</summary>
public sealed record ClientWorkflowSnapshot
{
    /// <summary>Gets the durable run identifier.</summary>
    [JsonPropertyName("runId")]
    public required Guid RunId { get; init; }

    /// <summary>Gets the owning tenant identifier.</summary>
    [JsonPropertyName("tenant")]
    public required string Tenant { get; init; }

    /// <summary>Gets the workflow name.</summary>
    [JsonPropertyName("workflowName")]
    public required string WorkflowName { get; init; }

    /// <summary>Gets the workflow version.</summary>
    [JsonPropertyName("workflowVersion")]
    public required int WorkflowVersion { get; init; }

    /// <summary>Gets the workflow run scope.</summary>
    [JsonPropertyName("scope")]
    public required string Scope { get; init; }

    /// <summary>Gets the pinned deployment identifier.</summary>
    [JsonPropertyName("deploymentId")]
    public required string DeploymentId { get; init; }

    /// <summary>Gets the 64-hex service graph digest.</summary>
    [JsonPropertyName("graphDigest")]
    public required string GraphDigest { get; init; }

    /// <summary>Gets the current fenced generation.</summary>
    [JsonPropertyName("generation")]
    public required long Generation { get; init; }

    /// <summary>Gets the current monotonic cursor revision.</summary>
    [JsonPropertyName("revision")]
    public required int Revision { get; init; }

    /// <summary>Gets the lifecycle status string.</summary>
    [JsonPropertyName("status")]
    public required string Status { get; init; }

    /// <summary>Gets the current workflow node key, or <see langword="null"/> when terminal.</summary>
    [JsonPropertyName("currentNode")]
    public string? CurrentNode { get; init; }

    /// <summary>Gets the latest committed <c>U-7</c> state envelope.</summary>
    [JsonPropertyName("state")]
    public required StateEnvelopeV1 State { get; init; }
}

/// <summary>Client request payload for <see cref="BifrostClient.SignalWorkflowAsync"/>.</summary>
public sealed record ClientWorkflowSignalRequest
{
    /// <summary>Gets the signal name declared on the workflow graph.</summary>
    [JsonPropertyName("signalName")]
    public required string SignalName { get; init; }

    /// <summary>Gets the idempotency key deduplicating repeated signal deliveries.</summary>
    [JsonPropertyName("deduplicationId")]
    public required string DeduplicationId { get; init; }

    /// <summary>Gets the signal JSON payload.</summary>
    [JsonPropertyName("payload")]
    public object? Payload { get; init; }
}

public sealed partial class BifrostClient
{
    private string serverApiPrefix = "bifrost/v1";

    /// <summary>
    /// Gets or sets the relative API route prefix used for <c>Bifrost.Server</c> workflow and awakeable operations
    /// (defaults to <c>bifrost/v1</c>, preserving any mount path configured on <see cref="HttpClient.BaseAddress"/>).
    /// </summary>
    public string ServerApiPrefix
    {
        get => this.serverApiPrefix;
        set
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(value);
            this.serverApiPrefix = value.Trim('/');
        }
    }

    /// <summary>Atomically starts or signals a workflow run on <c>Bifrost.Server</c> (<c>POST {prefix}/workflows:signal-with-start</c>).</summary>
    /// <param name="request">The atomic signal-with-start request.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The committed workflow snapshot.</returns>
    public Task<ClientWorkflowSnapshot> SignalWithStartWorkflowAsync(
        ClientSignalWithStartRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return this.PostServerWorkflowVerbAsync(this.BuildServerPath("workflows:signal-with-start"), request, cancellationToken);
    }

    /// <summary>Delivers or FIFO-buffers a signal on an existing workflow run (<c>POST {prefix}/workflows:signal</c>).</summary>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="workflowVersion">The workflow version.</param>
    /// <param name="scope">The workflow run scope.</param>
    /// <param name="request">The signal name, deduplication key, and payload.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The updated workflow snapshot.</returns>
    public Task<ClientWorkflowSnapshot> SignalWorkflowAsync(
        string workflowName,
        int workflowVersion,
        string scope,
        ClientWorkflowSignalRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(workflowName);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.SignalName);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.DeduplicationId);
        return this.PostServerWorkflowVerbAsync(
            this.BuildServerPath("workflows:signal"),
            new SignalVerbWireBody(workflowName, workflowVersion, scope, request.SignalName, request.DeduplicationId, request.Payload),
            cancellationToken);
    }

    /// <summary>Queries the latest committed state snapshot of a workflow run (<c>GET {prefix}/workflows/{workflowName}/{workflowVersion}:query?scope=...</c>).</summary>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="workflowVersion">The workflow version.</param>
    /// <param name="scope">The workflow run scope.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The workflow snapshot, or <see langword="null"/> when not found.</returns>
    public Task<ClientWorkflowSnapshot?> QueryWorkflowAsync(
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(workflowName);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        string path = this.BuildServerPath(
            $"workflows/{Uri.EscapeDataString(workflowName)}/{workflowVersion}:query?scope={Uri.EscapeDataString(scope)}");
        return this.GetServerWorkflowSnapshotAsync(path, cancellationToken);
    }

    /// <summary>Durably attaches to a workflow run until it settles (<c>GET {prefix}/workflows/{workflowName}/{workflowVersion}:attach?scope=...</c>).</summary>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="workflowVersion">The workflow version.</param>
    /// <param name="scope">The workflow run scope.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The settled workflow snapshot, or <see langword="null"/> when not found.</returns>
    public Task<ClientWorkflowSnapshot?> AttachWorkflowAsync(
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(workflowName);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        string path = this.BuildServerPath(
            $"workflows/{Uri.EscapeDataString(workflowName)}/{workflowVersion}:attach?scope={Uri.EscapeDataString(scope)}");
        return this.GetServerWorkflowSnapshotAsync(path, cancellationToken);
    }

    /// <summary>Resolves an external <see cref="Awakeable{TPayload}"/> token with <paramref name="payload"/> (<c>POST {prefix}/awakeables:resolve</c>).</summary>
    /// <typeparam name="TPayload">The typed resolution payload.</typeparam>
    /// <param name="awakeableId">The HMAC-signed awakeable identifier.</param>
    /// <param name="payload">The resolution payload.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The updated workflow snapshot.</returns>
    public Task<ClientWorkflowSnapshot> ResolveAwakeableAsync<TPayload>(
        string awakeableId,
        TPayload payload,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(awakeableId);
        JsonElement payloadElement = JsonSerializer.SerializeToElement(payload, ServerWireDefaults.Options);
        return this.PostServerWorkflowVerbAsync(
            this.BuildServerPath("awakeables:resolve"),
            new AwakeableResolveWireBody(awakeableId, payloadElement),
            cancellationToken);
    }

    /// <summary>Rejects an external <see cref="Awakeable{TPayload}"/> token (<c>POST {prefix}/awakeables:reject</c>).</summary>
    /// <param name="awakeableId">The HMAC-signed awakeable identifier.</param>
    /// <param name="errorCode">The machine-readable rejection error code.</param>
    /// <param name="reason">The diagnostic rejection reason.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The updated workflow snapshot.</returns>
    public Task<ClientWorkflowSnapshot> RejectAwakeableAsync(
        string awakeableId,
        string errorCode,
        string reason,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(awakeableId);
        ArgumentException.ThrowIfNullOrWhiteSpace(errorCode);
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);
        return this.PostServerWorkflowVerbAsync(
            this.BuildServerPath("awakeables:reject"),
            new AwakeableRejectWireBody(awakeableId, errorCode, reason),
            cancellationToken);
    }

    /// <summary>Pauses an active workflow run under generation fencing (<c>POST {prefix}/workflows:pause</c>).</summary>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="workflowVersion">The workflow version.</param>
    /// <param name="scope">The workflow run scope.</param>
    /// <param name="request">Optional expected generation and audit details.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The paused workflow snapshot.</returns>
    public Task<ClientWorkflowSnapshot> PauseWorkflowAsync(
        string workflowName,
        int workflowVersion,
        string scope,
        ClientWorkflowPauseRequest? request = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(workflowName);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        var effective = request ?? new ClientWorkflowPauseRequest();
        return this.PostServerWorkflowVerbAsync(
            this.BuildServerPath("workflows:pause"),
            new PauseVerbWireBody(workflowName, workflowVersion, scope, effective.ExpectedGeneration, effective.Reason, effective.Actor),
            cancellationToken);
    }

    /// <summary>Resumes a paused workflow run, optionally migrating and upcasting onto <c>TargetDeploymentId</c> (<c>POST {prefix}/workflows:resume</c>).</summary>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="workflowVersion">The workflow version.</param>
    /// <param name="scope">The workflow run scope.</param>
    /// <param name="request">Optional target deployment, expected generation, and audit details.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The resumed workflow snapshot.</returns>
    public Task<ClientWorkflowSnapshot> ResumeWorkflowAsync(
        string workflowName,
        int workflowVersion,
        string scope,
        ClientWorkflowResumeRequest? request = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(workflowName);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        var effective = request ?? new ClientWorkflowResumeRequest();
        return this.PostServerWorkflowVerbAsync(
            this.BuildServerPath("workflows:resume"),
            new ResumeVerbWireBody(workflowName, workflowVersion, scope, effective.ExpectedGeneration, effective.TargetDeploymentId, effective.Reason, effective.Actor),
            cancellationToken);
    }

    /// <summary>Restarts a workflow run from a historical node's <c>U-7</c> pre-step snapshot without replaying upstream code (<c>POST {prefix}/workflows:restart</c>).</summary>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="workflowVersion">The workflow version.</param>
    /// <param name="scope">The workflow run scope.</param>
    /// <param name="request">The restart node, memo retention policy, and optional deployment target.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The restarted workflow snapshot.</returns>
    public Task<ClientWorkflowSnapshot> RestartWorkflowAsync(
        string workflowName,
        int workflowVersion,
        string scope,
        ClientWorkflowRestartRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(workflowName);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        ArgumentNullException.ThrowIfNull(request);
        return this.PostServerWorkflowVerbAsync(
            this.BuildServerPath("workflows:restart"),
            new RestartVerbWireBody(workflowName, workflowVersion, scope, request.FromNode, request.ClearMemos, request.ExpectedGeneration, request.TargetDeploymentId, request.Reason, request.Actor),
            cancellationToken);
    }

    /// <summary>
    /// Publishes the exact bytes of a format 4 program for the tenant of the caller (<c>POST {prefix}/programs:publish</c>).
    /// A program is never deleted. The same bytes published again give a receipt with the disposition <c>Duplicate</c>.
    /// </summary>
    /// <param name="request">The format, the digest and the exact text of the program.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The receipt of the publication.</returns>
    /// <exception cref="HttpRequestException">The server refused the request. 403 when the caller has no publication grant or the server has no publication policy.</exception>
    public Task<ProgramPublishReceiptV1> PublishProgramAsync(
        ProgramPublishRequestV1 request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return this.PostServerAsync<ProgramPublishRequestV1, ProgramPublishReceiptV1>(
            this.BuildServerPath("programs:publish"), request, cancellationToken);
    }

    /// <summary>
    /// Makes a published program the active program of its service (<c>POST {prefix}/programs:activate</c>). The
    /// activation changes by compare-and-set on <see cref="ProgramActivateRequestV1.ExpectedActivationId"/>.
    /// </summary>
    /// <param name="request">The service, the program and the activation that must be active now.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The receipt of the activation.</returns>
    /// <exception cref="HttpRequestException">The server refused the request. 409 when another activation changed the service first.</exception>
    public Task<ProgramActivationReceiptV1> ActivateProgramAsync(
        ProgramActivateRequestV1 request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return this.PostServerAsync<ProgramActivateRequestV1, ProgramActivationReceiptV1>(
            this.BuildServerPath("programs:activate"), request, cancellationToken);
    }

    /// <summary>
    /// Retires a published program (<c>POST {prefix}/programs:retire</c>). It accepts no new start, and the runs that
    /// pin it go on.
    /// </summary>
    /// <param name="request">The program to retire.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task that completes when the program is retired.</returns>
    /// <exception cref="HttpRequestException">The server refused the request. 409 when the program is active.</exception>
    public async Task RetireProgramAsync(
        ProgramRetireRequestV1 request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        using var resp = await this.SendServerAsync(this.BuildServerPath("programs:retire"), request, cancellationToken);
        resp.EnsureSuccessStatusCode();
    }

    /// <summary>
    /// Decides a pending approval as the authenticated caller (<c>POST {prefix}/approvals/{approvalId}/decisions</c>).
    /// The actor and the grants come from the credentials of the call. A repeat with the same decision id and outcome
    /// returns the first receipt with the disposition <c>Duplicate</c>.
    /// </summary>
    /// <param name="approvalId">The approval.</param>
    /// <param name="request">The decision id, the outcome and an optional reason.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The receipt of the decision.</returns>
    /// <exception cref="HttpRequestException">The server refused the request. 404 when the tenant has no such approval, 409 when the approval is no longer pending.</exception>
    public Task<ApprovalDecisionReceiptV1> DecideApprovalAsync(
        Guid approvalId,
        ApprovalDecisionRequestV1 request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return this.PostServerAsync<ApprovalDecisionRequestV1, ApprovalDecisionReceiptV1>(
            this.BuildServerPath($"approvals/{approvalId:D}/decisions"), request, cancellationToken);
    }

    private async Task<TResult> PostServerAsync<TBody, TResult>(
        string relativePath,
        TBody body,
        CancellationToken cancellationToken)
        where TResult : class
    {
        using var resp = await this.SendServerAsync(relativePath, body, cancellationToken);
        resp.EnsureSuccessStatusCode();
        await using var stream = await BoundedStreamReader.OpenContentAsync(resp.Content, cancellationToken);
        return await JsonSerializer.DeserializeAsync<TResult>(stream, ServerWireDefaults.Options, cancellationToken)
            ?? throw new HttpRequestException("Server returned an empty response.");
    }

    private async Task<HttpResponseMessage> SendServerAsync<TBody>(
        string relativePath,
        TBody body,
        CancellationToken cancellationToken)
    {
        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(body, ServerWireDefaults.Options);
        using var req = new HttpRequestMessage(HttpMethod.Post, relativePath)
        {
            Version = this.httpClient.DefaultRequestVersion,
            VersionPolicy = this.httpClient.DefaultVersionPolicy,
            Content = new ByteArrayContent(bytes),
        };
        req.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        return await BoundedStreamReader.SendBufferedAsync(this.httpClient, req, cancellationToken);
    }

    private string BuildServerPath(string suffix) =>
        string.IsNullOrEmpty(this.serverApiPrefix) ? suffix : $"{this.serverApiPrefix}/{suffix}";

    private async Task<ClientWorkflowSnapshot?> GetServerWorkflowSnapshotAsync(
        string relativePath,
        CancellationToken cancellationToken)
    {
        using var req = new HttpRequestMessage(HttpMethod.Get, relativePath)
        {
            Version = this.httpClient.DefaultRequestVersion,
            VersionPolicy = this.httpClient.DefaultVersionPolicy,
        };
        using var resp = await BoundedStreamReader.SendBufferedAsync(this.httpClient, req, cancellationToken);
        if (resp.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        resp.EnsureSuccessStatusCode();
        await using var stream = await BoundedStreamReader.OpenContentAsync(resp.Content, cancellationToken);
        return await JsonSerializer.DeserializeAsync(stream, ClientServerWireJsonContext.Default.ClientWorkflowSnapshot, cancellationToken)
            ?? throw new HttpRequestException("Server returned an empty workflow snapshot response.");
    }

    private async Task<ClientWorkflowSnapshot> PostServerWorkflowVerbAsync<TBody>(
        string relativePath,
        TBody body,
        CancellationToken cancellationToken)
    {
        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(body, ServerWireDefaults.Options);
        using var req = new HttpRequestMessage(HttpMethod.Post, relativePath)
        {
            Version = this.httpClient.DefaultRequestVersion,
            VersionPolicy = this.httpClient.DefaultVersionPolicy,
            Content = new ByteArrayContent(bytes),
        };
        req.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        using var resp = await BoundedStreamReader.SendBufferedAsync(this.httpClient, req, cancellationToken);
        resp.EnsureSuccessStatusCode();
        await using var stream = await BoundedStreamReader.OpenContentAsync(resp.Content, cancellationToken);
        return await JsonSerializer.DeserializeAsync(stream, ClientServerWireJsonContext.Default.ClientWorkflowSnapshot, cancellationToken)
            ?? throw new HttpRequestException("Server returned an empty workflow snapshot response.");
    }

    internal static class ServerWireDefaults
    {
        public static readonly JsonSerializerOptions Options = Bifrost.Buffers.BifrostJsonOptions.WithRelaxedEscaping(
            ContractsJson.Options,
            static options =>
            {
                options.WriteIndented = false;
                options.TypeInfoResolverChain.Insert(0, ClientServerWireJsonContext.Default);
                options.TypeInfoResolverChain.Add(new System.Text.Json.Serialization.Metadata.DefaultJsonTypeInfoResolver());
            });
    }
}

internal sealed record SignalVerbWireBody(
    [property: JsonPropertyName("workflowName")] string WorkflowName,
    [property: JsonPropertyName("workflowVersion")] int WorkflowVersion,
    [property: JsonPropertyName("scope")] string Scope,
    [property: JsonPropertyName("signalName")] string SignalName,
    [property: JsonPropertyName("deduplicationId")] string DeduplicationId,
    [property: JsonPropertyName("payload")] object? Payload);

internal sealed record AwakeableResolveWireBody(
    [property: JsonPropertyName("awakeableId")] string AwakeableId,
    [property: JsonPropertyName("payload")] JsonElement Payload);

internal sealed record AwakeableRejectWireBody(
    [property: JsonPropertyName("awakeableId")] string AwakeableId,
    [property: JsonPropertyName("errorCode")] string ErrorCode,
    [property: JsonPropertyName("reason")] string Reason);

internal sealed record PauseVerbWireBody(
    [property: JsonPropertyName("workflowName")] string WorkflowName,
    [property: JsonPropertyName("workflowVersion")] int WorkflowVersion,
    [property: JsonPropertyName("scope")] string Scope,
    [property: JsonPropertyName("expectedGeneration")] long? ExpectedGeneration,
    [property: JsonPropertyName("reason")] string? Reason,
    [property: JsonPropertyName("actor")] string? Actor);

internal sealed record ResumeVerbWireBody(
    [property: JsonPropertyName("workflowName")] string WorkflowName,
    [property: JsonPropertyName("workflowVersion")] int WorkflowVersion,
    [property: JsonPropertyName("scope")] string Scope,
    [property: JsonPropertyName("expectedGeneration")] long? ExpectedGeneration,
    [property: JsonPropertyName("targetDeploymentId")] string? TargetDeploymentId,
    [property: JsonPropertyName("reason")] string? Reason,
    [property: JsonPropertyName("actor")] string? Actor);

internal sealed record RestartVerbWireBody(
    [property: JsonPropertyName("workflowName")] string WorkflowName,
    [property: JsonPropertyName("workflowVersion")] int WorkflowVersion,
    [property: JsonPropertyName("scope")] string Scope,
    [property: JsonPropertyName("fromNode")] string FromNode,
    [property: JsonPropertyName("clearMemos")] bool ClearMemos,
    [property: JsonPropertyName("expectedGeneration")] long? ExpectedGeneration,
    [property: JsonPropertyName("targetDeploymentId")] string? TargetDeploymentId,
    [property: JsonPropertyName("reason")] string? Reason,
    [property: JsonPropertyName("actor")] string? Actor);

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase, DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(AwakeableClaims))]
[JsonSerializable(typeof(ClientSignalWithStartRequest))]
[JsonSerializable(typeof(ClientWorkflowPauseRequest))]
[JsonSerializable(typeof(ClientWorkflowResumeRequest))]
[JsonSerializable(typeof(ClientWorkflowRestartRequest))]
[JsonSerializable(typeof(ClientWorkflowSnapshot))]
[JsonSerializable(typeof(ClientWorkflowSignalRequest))]
[JsonSerializable(typeof(SignalVerbWireBody))]
[JsonSerializable(typeof(AwakeableResolveWireBody))]
[JsonSerializable(typeof(AwakeableRejectWireBody))]
[JsonSerializable(typeof(PauseVerbWireBody))]
[JsonSerializable(typeof(ResumeVerbWireBody))]
[JsonSerializable(typeof(RestartVerbWireBody))]
internal sealed partial class ClientServerWireJsonContext : JsonSerializerContext;
