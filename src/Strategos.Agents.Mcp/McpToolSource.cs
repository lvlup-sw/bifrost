// =============================================================================
// <copyright file="McpToolSource.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Frozen;
using System.Diagnostics;
using System.Text.Json;
using Microsoft.Extensions.AI;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using Strategos.Agents.Abstractions;
using Strategos.Agents.Exceptions;

namespace Strategos.Agents.Mcp;

/// <summary>
/// Default <see cref="IToolSource"/> implementation wrapping the official C# MCP SDK
/// (<c>ModelContextProtocol.Client</c>). Resolves <see cref="AIFunction"/>s from a remote
/// MCP server so Strategos agents can consume external skill providers.
/// </summary>
/// <remarks>
/// <para>
/// The adapter opens the underlying <see cref="McpClient"/> lazily on the first call to
/// <see cref="GetToolsAsync"/> and reuses it for subsequent calls until the adapter is
/// disposed. Any handshake or transport failure surfaces as an
/// <see cref="AgentMcpException"/> (diagnostic AGAG004) with the endpoint redacted of
/// embedded user-info credentials (DR-10).
/// </para>
/// <para>
/// External cancellation (the token supplied by the caller) propagates as
/// <see cref="OperationCanceledException"/>; only domain-level MCP failures are wrapped.
/// </para>
/// </remarks>
public sealed class McpToolSource : IToolSource, IAsyncDisposable
{
    private readonly Func<CancellationToken, IClientTransport> _createTransport;
    private readonly PeerAccess? _access;
    private readonly TimeSpan _timeout;
    private readonly string _redactedEndpoint;

    // Gates lazy client creation against concurrent GetToolsAsync calls and DisposeAsync.
    // Intentionally never disposed (hence the CA2213 suppression): we never touch its
    // AvailableWaitHandle, so the SemaphoreSlim allocates no unmanaged resource that needs
    // releasing. Crucially, NOT disposing it means a GetToolsAsync call that races past the
    // entry guard while DisposeAsync runs still acquires the gate cleanly and then observes
    // the inner ObjectDisposedException guard — rather than an ObjectDisposedException thrown
    // by WaitAsync on a disposed semaphore.
#pragma warning disable CA2213 // Disposable fields should be disposed
    private readonly SemaphoreSlim _lifecycleGate = new(1, 1);
#pragma warning restore CA2213
    private McpClient? _client;
    private bool _disposed;

    private McpToolSource(
        string redactedEndpoint,
        TimeSpan timeout,
        Func<CancellationToken, IClientTransport> createTransport,
        PeerAccess? access)
    {
        _redactedEndpoint = redactedEndpoint;
        _timeout = timeout;
        _createTransport = createTransport;
        _access = access;
    }

    /// <summary>
    /// Creates an adapter that opens an HTTP/streamable connection to the given MCP
    /// endpoint on the first call to <see cref="GetToolsAsync"/>.
    /// </summary>
    /// <param name="endpoint">The absolute HTTP/HTTPS URI of the MCP server. May contain
    /// user-info credentials, which are stripped before being surfaced on
    /// <see cref="AgentMcpException.RedactedEndpoint"/>.</param>
    /// <param name="timeout">Upper bound on the combined handshake + tool-discovery
    /// duration on each <see cref="GetToolsAsync"/> call.</param>
    public static McpToolSource ForHttpEndpoint(Uri endpoint, TimeSpan timeout)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        if (!endpoint.IsAbsoluteUri)
        {
            throw new ArgumentException("Endpoint must be an absolute URI.", nameof(endpoint));
        }

        // Uri.Scheme is normalized to lower-case per RFC 3986, so an ordinal compare
        // against the canonical http/https constants is sufficient. The constants are
        // static readonly (not compile-time const), so they cannot appear in a pattern.
        if (!string.Equals(endpoint.Scheme, Uri.UriSchemeHttp, StringComparison.Ordinal)
            && !string.Equals(endpoint.Scheme, Uri.UriSchemeHttps, StringComparison.Ordinal))
        {
            throw new ArgumentException(
                $"Endpoint scheme must be http or https, but was '{endpoint.Scheme}'.",
                nameof(endpoint));
        }

        if (timeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout), timeout, "Timeout must be positive.");
        }

        var transportEndpoint = StripUserInfo(endpoint);
        return new McpToolSource(
            transportEndpoint.ToString(),
            timeout,
            _ => new HttpClientTransport(new HttpClientTransportOptions { Endpoint = transportEndpoint }),
            access: null);
    }

    /// <summary>Creates a peer tool source bound to one authenticated tenant and actor.</summary>
    /// <param name="peerName">The expected server name from the authenticated peer.</param>
    /// <param name="peerVersion">The expected server version from the authenticated peer.</param>
    /// <param name="timeout">Upper bound on the handshake and each tool request.</param>
    /// <param name="createTransport">Creates the transport authenticated for the supplied scope.</param>
    /// <param name="scope">The authenticated scope for the lifetime of this connection.</param>
    /// <param name="resolveCurrentScope">Reads the caller's current authority from the host.</param>
    /// <param name="approvedTools">Maps each imported tool to its approved schemas and grant.</param>
    /// <returns>A scoped tool source that checks grants at discovery and invocation.</returns>
    public static McpToolSource ForScopedPeer(
        string peerName,
        string peerVersion,
        TimeSpan timeout,
        Func<McpPeerScope, CancellationToken, IClientTransport> createTransport,
        McpPeerScope scope,
        Func<McpPeerScope?> resolveCurrentScope,
        IReadOnlyDictionary<string, McpApprovedTool> approvedTools)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(peerName);
        ArgumentException.ThrowIfNullOrWhiteSpace(peerVersion);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(timeout, TimeSpan.Zero);
        ArgumentNullException.ThrowIfNull(createTransport);
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentNullException.ThrowIfNull(resolveCurrentScope);
        ArgumentNullException.ThrowIfNull(approvedTools);
        var access = new PeerAccess(peerName, peerVersion, scope, resolveCurrentScope,
            approvedTools.ToFrozenDictionary(StringComparer.Ordinal));
        foreach (var (tool, contract) in access.ApprovedTools)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(tool, nameof(approvedTools));
            ArgumentNullException.ThrowIfNull(contract, nameof(approvedTools));
        }

        return new McpToolSource(peerName, timeout, token => createTransport(scope, token), access);
    }

    /// <inheritdoc/>
    public async Task<IReadOnlyList<AIFunction>> GetToolsAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cts.CancelAfter(_timeout);

        try
        {
            if (_access is not null && !_access.CanDiscover())
            {
                return [];
            }

            var client = await GetOrCreateClientAsync(cts.Token);
            _access?.CheckPeer(client);

            var tools = await client.ListToolsAsync(options: null, cancellationToken: cts.Token);

            var result = new List<AIFunction>(tools.Count);
            if (_access is null)
            {
                result.AddRange(tools);
            }
            else
            {
                foreach (var family in tools.GroupBy(tool => tool.Name, StringComparer.Ordinal))
                {
                    var candidates = family.Take(2).ToArray();
                    if (candidates.Length == 1
                        && _access.ApprovedTools.TryGetValue(family.Key, out var contract)
                        && _access.CanUse(contract)
                        && SchemaMatches(candidates[0], contract))
                    {
                        result.Add(new ScopedPeerTool(candidates[0], client, _access, contract, _timeout));
                    }
                }
            }

            return result;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Caller-driven cancellation propagates unwrapped — only domain failures wrap.
            throw;
        }
        catch (ObjectDisposedException)
        {
            // Disposal raced with this call; surface the lifecycle violation unwrapped
            // rather than masking it as a domain MCP failure.
            throw;
        }
        catch (Exception ex)
        {
            throw new AgentMcpException(
                "MCP tool discovery failed.",
                _redactedEndpoint,
                ex);
        }
    }

    // Serializes lazy client creation against concurrent GetToolsAsync calls and against
    // DisposeAsync. Without this, two concurrent first-callers could each construct an
    // McpClient (leaking one), or a caller could observe _client mid-disposal. The network
    // round-trip (ListToolsAsync) deliberately runs OUTSIDE the gate so tool discovery is
    // not serialized once the client exists.
    private async Task<McpClient> GetOrCreateClientAsync(CancellationToken cancellationToken)
    {
        var existing = _client;
        if (existing is not null)
        {
            return existing;
        }

        await _lifecycleGate.WaitAsync(cancellationToken);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_client is null)
            {
                _client = await McpClient.CreateAsync(
                    _createTransport(cancellationToken),
                    clientOptions: null,
                    loggerFactory: null,
                    cancellationToken: cancellationToken);
            }

            return _client;
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        // Swap out the client under the lifecycle gate so a concurrent GetToolsAsync
        // initializer cannot resurrect _client after we decide to dispose it.
        McpClient? client;
        await _lifecycleGate.WaitAsync(CancellationToken.None);
        try
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            client = _client;
            _client = null;
        }
        finally
        {
            _lifecycleGate.Release();
        }

        if (client is not null)
        {
            try
            {
                await client.DisposeAsync();
            }
            catch (Exception ex)
            {
                // Disposal must never throw to callers; the underlying client may already
                // be in a faulted state from a failed handshake. Surface via Trace so the
                // failure is observable without forcing logger wiring on callers.
                Trace.WriteLine(
                    $"AGAG004 swallowed dispose failure on McpToolSource: {ex.GetType().Name}: {ex.Message}");
            }
        }
    }

    /// <summary>
    /// Returns a copy of the URI with any user-info segment (user[:password]) removed,
    /// preserving scheme, host, port, path, query, and fragment. Used both to surface a
    /// safe endpoint on <see cref="AgentMcpException.RedactedEndpoint"/> and to hand a
    /// credentials-free URI to the underlying MCP transport (transport-level auth is
    /// configured via <c>HttpClientTransportOptions.OAuth</c> / <c>AdditionalHeaders</c>
    /// rather than URI user-info).
    /// </summary>
    private static Uri StripUserInfo(Uri endpoint)
    {
        if (string.IsNullOrEmpty(endpoint.UserInfo))
        {
            return endpoint;
        }

        var builder = new UriBuilder(endpoint)
        {
            UserName = string.Empty,
            Password = string.Empty,
        };
        return builder.Uri;
    }

    private static bool SchemaMatches(AIFunction peerTool, McpApprovedTool contract) =>
        JsonElement.DeepEquals(peerTool.JsonSchema, contract.InputSchema)
        && peerTool.ReturnJsonSchema is { } output
        && JsonElement.DeepEquals(output, contract.OutputSchema);

    private sealed record PeerAccess(
        string Name,
        string Version,
        McpPeerScope ConnectionScope,
        Func<McpPeerScope?> ResolveCurrentScope,
        FrozenDictionary<string, McpApprovedTool> ApprovedTools)
    {
        public bool CanDiscover() => GetCurrentScope() is { } scope
            && ApprovedTools.Values.Any(tool => ConnectionScope.Grants.Contains(tool.RequiredGrant)
                && scope.Grants.Contains(tool.RequiredGrant));

        public bool CanUse(McpApprovedTool tool) =>
            ConnectionScope.Grants.Contains(tool.RequiredGrant)
            && GetCurrentScope() is { } scope
            && scope.Grants.Contains(tool.RequiredGrant);

        public void CheckPeer(McpClient client)
        {
            if (!string.Equals(client.ServerInfo.Name, Name, StringComparison.Ordinal)
                || !string.Equals(client.ServerInfo.Version, Version, StringComparison.Ordinal))
            {
                throw new UnauthorizedAccessException("Tool peer unavailable.");
            }
        }

        private McpPeerScope? GetCurrentScope() =>
            ResolveCurrentScope() is { } scope
            && string.Equals(scope.TenantId, ConnectionScope.TenantId, StringComparison.Ordinal)
            && string.Equals(scope.ActorId, ConnectionScope.ActorId, StringComparison.Ordinal)
                ? scope
                : null;
    }

    private sealed class ScopedPeerTool(
        AIFunction tool, McpClient client, PeerAccess access, McpApprovedTool contract, TimeSpan timeout) : AIFunction
    {
        public override string Name => tool.Name;

        public override string Description => tool.Description;

        public override JsonElement JsonSchema => contract.InputSchema;

        public override JsonElement? ReturnJsonSchema => contract.OutputSchema;

        protected override async ValueTask<object?> InvokeCoreAsync(
            AIFunctionArguments arguments,
            CancellationToken cancellationToken)
        {
            if (!access.CanUse(contract))
            {
                throw new UnauthorizedAccessException("Tool unavailable.");
            }

            var input = JsonSerializer.SerializeToElement(arguments.ToDictionary(
                argument => argument.Key, argument => argument.Value, StringComparer.Ordinal));
            if (!contract.ValidateInput(input))
            {
                throw new ArgumentException("Tool input does not match the approved contract.", nameof(arguments));
            }

            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            deadline.CancelAfter(timeout);

            access.CheckPeer(client);
            var current = await client.ListToolsAsync(options: null, cancellationToken: deadline.Token);
            var matching = current.Where(candidate => string.Equals(candidate.Name, Name, StringComparison.Ordinal))
                .Take(2).ToArray();
            if (matching.Length != 1 || !SchemaMatches(matching[0], contract) || !access.CanUse(contract))
            {
                throw new UnauthorizedAccessException("Tool unavailable.");
            }

            var result = await client.CallToolAsync(new CallToolRequestParams
            {
                Name = Name,
                Arguments = input.EnumerateObject().ToDictionary(
                    argument => argument.Name, argument => argument.Value, StringComparer.Ordinal),
            }, deadline.Token);
            return ReadOutput(result, contract);
        }

        private static JsonElement ReadOutput(CallToolResult result, McpApprovedTool contract)
        {
            if (result.IsError == true || result.StructuredContent is not { ValueKind: JsonValueKind.Object } output)
            {
                throw new InvalidOperationException("Tool output does not match the approved contract.");
            }

            try
            {
                using var document = JsonDocument.Parse(output.GetRawText(),
                    new JsonDocumentOptions { AllowDuplicateProperties = false });
                if (contract.ValidateOutput(document.RootElement))
                {
                    return document.RootElement.Clone();
                }
            }
            catch (JsonException)
            {
                throw new InvalidOperationException("Tool output does not match the approved contract.");
            }

            throw new InvalidOperationException("Tool output does not match the approved contract.");
        }
    }
}
