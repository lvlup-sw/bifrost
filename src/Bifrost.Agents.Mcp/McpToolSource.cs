// =============================================================================
// <copyright file="McpToolSource.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Text.Json;
using Bifrost.Agents.Abstractions;
using Bifrost.Agents.Exceptions;
using Bifrost.Buffers;
using Bifrost.Concurrency;
using Microsoft.Extensions.AI;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;

namespace Bifrost.Agents.Mcp;

/// <summary>
/// Default <see cref="IToolSource"/> implementation wrapping the official C# MCP SDK
/// (<c>ModelContextProtocol.Client</c>). Resolves <see cref="AIFunction"/>s from a remote
/// MCP server so Bifrost agents can consume external skill providers.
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
    private const int LinearDuplicateThreshold = 32;
    private const int StackPropertyNameLimit = 16;

    private static readonly JsonElement EmptyJsonObject = CreateEmptyJsonObject();
    private static readonly FrozenDictionary<string, JsonElement> EmptyCallArguments =
        FrozenDictionary<string, JsonElement>.Empty;

    private readonly Func<CancellationToken, IClientTransport> _createTransport;
    private readonly PeerAccess? _access;
    private readonly TimeSpan _timeout;
    private readonly string _redactedEndpoint;

    // Gates lazy client creation against concurrent GetToolsAsync calls and DisposeAsync.
    // Intentionally never disposed (hence the CA2213 suppression): we never touch its
    // AvailableWaitHandle, so the underlying mutex allocates no unmanaged resource that needs
    // releasing. Crucially, NOT disposing it means a GetToolsAsync call that races past the
    // entry guard while DisposeAsync runs still acquires the gate cleanly and then observes
    // the inner ObjectDisposedException guard — rather than an ObjectDisposedException thrown
    // while acquiring a disposed mutex.
#pragma warning disable CA2213 // Disposable fields should be disposed
    private readonly AsyncMutex _lifecycleGate = new();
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

    // Uri.Scheme is normalized to lower-case per RFC 3986, so an ordinal compare
    // against the canonical http/https constants is sufficient. The constants are
    // static readonly (not compile-time const), so they cannot appear in a pattern.

    /// <summary>
    /// Creates an adapter that opens an HTTP/streamable connection to the given MCP
    /// endpoint on the first call to <see cref="GetToolsAsync"/>. Non-loopback cleartext
    /// <c>http://</c> endpoints are rejected unless <see cref="ForHttpEndpoint(Uri, TimeSpan, bool)"/>
    /// is called with <c>allowInsecureHttp: true</c>.
    /// </summary>
    /// <param name="endpoint">The absolute HTTPS (or loopback HTTP) URI of the MCP server. May contain
    /// user-info credentials, which are stripped before being surfaced on
    /// <see cref="AgentMcpException.RedactedEndpoint"/>.</param>
    /// <param name="timeout">Upper bound on the combined handshake + tool-discovery
    /// duration on each <see cref="GetToolsAsync"/> call.</param>
    public static McpToolSource ForHttpEndpoint(Uri endpoint, TimeSpan timeout) =>
        ForHttpEndpoint(endpoint, timeout, allowInsecureHttp: false);

    /// <summary>
    /// Creates an adapter that opens an HTTP/streamable connection to the given MCP
    /// endpoint on the first call to <see cref="GetToolsAsync"/>.
    /// </summary>
    /// <param name="endpoint">The absolute HTTP/HTTPS URI of the MCP server. May contain
    /// user-info credentials, which are stripped before being surfaced on
    /// <see cref="AgentMcpException.RedactedEndpoint"/>.</param>
    /// <param name="timeout">Upper bound on the combined handshake + tool-discovery
    /// duration on each <see cref="GetToolsAsync"/> call.</param>
    /// <param name="allowInsecureHttp">When <see langword="false"/> (the default), cleartext <c>http://</c>
    /// is permitted only for loopback hosts, and redirects are not followed, so a loopback endpoint cannot
    /// redirect the request to a remote cleartext host.</param>
    public static McpToolSource ForHttpEndpoint(Uri endpoint, TimeSpan timeout, bool allowInsecureHttp)
    {
        var transportEndpoint = ValidateHttpEndpoint(endpoint, timeout, allowInsecureHttp);
        return new McpToolSource(
            transportEndpoint.ToString(),
            timeout,
            _ => new HttpClientTransport(
                new HttpClientTransportOptions { Endpoint = transportEndpoint },
                new HttpClient(new SocketsHttpHandler { AllowAutoRedirect = allowInsecureHttp }),
                loggerFactory: null,
                ownsHttpClient: true),
            access: null);
    }

    /// <summary>
    /// Creates an adapter that connects to the given MCP endpoint through a caller-supplied
    /// <see cref="HttpClient"/>, such as one from <c>IHttpClientFactory</c> whose handlers add a bearer token,
    /// a client certificate or resilience. Non-loopback cleartext <c>http://</c> endpoints are rejected.
    /// </summary>
    /// <param name="endpoint">The absolute HTTPS (or loopback HTTP) URI of the MCP server.</param>
    /// <param name="timeout">Upper bound on the combined handshake + tool-discovery
    /// duration on each <see cref="GetToolsAsync"/> call.</param>
    /// <param name="httpClient">The client that sends every request. The adapter never disposes it.</param>
    public static McpToolSource ForHttpEndpoint(Uri endpoint, TimeSpan timeout, HttpClient httpClient) =>
        ForHttpEndpoint(endpoint, timeout, httpClient, allowInsecureHttp: false);

    /// <summary>
    /// Creates an adapter that connects to the given MCP endpoint through a caller-supplied <see cref="HttpClient"/>.
    /// </summary>
    /// <remarks>
    /// The client's handler decides whether redirects are followed. Turn them off on a client used for a loopback
    /// cleartext endpoint, so the endpoint cannot redirect the request to a remote cleartext host.
    /// </remarks>
    /// <param name="endpoint">The absolute HTTP/HTTPS URI of the MCP server.</param>
    /// <param name="timeout">Upper bound on the combined handshake + tool-discovery
    /// duration on each <see cref="GetToolsAsync"/> call.</param>
    /// <param name="httpClient">The client that sends every request. The adapter never disposes it.</param>
    /// <param name="allowInsecureHttp">When <see langword="false"/>, cleartext <c>http://</c> is permitted only for loopback hosts.</param>
    public static McpToolSource ForHttpEndpoint(Uri endpoint, TimeSpan timeout, HttpClient httpClient, bool allowInsecureHttp)
    {
        ArgumentNullException.ThrowIfNull(httpClient);
        var transportEndpoint = ValidateHttpEndpoint(endpoint, timeout, allowInsecureHttp);
        return new McpToolSource(
            transportEndpoint.ToString(),
            timeout,
            _ => new HttpClientTransport(
                new HttpClientTransportOptions { Endpoint = transportEndpoint },
                httpClient,
                loggerFactory: null,
                ownsHttpClient: false),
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

        var frozenApproved = approvedTools.ToFrozenDictionary(StringComparer.Ordinal);
        foreach (var (tool, contract) in frozenApproved)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(tool, nameof(approvedTools));
            ArgumentNullException.ThrowIfNull(contract, nameof(approvedTools));
        }

        var access = new PeerAccess(peerName, peerVersion, scope, resolveCurrentScope, frozenApproved);
        return new McpToolSource(peerName, timeout, token => createTransport(scope, token), access);
    }

    // Caller-driven cancellation propagates unwrapped — only domain failures wrap.
    //
    // Disposal raced with this call; surface the lifecycle violation unwrapped
    // rather than masking it as a domain MCP failure.

    /// <inheritdoc/>
    public async Task<IReadOnlyList<AIFunction>> GetToolsAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        using var deadline = DeadlineScope.Start(cancellationToken, _timeout);
        try
        {
            if (_access is not null && !_access.CanDiscover())
            {
                return [];
            }

            var client = await GetOrCreateClientAsync(deadline.Token);
            _access?.CheckPeer(client);

            var tools = await client.ListToolsAsync(options: null, cancellationToken: deadline.Token);
            if (tools.Count == 0)
            {
                return [];
            }

            if (_access is null)
            {
                return CopyPassthroughTools(tools);
            }

            return FilterAndWrapScopedTools(tools, client, _access, _timeout);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (ObjectDisposedException)
        {
            throw;
        }
        catch (Exception ex)
        {
            var failure = ex is OperationCanceledException oce && deadline.IsDeadlineExpired
                ? deadline.Translate(oce, $"MCP tool discovery timed out after {_timeout}.")
                : ex;
            throw new AgentMcpException(
                "MCP tool discovery failed.",
                _redactedEndpoint,
                failure);
        }
    }

    private static AIFunction[] CopyPassthroughTools(IList<McpClientTool> tools)
    {
        var passthrough = new AIFunction[tools.Count];
        for (int i = 0; i < tools.Count; i++)
        {
            passthrough[i] = tools[i];
        }

        return passthrough;
    }

    private static List<AIFunction> FilterAndWrapScopedTools(
        IList<McpClientTool> tools,
        McpClient client,
        PeerAccess access,
        TimeSpan timeout)
    {
        if (tools.Count <= LinearDuplicateThreshold)
        {
            return FilterLinearScopedTools(tools, client, access, timeout);
        }

        return FilterCountedScopedTools(tools, client, access, timeout);
    }

    private static List<AIFunction> FilterLinearScopedTools(
        IList<McpClientTool> tools,
        McpClient client,
        PeerAccess access,
        TimeSpan timeout)
    {
        int count = tools.Count;
        var result = new List<AIFunction>(Math.Min(count, access.ApprovedTools.Count));
        for (int i = 0; i < count; i++)
        {
            var candidate = tools[i];
            var name = candidate.Name;
            if (!access.ApprovedTools.TryGetValue(name, out var contract)
                || HasDuplicatePeerToolName(tools, count, i, name)
                || !access.CanUse(contract)
                || !SchemaMatches(candidate, contract))
            {
                continue;
            }

            result.Add(access.GetOrCreateWrapper(candidate, client, contract, timeout));
        }

        return result;
    }

    private static List<AIFunction> FilterCountedScopedTools(
        IList<McpClientTool> tools,
        McpClient client,
        PeerAccess access,
        TimeSpan timeout)
    {
        int count = tools.Count;
        var result = new List<AIFunction>(Math.Min(count, access.ApprovedTools.Count));
        var counts = new Dictionary<string, int>(count, StringComparer.Ordinal);
        for (int i = 0; i < count; i++)
        {
            var name = tools[i].Name;
            if (access.ApprovedTools.ContainsKey(name))
            {
                counts[name] = counts.TryGetValue(name, out int existing) ? existing + 1 : 1;
            }
        }

        for (int i = 0; i < count; i++)
        {
            var candidate = tools[i];
            var name = candidate.Name;
            if (counts.TryGetValue(name, out int occurrences)
                && occurrences == 1
                && access.ApprovedTools.TryGetValue(name, out var contract)
                && access.CanUse(contract)
                && SchemaMatches(candidate, contract))
            {
                result.Add(access.GetOrCreateWrapper(candidate, client, contract, timeout));
            }
        }

        return result;
    }

    private static bool HasDuplicatePeerToolName(IList<McpClientTool> tools, int count, int selfIndex, string name)
    {
        for (int j = 0; j < count; j++)
        {
            if (j != selfIndex && string.Equals(tools[j].Name, name, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    // Serializes lazy client creation against concurrent GetToolsAsync calls and against
    // DisposeAsync. Without this, two concurrent first-callers could each construct an
    // McpClient (leaking one), or a caller could observe _client mid-disposal. The network
    // round-trip (ListToolsAsync) deliberately runs OUTSIDE the gate so tool discovery is
    // not serialized once the client exists.
    private async Task<McpClient> GetOrCreateClientAsync(CancellationToken cancellationToken)
    {
        var existing = Volatile.Read(ref _client);
        if (existing is not null)
        {
            return existing;
        }

        using var gateLease = await _lifecycleGate.AcquireAsync(cancellationToken);
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_client is null)
        {
            var created = await McpClient.CreateAsync(
                _createTransport(cancellationToken),
                clientOptions: null,
                loggerFactory: null,
                cancellationToken: cancellationToken);
            Volatile.Write(ref _client, created);
        }

        return _client;
    }

    // Swap out the client under the lifecycle gate so a concurrent GetToolsAsync
    // initializer cannot resurrect _client after we decide to dispose it.
    //
    // Disposal must never throw to callers; the underlying client may already
    // be in a faulted state from a failed handshake. Surface via Trace so the
    // failure is observable without forcing logger wiring on callers.

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        McpClient? client;
        using (await _lifecycleGate.AcquireAsync(CancellationToken.None))
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            client = _client;
            _client = null;
        }

        if (client is not null)
        {
            try
            {
                await client.DisposeAsync();
            }
            catch (Exception ex)
            {
                Trace.WriteLine(
                    $"AGAG004 swallowed dispose failure on McpToolSource: {ex.GetType().Name}: {ex.Message}");
            }
        }
    }

    /// <summary>
    /// Returns a copy of the URI with any user-info segment (user[:password]) removed,
    /// preserving scheme, host, port, path, query, and fragment.
    /// </summary>
    private static Uri ValidateHttpEndpoint(Uri endpoint, TimeSpan timeout, bool allowInsecureHttp)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        if (!endpoint.IsAbsoluteUri)
        {
            throw new ArgumentException("Endpoint must be an absolute URI.", nameof(endpoint));
        }

        if (!string.Equals(endpoint.Scheme, Uri.UriSchemeHttp, StringComparison.Ordinal)
            && !string.Equals(endpoint.Scheme, Uri.UriSchemeHttps, StringComparison.Ordinal))
        {
            throw new ArgumentException(
                $"Endpoint scheme must be http or https, but was '{endpoint.Scheme}'.",
                nameof(endpoint));
        }

        if (string.Equals(endpoint.Scheme, Uri.UriSchemeHttp, StringComparison.Ordinal)
            && !endpoint.IsLoopback
            && !allowInsecureHttp)
        {
            throw new ArgumentException(
                "Remote cleartext http:// MCP endpoints are rejected by default. Use https:// or pass allowInsecureHttp: true.",
                nameof(endpoint));
        }

        if (timeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout), timeout, "Timeout must be positive.");
        }

        return StripUserInfo(endpoint);
    }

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

    private static JsonElement CreateEmptyJsonObject() => DetachedJson.ParseElement("{}"u8);

    private sealed class PeerAccess
    {
        private readonly string _name;
        private readonly string _version;
        private readonly McpPeerScope _connectionScope;
        private readonly Func<McpPeerScope?> _resolveCurrentScope;
        private readonly string[] _connectionAllowedGrants;
        private readonly ConcurrentDictionary<string, ScopedPeerTool> _wrapperCache = new(StringComparer.Ordinal);

        public PeerAccess(
            string name,
            string version,
            McpPeerScope connectionScope,
            Func<McpPeerScope?> resolveCurrentScope,
            FrozenDictionary<string, McpApprovedTool> approvedTools)
        {
            _name = name;
            _version = version;
            _connectionScope = connectionScope;
            _resolveCurrentScope = resolveCurrentScope;
            ApprovedTools = approvedTools;

            var eligibleGrants = new HashSet<string>(StringComparer.Ordinal);
            foreach (var tool in approvedTools.Values)
            {
                if (connectionScope.FrozenGrants.Contains(tool.RequiredGrant))
                {
                    eligibleGrants.Add(tool.RequiredGrant);
                }
            }

            _connectionAllowedGrants = eligibleGrants.Count == 0 ? [] : [.. eligibleGrants];
        }

        public FrozenDictionary<string, McpApprovedTool> ApprovedTools { get; }

        public bool CanDiscover()
        {
            if (_connectionAllowedGrants.Length == 0 || GetCurrentScope() is not { } scope)
            {
                return false;
            }

            var currentGrants = scope.FrozenGrants;
            for (int i = 0; i < _connectionAllowedGrants.Length; i++)
            {
                if (currentGrants.Contains(_connectionAllowedGrants[i]))
                {
                    return true;
                }
            }

            return false;
        }

        public bool CanUse(McpApprovedTool tool) =>
            _connectionScope.FrozenGrants.Contains(tool.RequiredGrant)
            && GetCurrentScope() is { } scope
            && scope.FrozenGrants.Contains(tool.RequiredGrant);

        public void CheckPeer(McpClient client)
        {
            if (client.ServerInfo is not { } serverInfo
                || !string.Equals(serverInfo.Name, _name, StringComparison.Ordinal)
                || !string.Equals(serverInfo.Version, _version, StringComparison.Ordinal))
            {
                throw new UnauthorizedAccessException("Tool peer unavailable.");
            }
        }

        public ScopedPeerTool GetOrCreateWrapper(
            McpClientTool peerTool,
            McpClient client,
            McpApprovedTool contract,
            TimeSpan timeout)
        {
            var name = peerTool.Name;
            var description = peerTool.Description;
            lock (_wrapperCache)
            {
                if (_wrapperCache.TryGetValue(name, out var cached)
                    && ReferenceEquals(cached.Client, client)
                    && string.Equals(cached.Description, description, StringComparison.Ordinal))
                {
                    return cached;
                }

                var created = new ScopedPeerTool(name, description, client, this, contract, timeout);
                _wrapperCache[name] = created;
                return created;
            }
        }

        private McpPeerScope? GetCurrentScope() =>
            _resolveCurrentScope() is { } scope
            && string.Equals(scope.TenantId, _connectionScope.TenantId, StringComparison.Ordinal)
            && string.Equals(scope.ActorId, _connectionScope.ActorId, StringComparison.Ordinal)
                ? scope
                : null;
    }

    private sealed class ScopedPeerTool(
        string name,
        string description,
        McpClient client,
        PeerAccess access,
        McpApprovedTool contract,
        TimeSpan timeout) : AIFunction
    {
        internal McpClient Client => client;

        public override string Name => name;

        public override string Description => description;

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

            var callArguments = PrepareValidatedCallArguments(arguments, contract);
            using var deadline = DeadlineScope.Start(cancellationToken, timeout);
            try
            {
                return await InvokeScopedToolAsync(callArguments, deadline.Token);
            }
            catch (OperationCanceledException ex) when (deadline.IsDeadlineExpired)
            {
                throw deadline.Translate(ex, $"MCP tool '{name}' timed out after {timeout}.");
            }
        }

        private static IDictionary<string, JsonElement> PrepareValidatedCallArguments(
            AIFunctionArguments arguments,
            McpApprovedTool approvedContract)
        {
            if (arguments.Count == 0)
            {
                if (!approvedContract.ValidateInput(EmptyJsonObject))
                {
                    throw new ArgumentException("Tool input does not match the approved contract.", nameof(arguments));
                }

                return EmptyCallArguments;
            }

            JsonElement input = JsonSerializer.SerializeToElement<IDictionary<string, object?>>(arguments);
            if (!approvedContract.ValidateInput(input))
            {
                throw new ArgumentException("Tool input does not match the approved contract.", nameof(arguments));
            }

            var dict = new Dictionary<string, JsonElement>(arguments.Count, StringComparer.Ordinal);
            foreach (var prop in input.EnumerateObject())
            {
                dict[prop.Name] = prop.Value;
            }

            return dict;
        }

        private static McpClientTool? FindUniquePeerTool(IList<McpClientTool> current, string targetName)
        {
            McpClientTool? matched = null;
            int matchCount = 0;
            for (int i = 0; i < current.Count; i++)
            {
                var candidate = current[i];
                if (!string.Equals(candidate.Name, targetName, StringComparison.Ordinal))
                {
                    continue;
                }

                matched = candidate;
                if (++matchCount > 1)
                {
                    return null;
                }
            }

            return matchCount == 1 ? matched : null;
        }

        private async ValueTask<JsonElement> InvokeScopedToolAsync(
            IDictionary<string, JsonElement> callArguments,
            CancellationToken scopedToken)
        {
            access.CheckPeer(client);
            var current = await client.ListToolsAsync(options: null, cancellationToken: scopedToken);
            if (FindUniquePeerTool(current, name) is not { } matched
                || !SchemaMatches(matched, contract)
                || !access.CanUse(contract))
            {
                throw new UnauthorizedAccessException("Tool unavailable.");
            }

            var result = await client.CallToolAsync(
                new CallToolRequestParams
                {
                    Name = name,
                    Arguments = callArguments,
                },
                scopedToken);
            return ReadOutput(result, contract);
        }

        private static JsonElement ReadOutput(CallToolResult result, McpApprovedTool contract)
        {
            if (result.IsError == true || result.StructuredContent is not { ValueKind: JsonValueKind.Object } output)
            {
                throw new InvalidOperationException("Tool output does not match the approved contract.");
            }

            ReadOnlySpan<byte> rawUtf8 = JsonMarshal.GetRawUtf8Value(output);
            if (!TryValidateFlatObjectNoDuplicateKeys(rawUtf8))
            {
                ValidateNestedNoDuplicateKeysOrThrow(rawUtf8);
            }

            try
            {
                if (contract.ValidateOutput(output))
                {
                    return output;
                }
            }
            catch (JsonException ex)
            {
                throw new InvalidOperationException("Tool output does not match the approved contract.", ex);
            }

            throw new InvalidOperationException("Tool output does not match the approved contract.");
        }

        private static bool TryValidateFlatObjectNoDuplicateKeys(ReadOnlySpan<byte> rawUtf8)
        {
            Span<(int Offset, int Length)> propertySpans = stackalloc (int Offset, int Length)[StackPropertyNameLimit];
            int propertyCount = 0;
            var reader = new Utf8JsonReader(rawUtf8);

            while (reader.Read())
            {
                if (reader.TokenType == JsonTokenType.StartObject && reader.CurrentDepth > 0)
                {
                    return false;
                }

                if (reader.TokenType != JsonTokenType.PropertyName)
                {
                    continue;
                }

                if (reader.ValueIsEscaped || propertyCount >= StackPropertyNameLimit)
                {
                    return false;
                }

                ReadOnlySpan<byte> candidate = reader.ValueSpan;
                for (int i = 0; i < propertyCount; i++)
                {
                    var seen = propertySpans[i];
                    if (seen.Length == candidate.Length
                        && rawUtf8.Slice(seen.Offset, seen.Length).SequenceEqual(candidate))
                    {
                        throw new InvalidOperationException("Tool output does not match the approved contract.");
                    }
                }

                propertySpans[propertyCount++] = (checked((int)reader.TokenStartIndex + 1), candidate.Length);
            }

            return true;
        }

        private static void ValidateNestedNoDuplicateKeysOrThrow(ReadOnlySpan<byte> rawUtf8)
        {
            try
            {
                using var document = JsonDocument.Parse(
                    rawUtf8.ToArray(),
                    new JsonDocumentOptions { AllowDuplicateProperties = false });
            }
            catch (JsonException)
            {
                throw new InvalidOperationException("Tool output does not match the approved contract.");
            }
        }
    }
}
