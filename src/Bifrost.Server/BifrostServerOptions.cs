// =============================================================================
// <copyright file="BifrostServerOptions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Buffers.Text;
using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Buffers;

namespace Bifrost.Server;

/// <summary>
/// Configures <c>LevelUp.Bifrost.Server</c> ingress, remote HTTP/2 handler execution, lease-token signing,
/// and tenant claim resolution.
/// </summary>
public sealed class BifrostServerOptions
{
    /// <summary>Gets or sets a private, signed Fetch binding. Other origins retain HTTP/2.</summary>
    public FetchHandlerBinding? FetchHandler { get; set; }

    private readonly Dictionary<string, int> additionalPools = new(StringComparer.Ordinal);
    private readonly Dictionary<string, int> additionalPoolPerTenantCapacities = new(StringComparer.Ordinal);
    private byte[] leaseSigningKey = [];
    private byte[] handlerTransportSigningKey = [];
    private TimeSpan handlerSignatureReplayWindow = TimeSpan.FromMinutes(5);
    private TimeSpan handlerUnaryTimeout = TimeSpan.FromSeconds(30);
    private int maxInlineStateBytes = 262_144;
    private int maxBindingBatchSize = 128;
    private TimeSpan stepLeaseDuration = TimeSpan.FromSeconds(30);
    private TimeSpan attachPollInterval = TimeSpan.FromMilliseconds(20);
    private TimeSpan stepSessionMaxAge = DefaultStepSessionMaxAge;
    private string defaultPool = "default";
    private int defaultPoolCapacity = 128;
    private int? defaultPoolPerTenantCapacity;
    private string tenantClaimType = "tenant";
    private string tenantHeaderName = "X-Bifrost-Tenant";
    private string cellId = Environment.MachineName;
    private string domainId = "default";
    private byte[] escrowAuthKey = [];
    private TimeSpan r14RelayPollInterval = TimeSpan.FromMilliseconds(250);

    /// <summary>The default of <see cref="StepSessionMaxAge"/>.</summary>
    internal static readonly TimeSpan DefaultStepSessionMaxAge = TimeSpan.FromMinutes(5);

    /// <summary>Initializes a new instance of the <see cref="BifrostServerOptions"/> class.</summary>
    public BifrostServerOptions()
    {
    }

    /// <summary>When set, serve HTTP during startup and require this PostgreSQL system identifier before provisioning or dispatch.</summary>
    /// <remarks>Read it from pg_control_system() on the intended workload cluster. Null preserves synchronous startup.</remarks>
    public string? DeferredStartupSystemIdentifier { get; set; }

    /// <summary>Gets or sets the default handler base URI used when a job or deployment has no specific endpoint override.</summary>
    public Uri? DefaultHandlerBaseUri { get; set; }

    /// <summary>
    /// Gets or sets the 32+-byte HMAC-SHA256 key used to sign scoped step lease tokens and durable awakeable tokens.
    /// Production deployments must configure a persistent key (or set <c>BIFROST_SERVER_SIGNING_KEY</c>).
    /// </summary>
    public ReadOnlyMemory<byte> LeaseSigningKey
    {
        get => this.leaseSigningKey;
        set
        {
            if (value.Length < 32)
            {
                throw new ArgumentOutOfRangeException(nameof(value), "LeaseSigningKey must be at least 32 bytes.");
            }

            this.leaseSigningKey = value.ToArray();
        }
    }

    /// <summary>
    /// Gets or sets a value indicating whether an ephemeral per-process signing key is permitted when
    /// <see cref="LeaseSigningKey"/> and <c>BIFROST_SERVER_SIGNING_KEY</c> are unset. Defaults to <see langword="false"/>.
    /// </summary>
    public bool AllowEphemeralSigningKey { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether the background recovery sweeper runs on this host.
    /// Defaults to <see langword="true"/>; recovery rehearsals can set this to <see langword="false"/> on the primary host
    /// to prevent the live sweeper from finishing a parked run before a restored or promoted host claims it.
    /// </summary>
    internal bool EnableBackgroundRecovery { get; set; } = true;

    /// <summary>Gets or sets the per-request deadline applied to unary HTTP/2 calls (<c>/discovery</c> and <c>/bindings:evaluate</c>).</summary>
    public TimeSpan HandlerUnaryTimeout
    {
        get => this.handlerUnaryTimeout;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value, TimeSpan.Zero, nameof(value));
            this.handlerUnaryTimeout = value;
        }
    }

    /// <summary>Gets or sets the maximum inline UTF-8 state snapshot size in bytes (at most 262,144 bytes in v1).</summary>
    public int MaxInlineStateBytes
    {
        get => this.maxInlineStateBytes;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1, nameof(value));
            ArgumentOutOfRangeException.ThrowIfGreaterThan(value, 262_144, nameof(value));
            this.maxInlineStateBytes = value;
        }
    }

    /// <summary>Gets or sets the maximum number of items coalesced into one <c>bindings:evaluate</c> HTTP/2 request.</summary>
    public int MaxBindingBatchSize
    {
        get => this.maxBindingBatchSize;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1, nameof(value));
            ArgumentOutOfRangeException.ThrowIfGreaterThan(value, 128, nameof(value));
            this.maxBindingBatchSize = value;
        }
    }

    /// <summary>Gets or sets the step lease duration granted to remote HTTP/2 handler attempts.</summary>
    public TimeSpan StepLeaseDuration
    {
        get => this.stepLeaseDuration;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, TimeSpan.FromMilliseconds(200), nameof(value));
            this.stepLeaseDuration = value;
        }
    }

    /// <summary>
    /// Gets or sets the maximum age of a reusable HTTP/2 step session. A run keeps its session from step to step, and a
    /// session goes back to the pool of its endpoint when the run changes deployment or stops. A session that has
    /// reached this age is not used for another step: the server closes it at its next command boundary and opens a new
    /// one, so connections move to new workers over time. The default is 5 minutes, and the minimum is 1 second.
    /// </summary>
    public TimeSpan StepSessionMaxAge
    {
        get => this.stepSessionMaxAge;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, TimeSpan.FromSeconds(1), nameof(value));
            this.stepSessionMaxAge = value;
        }
    }

    /// <summary>Gets or sets the fallback PostgreSQL cursor check cadence for durable <c>attach</c> waiters.</summary>
    public TimeSpan AttachPollInterval
    {
        get => this.attachPollInterval;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, TimeSpan.FromMilliseconds(5), nameof(value));
            this.attachPollInterval = value;
        }
    }

    /// <summary>Gets or sets the default allocator pool name used by server-hosted jobs and workflow steps.</summary>
    public string DefaultPool
    {
        get => this.defaultPool;
        set
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(value);
            this.defaultPool = value;
        }
    }

    /// <summary>
    /// Gets or sets the concurrency capacity provisioned on <see cref="DefaultPool"/> during server initialization. One
    /// server runs up to 128 steps of the pool at the same time.
    /// </summary>
    public int DefaultPoolCapacity
    {
        get => this.defaultPoolCapacity;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1, nameof(value));
            this.defaultPoolCapacity = value;
        }
    }

    /// <summary>
    /// Gets or sets the per-tenant concurrency cap on <see cref="DefaultPool"/>. When <see langword="null"/>, a single
    /// tenant may use up to <see cref="DefaultPoolCapacity"/> concurrent slots. When set, it must be between 1 and
    /// <see cref="DefaultPoolCapacity"/>.
    /// </summary>
    public int? DefaultPoolPerTenantCapacity
    {
        get => this.defaultPoolPerTenantCapacity;
        set
        {
            if (value is { } perTenant)
            {
                ArgumentOutOfRangeException.ThrowIfLessThan(perTenant, 1, nameof(value));
            }

            this.defaultPoolPerTenantCapacity = value;
        }
    }

    /// <summary>
    /// Gets the pools that the server serves in addition to <see cref="DefaultPool"/>, with the capacity of each (DR-12).
    /// Each pool has its own dispatcher, lanes, limits and timed waits. A step of a published program runs in the pool
    /// that the program states for its job when the server serves that pool, and in <see cref="DefaultPool"/> when not.
    /// </summary>
    public IReadOnlyDictionary<string, int> AdditionalPools => this.additionalPools;

    /// <summary>
    /// Serves one more pool with its own capacity (DR-12). The pool gets its own dispatcher, lanes, limits and timed
    /// waits. A step whose next step is in another pool hands its run to that pool in one commit.
    /// </summary>
    /// <param name="pool">The name of the pool. It must not be the name of <see cref="DefaultPool"/>, and it is added once.</param>
    /// <param name="capacity">The number of steps that the pool runs at the same time, at least 1. One server runs up to 128 of them.</param>
    /// <returns>These options.</returns>
    /// <exception cref="ArgumentException">The name is empty or already added.</exception>
    /// <exception cref="ArgumentOutOfRangeException">The capacity is less than 1.</exception>
    public BifrostServerOptions AddPool(string pool, int capacity)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentOutOfRangeException.ThrowIfLessThan(capacity, 1);
        if (!this.additionalPools.TryAdd(pool, capacity))
        {
            throw new ArgumentException($"The pool '{pool}' is already added.", nameof(pool));
        }

        this.additionalPoolPerTenantCapacities[pool] = capacity;
        return this;
    }

    /// <summary>
    /// Serves one more pool configured with <see cref="ServerPoolOptions"/> (including pool-wide and per-tenant
    /// concurrency limits).
    /// </summary>
    /// <param name="pool">The name of the pool. It must not be the name of <see cref="DefaultPool"/>, and it is added once.</param>
    /// <param name="configure">Configures the pool limits.</param>
    /// <returns>These options.</returns>
    /// <exception cref="ArgumentException">The name is empty or already added.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="configure"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException">The configured capacity or per-tenant capacity is out of range.</exception>
    public BifrostServerOptions AddPool(string pool, Action<ServerPoolOptions> configure)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentNullException.ThrowIfNull(configure);
        var poolOptions = new ServerPoolOptions();
        configure(poolOptions);
        int perTenant = poolOptions.ResolvePerTenantCapacity();
        if (!this.additionalPools.TryAdd(pool, poolOptions.Capacity))
        {
            throw new ArgumentException($"The pool '{pool}' is already added.", nameof(pool));
        }

        this.additionalPoolPerTenantCapacities[pool] = perTenant;
        return this;
    }

    internal int ResolveDefaultPoolPerTenantCapacity()
    {
        int resolved = this.defaultPoolPerTenantCapacity ?? this.defaultPoolCapacity;
        if (resolved > this.defaultPoolCapacity)
        {
            throw new ArgumentOutOfRangeException(
                nameof(this.DefaultPoolPerTenantCapacity),
                resolved,
                $"DefaultPoolPerTenantCapacity ({resolved}) cannot exceed DefaultPoolCapacity ({this.defaultPoolCapacity}).");
        }

        return resolved;
    }

    internal int ResolvePoolPerTenantCapacity(string pool) =>
        this.additionalPoolPerTenantCapacities.TryGetValue(pool, out int perTenant)
            ? perTenant
            : this.additionalPools[pool];

    /// <summary>Gets or sets the claim type inspected on authenticated <c>ClaimsPrincipal</c> callers for tenant isolation.</summary>
    public string TenantClaimType
    {
        get => this.tenantClaimType;
        set
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(value);
            this.tenantClaimType = value;
        }
    }

    /// <summary>Gets or sets the fallback HTTP header read in Development or trusted internal gateways when no tenant claim is present.</summary>
    public string TenantHeaderName
    {
        get => this.tenantHeaderName;
        set
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(value);
            this.tenantHeaderName = value;
        }
    }

    /// <summary>
    /// Gets or sets a value indicating whether an unauthenticated caller can select its tenant with the tenant header.
    /// The default is <see langword="false"/>: the tenant comes from the authenticated tenant claim. Turn it on only
    /// for Development or behind a trusted gateway that sets the header.
    /// </summary>
    public bool AllowTenantHeaderFallback { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether ingress, operator, deployment, and inspection requests require an
    /// authenticated <c>ClaimsPrincipal</c> carrying <see cref="TenantClaimType"/>. Defaults to <see langword="true"/>.
    /// </summary>
    public bool RequireAuthenticatedCalls { get; set; } = true;

    /// <summary>Gets or sets an optional ASP.NET Core authorization policy name applied to <c>MapBifrostServer</c> ingress and operator routes.</summary>
    public string? AuthorizationPolicy { get; set; }

    /// <summary>
    /// Gets or sets the ASP.NET Core authorization policy of the program routes: publish, activate and retire
    /// (DR-9). The default is <see langword="null"/>, and then each program route refuses every caller with 403: the
    /// routes fail closed. <see cref="AuthorizationPolicy"/> does not apply to the program routes, so a caller that can
    /// only start runs cannot publish. The policy gets the name of the operation (<c>Publish</c>, <c>Activate</c> or
    /// <c>Retire</c>) as its resource.
    /// </summary>
    public string? ProgramAuthorizationPolicy { get; set; }

    /// <summary>
    /// Gets or sets the ASP.NET Core authorization policy of the approval route (DR-12). When it is
    /// <see langword="null"/>, the route uses <see cref="AuthorizationPolicy"/>. The route always needs an
    /// authenticated caller: the actor and the grants of the decision come from the principal, and the approval
    /// grant of the node is checked against the <c>grant</c> claims.
    /// </summary>
    public string? ApprovalAuthorizationPolicy { get; set; }

    /// <summary>
    /// Gets or sets the ASP.NET Core authorization policy of the operator routes: pause, resume and restart (DR-12).
    /// When it is <see langword="null"/>, the routes use <see cref="AuthorizationPolicy"/>.
    /// </summary>
    public string? OperatorAuthorizationPolicy { get; set; }

    internal bool UsedInsecureDevelopmentDefaults { get; private set; }

    /// <summary>
    /// Enables local Development defaults (<see cref="RequireAuthenticatedCalls"/> = <see langword="false"/>,
    /// <see cref="AllowTenantHeaderFallback"/> = <see langword="true"/>, <see cref="AllowEphemeralSigningKey"/> = <see langword="true"/>)
    /// and populates an ephemeral signing key when none is configured. Throws at startup if used in <c>Production</c>.
    /// </summary>
    /// <returns>This <see cref="BifrostServerOptions"/> instance for chaining.</returns>
    public BifrostServerOptions UseInsecureDevelopmentDefaults()
    {
        this.UsedInsecureDevelopmentDefaults = true;
        this.RequireAuthenticatedCalls = false;
        this.AllowTenantHeaderFallback = true;
        this.AllowEphemeralSigningKey = true;
        if (this.leaseSigningKey.Length < 32)
        {
            this.leaseSigningKey = RandomNumberGenerator.GetBytes(32);
        }

        return this;
    }

    internal ReadOnlyMemory<byte> ResolveOrGenerateEphemeralKey()
    {
        byte[] existing = Volatile.Read(ref this.leaseSigningKey);
        if (existing.Length >= 32)
        {
            return existing;
        }

        byte[] candidate = RandomNumberGenerator.GetBytes(32);
        byte[] prior = Interlocked.CompareExchange(ref this.leaseSigningKey, candidate, existing);
        return prior.Length >= 32 ? prior : Volatile.Read(ref this.leaseSigningKey);
    }

    /// <summary>
    /// Gets or sets an optional 32+-byte HMAC-SHA256 shared secret used to sign outbound <c>Bifrost.Server</c> requests to
    /// Handler SDK workers and verify inbound handler callbacks (<see cref="ReadOnlyMemory{T}.Empty"/> disables HMAC transport signing).
    /// </summary>
    public ReadOnlyMemory<byte> HandlerTransportSigningKey
    {
        get => this.handlerTransportSigningKey;
        set
        {
            if (!value.IsEmpty && value.Length < 32)
            {
                throw new ArgumentOutOfRangeException(nameof(value), "HandlerTransportSigningKey must be empty or at least 32 bytes.");
            }

            this.handlerTransportSigningKey = value.ToArray();
        }
    }

    /// <summary>
    /// Gets or sets the id of <see cref="HandlerTransportSigningKey"/>. Outbound requests send it in
    /// <see cref="Sdk.BifrostHandlerTransportSecurity.KeyIdHeaderName"/>, and an inbound callback that names it is verified
    /// with <see cref="HandlerTransportSigningKey"/>. <see langword="null"/> sends no key id.
    /// </summary>
    public string? HandlerTransportSigningKeyId
    {
        get;
        set
        {
            if (value is not null && !Sdk.BifrostHandlerTransportSecurity.IsValidKeyId(value))
            {
                throw new ArgumentException("A transport key id has 1 to 64 ASCII letters, digits, '.', '_' or '-'.", nameof(value));
            }

            field = value;
        }
    }

    /// <summary>
    /// Gets the other HMAC-SHA256 keys, by key id, that verify inbound handler callbacks during a key rotation. Add the
    /// new key here before a worker signs with it, and remove the old key after no worker signs with it. Each key has at
    /// least 32 bytes.
    /// </summary>
    public IDictionary<string, ReadOnlyMemory<byte>> HandlerTransportVerificationKeys { get; } =
        new Dictionary<string, ReadOnlyMemory<byte>>(StringComparer.Ordinal);

    /// <summary>
    /// Gets the operator allowlist of Handler SDK worker addresses. Each entry is an absolute <c>http</c> or <c>https</c>
    /// origin, for example <c>https://orders-worker:8443</c>. The server refuses a request to an address whose scheme, host
    /// and port match no entry, and it makes no network call for it. Outside the Development environment the list must
    /// not be empty, or the server does not start. In Development an empty list allows every address.
    /// </summary>
    public ISet<string> AllowedHandlerAddresses { get; } = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Gets or sets the one tenant that this server serves. When it is set, the server refuses every request whose
    /// authorized tenant is another tenant. Outside the Development environment a server without mutual TLS must set it,
    /// or the server does not start.
    /// </summary>
    public string? SingleTenant
    {
        get;
        set
        {
            if (value is not null)
            {
                ArgumentException.ThrowIfNullOrWhiteSpace(value);
            }

            field = value;
        }
    }

    /// <summary>
    /// Gets the root certificates that the server trusts for the TLS certificates of Handler SDK workers. When the
    /// collection is not empty, a worker certificate must chain to one of these roots, and the system roots are not used.
    /// </summary>
    public X509Certificate2Collection HandlerTrustedRootCertificates { get; } = [];

    /// <summary>Gets or sets the maximum clock-skew and replay window tolerated for signed handler callbacks.</summary>
    public TimeSpan HandlerSignatureReplayWindow
    {
        get => this.handlerSignatureReplayWindow;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value, TimeSpan.Zero, nameof(value));
            this.handlerSignatureReplayWindow = value;
        }
    }

    /// <summary>Gets or sets an optional X.509 client certificate presented on outbound HTTP/2 calls to Handler SDK workers.</summary>
    public X509Certificate2? HandlerClientCertificate { get; set; }

    /// <summary>Gets or sets a value indicating whether inbound handler callbacks (<c>/memos:write</c>, <c>/effects:*</c>, <c>/awakeables:create</c>) must present a valid mTLS client certificate.</summary>
    public bool RequireHandlerClientCertificate { get; set; }

    /// <summary>Gets the optional case-insensitive SHA-1/SHA-256 certificate thumbprint allowlist for inbound handler mTLS callbacks.</summary>
    public ISet<string> AllowedHandlerCertificateThumbprints { get; } = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

    /// <summary>Gets the optional distinguished-name certificate subject allowlist for inbound handler mTLS callbacks.</summary>
    public ISet<string> AllowedHandlerCertificateSubjects { get; } = new HashSet<string>(StringComparer.Ordinal);

    /// <summary>Gets or sets an optional custom HTTP message handler factory used by server-to-handler HTTP/2 clients (for example, in-memory test servers or custom mTLS certificates).</summary>
    public Func<HttpMessageHandler>? HandlerHttpMessageHandlerFactory { get; set; }

    /// <summary>Gets or sets the cell identifier advertised by this server for bucket ownership fencing and capacity escrow transfers.</summary>
    public string CellId
    {
        get => this.cellId;
        set
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(value);
            this.cellId = value;
        }
    }

    /// <summary>Gets or sets the logical execution domain served by this host for automatic cross-domain workflow routing (defaults to <c>"default"</c>).</summary>
    public string DomainId
    {
        get => this.domainId;
        set
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(value);
            this.domainId = value;
        }
    }

    /// <summary>
    /// Gets or sets the optional 16+-byte HMAC-SHA256 authentication key used to sign and verify cross-cell
    /// capacity escrow transfer certificates. When unset, a deterministic subkey is derived from <see cref="LeaseSigningKey"/>.
    /// </summary>
    public ReadOnlyMemory<byte> EscrowAuthKey
    {
        get => this.escrowAuthKey;
        set
        {
            if (value.Length > 0 && value.Length < 16)
            {
                throw new ArgumentOutOfRangeException(nameof(value), "EscrowAuthKey must be empty or at least 16 bytes.");
            }

            this.escrowAuthKey = value.ToArray();
        }
    }

    /// <summary>Gets the map of remote peer domain names to base URIs used by the default HTTP/2 cross-domain relay.</summary>
    public IDictionary<string, Uri> PeerDomainEndpoints { get; } = new Dictionary<string, Uri>(StringComparer.Ordinal);

    /// <summary>Gets the map of remote peer cell IDs to base URIs used for bucket-epoch redirects and capacity escrow transfers.</summary>
    public IDictionary<string, Uri> PeerCellEndpoints { get; } = new Dictionary<string, Uri>(StringComparer.Ordinal);

    /// <summary>Gets or sets a value indicating whether default R14 background relay services (cross-domain outbox/replies and escrow transfers) run on this host. Defaults to <see langword="true"/>.</summary>
    public bool EnableBackgroundR14Relays { get; set; } = true;

    /// <summary>Gets or sets the poll interval used by default R14 background relay services when peer endpoints are configured.</summary>
    public TimeSpan R14RelayPollInterval
    {
        get => this.r14RelayPollInterval;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value, TimeSpan.Zero, nameof(value));
            this.r14RelayPollInterval = value;
        }
    }

    internal Func<HttpMessageHandler>? R14RelayHttpMessageHandlerFactory { get; set; }

    /// <summary>
    /// Gets a value indicating whether mutual TLS is configured in both directions: the server presents
    /// <see cref="HandlerClientCertificate"/> to workers, and callbacks must present a client certificate.
    /// </summary>
    internal bool UsesMutualTls => this.HandlerClientCertificate is not null && this.RequireHandlerClientCertificate;
}

/// <summary>
/// The operator allowlist of worker addresses, read once from <see cref="BifrostServerOptions.AllowedHandlerAddresses"/>.
/// An unrestricted list allows every address; it exists only in the Development environment with an empty list.
/// </summary>
internal sealed class HandlerAddressAllowlist
{
    private readonly FrozenSet<(string Scheme, string Host, int Port)> origins;

    private HandlerAddressAllowlist(FrozenSet<(string Scheme, string Host, int Port)> origins, bool unrestricted)
    {
        this.origins = origins;
        this.IsUnrestricted = unrestricted;
    }

    /// <summary>Gets a value indicating whether every address is allowed.</summary>
    internal bool IsUnrestricted { get; }

    /// <summary>
    /// Reads the allowlist of <paramref name="options"/>. An empty list is unrestricted only in Development; outside
    /// Development it allows no address. A malformed entry throws <see cref="ArgumentException"/>.
    /// </summary>
    /// <param name="options">The server options.</param>
    /// <param name="isDevelopment">Whether the host runs in the Development environment.</param>
    /// <returns>The allowlist.</returns>
    internal static HandlerAddressAllowlist Create(BifrostServerOptions options, bool isDevelopment)
    {
        var entries = new HashSet<(string Scheme, string Host, int Port)>(OriginComparer.Instance);
        foreach (string entry in options.AllowedHandlerAddresses)
        {
            if (!Uri.TryCreate(entry, UriKind.Absolute, out Uri? uri) ||
                (uri.Scheme != Uri.UriSchemeHttp && uri.Scheme != Uri.UriSchemeHttps) ||
                !string.IsNullOrEmpty(uri.UserInfo) ||
                uri.AbsolutePath != "/" ||
                !string.IsNullOrEmpty(uri.Query) ||
                !string.IsNullOrEmpty(uri.Fragment))
            {
                throw new ArgumentException(
                    $"AllowedHandlerAddresses entry '{entry}' is not an absolute http or https origin such as 'https://worker:8443'.",
                    nameof(options));
            }

            entries.Add((uri.Scheme, uri.Host, uri.Port));
        }

        return new HandlerAddressAllowlist(entries.ToFrozenSet(OriginComparer.Instance), isDevelopment && entries.Count == 0);
    }

    /// <summary>Gets a value indicating whether a request to <paramref name="uri"/> is allowed.</summary>
    /// <param name="uri">The absolute request address.</param>
    /// <returns><see langword="true"/> when the list is unrestricted or an entry has the scheme, host and port of the address.</returns>
    internal bool Allows(Uri? uri) =>
        this.IsUnrestricted ||
        (uri is { IsAbsoluteUri: true } && this.origins.Contains((uri.Scheme, uri.Host, uri.Port)));

    private sealed class OriginComparer : IEqualityComparer<(string Scheme, string Host, int Port)>
    {
        internal static readonly OriginComparer Instance = new();

        public bool Equals((string Scheme, string Host, int Port) x, (string Scheme, string Host, int Port) y) =>
            x.Port == y.Port &&
            string.Equals(x.Scheme, y.Scheme, StringComparison.OrdinalIgnoreCase) &&
            string.Equals(x.Host, y.Host, StringComparison.OrdinalIgnoreCase);

        public int GetHashCode((string Scheme, string Host, int Port) obj) =>
            HashCode.Combine(
                StringComparer.OrdinalIgnoreCase.GetHashCode(obj.Scheme),
                StringComparer.OrdinalIgnoreCase.GetHashCode(obj.Host),
                obj.Port);
    }
}

/// <summary>
/// The outermost handler of every server-to-worker HTTP client. It refuses a request to an address outside the operator
/// allowlist before any inner handler runs, so the refused request opens no connection and sends nothing.
/// </summary>
internal sealed class HandlerAddressGuardHandler(HttpMessageHandler innerHandler, HandlerAddressAllowlist allowlist)
    : DelegatingHandler(innerHandler)
{
    /// <inheritdoc />
    protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
        allowlist.Allows(request.RequestUri)
            ? base.SendAsync(request, cancellationToken)
            : Task.FromException<HttpResponseMessage>(new HandlerAddressRefusedException(request.RequestUri));
}

/// <summary>A request to a worker address that is outside the operator allowlist. The server sent nothing.</summary>
internal sealed class HandlerAddressRefusedException(Uri? address)
    : HttpRequestException(
        $"The worker address '{address?.GetLeftPart(UriPartial.Authority) ?? "(none)"}' is not in BifrostServerOptions.AllowedHandlerAddresses. No request was sent.")
{
}

/// <summary>Resolves the HTTP/2 base URI of the Handler SDK worker serving a deployment or catalog job for a tenant.</summary>
public interface IServerHandlerEndpointResolver
{
    /// <summary>Resolves the base URI for <paramref name="tenant"/> and <paramref name="deploymentId"/> or <paramref name="jobKey"/>.</summary>
    /// <param name="tenant">The owning tenant identifier.</param>
    /// <param name="deploymentId">Optional pinned deployment identifier.</param>
    /// <param name="jobKey">Optional <c>name@version</c> job key.</param>
    /// <returns>The worker base URI.</returns>
    Uri ResolveEndpoint(string tenant, string? deploymentId, string? jobKey = null);
}

internal interface IAsyncServerHandlerEndpointResolver : IServerHandlerEndpointResolver
{
    ValueTask<Uri> ResolveEndpointAsync(
        string tenant,
        string? deploymentId,
        string? jobKey = null,
        CancellationToken cancellationToken = default);
}

/// <summary>Thread-safe registry mapping tenant-scoped deployment identifiers and <c>name@version</c> job keys to Handler SDK HTTP/2 base URIs.</summary>
public sealed class ServerHandlerEndpointRegistry : IServerHandlerEndpointResolver, IAsyncServerHandlerEndpointResolver
{
    private readonly ConcurrentDictionary<(string Tenant, string DeploymentId), Uri> byDeployment = new();
    private readonly ConcurrentDictionary<(string Tenant, string DeploymentId), bool> fusedSessionDeployments = new();
    private readonly ConcurrentDictionary<(string Tenant, string DeploymentId), bool> reusableSessionDeployments = new();
    private readonly ConcurrentDictionary<(string Tenant, string JobKey), Uri> byJob = new();
    private Uri? defaultUri;
    private Func<string, CancellationToken, Task>? tenantSyncCallback;

    /// <summary>Initializes a new instance of the <see cref="ServerHandlerEndpointRegistry"/> class.</summary>
    /// <param name="defaultUri">Optional default handler worker base URI.</param>
    public ServerHandlerEndpointRegistry(Uri? defaultUri = null)
    {
        this.defaultUri = defaultUri;
    }

    /// <summary>Sets or updates the default handler base URI.</summary>
    /// <param name="baseUri">The default worker base URI.</param>
    public void SetDefault(Uri baseUri)
    {
        ArgumentNullException.ThrowIfNull(baseUri);
        this.defaultUri = baseUri;
    }

    /// <summary>Registers <paramref name="baseUri"/> for an immutable <paramref name="deploymentId"/> within <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The owning tenant identifier.</param>
    /// <param name="deploymentId">The deployment identifier.</param>
    /// <param name="baseUri">The worker base URI.</param>
    public void RegisterDeployment(string tenant, string deploymentId, Uri baseUri)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(deploymentId);
        ArgumentNullException.ThrowIfNull(baseUri);
        this.byDeployment[(tenant, deploymentId)] = baseUri;
    }

    /// <summary>Registers <paramref name="baseUri"/> for a <c>name@version</c> job key within <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The owning tenant identifier.</param>
    /// <param name="jobKey">The <c>name@version</c> job identifier.</param>
    /// <param name="baseUri">The worker base URI.</param>
    public void RegisterJob(string tenant, string jobKey, Uri baseUri)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(jobKey);
        ArgumentNullException.ThrowIfNull(baseUri);
        this.byJob[(tenant, jobKey)] = baseUri;
    }

    /// <inheritdoc/>
    public Uri ResolveEndpoint(string tenant, string? deploymentId, string? jobKey = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        if (!string.IsNullOrWhiteSpace(deploymentId) && this.byDeployment.TryGetValue((tenant, deploymentId), out var depUri))
        {
            return depUri;
        }

        if (!string.IsNullOrWhiteSpace(jobKey) && this.byJob.TryGetValue((tenant, jobKey), out var jobUri))
        {
            return jobUri;
        }

        if (this.defaultUri is not null)
        {
            return this.defaultUri;
        }

        throw new InvalidOperationException(
            $"No Handler SDK endpoint is registered for tenant '{tenant}', deployment '{deploymentId ?? "(none)"}', or job '{jobKey ?? "(none)"}'.");
    }

    ValueTask<Uri> IAsyncServerHandlerEndpointResolver.ResolveEndpointAsync(
        string tenant,
        string? deploymentId,
        string? jobKey,
        CancellationToken cancellationToken) =>
        this.ResolveEndpointAsync(tenant, deploymentId, jobKey, cancellationToken);

    internal void SetTenantSyncCallback(Func<string, CancellationToken, Task> callback)
    {
        ArgumentNullException.ThrowIfNull(callback);
        Volatile.Write(ref this.tenantSyncCallback, callback);
    }

    internal void SetDeploymentFusedStepSession(string tenant, string deploymentId, bool supported)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(deploymentId);
        this.fusedSessionDeployments[(tenant, deploymentId)] = supported;
    }

    internal bool SupportsFusedStepSession(string tenant, string? deploymentId) =>
        !string.IsNullOrWhiteSpace(deploymentId) &&
        this.fusedSessionDeployments.TryGetValue((tenant, deploymentId), out bool supported) &&
        supported;

    internal void SetDeploymentReusableStepSession(string tenant, string deploymentId, bool supported)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(deploymentId);
        this.reusableSessionDeployments[(tenant, deploymentId)] = supported;
    }

    internal bool SupportsReusableStepSession(string tenant, string? deploymentId) =>
        !string.IsNullOrWhiteSpace(deploymentId) &&
        this.reusableSessionDeployments.TryGetValue((tenant, deploymentId), out bool supported) &&
        supported;

    internal ValueTask<Uri> ResolveEndpointAsync(
        string tenant,
        string? deploymentId,
        string? jobKey = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        if (!string.IsNullOrWhiteSpace(deploymentId))
        {
            if (this.byDeployment.TryGetValue((tenant, deploymentId), out var depUri))
            {
                return new ValueTask<Uri>(depUri);
            }

            if (Volatile.Read(ref this.tenantSyncCallback) is { } syncDep)
            {
                return this.SyncAndResolveEndpointAsync(syncDep, tenant, deploymentId, jobKey, cancellationToken);
            }
        }
        else
        {
            if (!string.IsNullOrWhiteSpace(jobKey) && this.byJob.TryGetValue((tenant, jobKey), out var jobUri))
            {
                return new ValueTask<Uri>(jobUri);
            }

            if (this.defaultUri is not null)
            {
                return new ValueTask<Uri>(this.defaultUri);
            }

            if (Volatile.Read(ref this.tenantSyncCallback) is { } syncJob)
            {
                return this.SyncAndResolveEndpointAsync(syncJob, tenant, deploymentId, jobKey, cancellationToken);
            }
        }

        return new ValueTask<Uri>(this.ResolveEndpoint(tenant, deploymentId, jobKey));
    }

    private async ValueTask<Uri> SyncAndResolveEndpointAsync(
        Func<string, CancellationToken, Task> sync,
        string tenant,
        string? deploymentId,
        string? jobKey,
        CancellationToken cancellationToken)
    {
        await sync(tenant, cancellationToken);
        return this.ResolveEndpoint(tenant, deploymentId, jobKey);
    }
}

/// <summary>Immutable claims bound inside a signed scoped step lease token.</summary>
public sealed record ScopedLeaseTokenClaims
{
    [JsonInclude]
    [JsonPropertyName("op")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    internal Guid? MeteredLaunch { get; init; }

    [JsonInclude]
    [JsonPropertyName("fetch")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    internal string? FetchAttempt { get; init; }

    /// <summary>Gets the owning tenant identifier.</summary>
    [JsonPropertyName("t")]
    public required string Tenant { get; init; }

    /// <summary>Gets the workflow or standalone scope.</summary>
    [JsonPropertyName("s")]
    public required string Scope { get; init; }

    /// <summary>Gets the authorized effect scope for memo, external-effect, and awakeable operations.</summary>
    [JsonPropertyName("es")]
    public required string EffectScope { get; init; }

    /// <summary>Gets the invocation identifier.</summary>
    [JsonPropertyName("i")]
    public required Guid InvocationId { get; init; }

    /// <summary>Gets the allocator work identifier.</summary>
    [JsonPropertyName("w")]
    public required Guid WorkId { get; init; }

    /// <summary>Gets the active allocator lease identifier.</summary>
    [JsonPropertyName("l")]
    public required Guid LeaseId { get; init; }

    /// <summary>Gets the fenced workflow or job generation.</summary>
    [JsonPropertyName("g")]
    public required long Generation { get; init; }

    /// <summary>Gets the UTC expiration timestamp of the token.</summary>
    [JsonPropertyName("e")]
    public required DateTimeOffset ExpiresAtUtc { get; init; }
}

/// <summary>Mints and verifies HMAC-SHA256 signed lease tokens bound to <see cref="ScopedLeaseTokenClaims"/>.</summary>
public sealed class ServerLeaseTokenCodec
{
    private const string Prefix = "blt1.";
    private readonly byte[] key;

    /// <summary>Initializes a new instance of the <see cref="ServerLeaseTokenCodec"/> class.</summary>
    /// <param name="signingKey">A 32+-byte HMAC-SHA256 signing key.</param>
    public ServerLeaseTokenCodec(ReadOnlyMemory<byte> signingKey)
    {
        if (signingKey.Length < 32)
        {
            throw new ArgumentOutOfRangeException(nameof(signingKey), "Signing key must be at least 32 bytes.");
        }

        this.key = signingKey.ToArray();
    }

    /// <summary>Signs <paramref name="claims"/> into a compact URL-safe token.</summary>
    /// <param name="claims">The lease claims to bind.</param>
    /// <returns>The signed lease token string.</returns>
    public string Mint(ScopedLeaseTokenClaims claims)
    {
        ArgumentNullException.ThrowIfNull(claims);
        return this.Mint(
            claims.Tenant,
            claims.Scope,
            claims.EffectScope,
            claims.InvocationId,
            claims.WorkId,
            claims.LeaseId,
            claims.Generation,
            claims.ExpiresAtUtc, claims.MeteredLaunch, claims.FetchAttempt);
    }

    private static ReadOnlySpan<byte> PrefixUtf8 => "blt1."u8;

    internal int WriteUtf8Token(
        IBufferWriter<byte> destination,
        string tenant,
        string scope,
        string effectScope,
        Guid invocationId,
        Guid workId,
        Guid leaseId,
        long generation,
        DateTimeOffset expiresAtUtc,
        Guid? meteredLaunch = null,
        string? fetchAttempt = null)
    {
        ArgumentNullException.ThrowIfNull(destination);
        using var buffer = new PooledByteBufferWriter(512);
        HttpStepExecutor.WriteLeaseTokenClaimsToBuffer(
            buffer,
            tenant,
            scope,
            effectScope,
            invocationId,
            workId,
            leaseId,
            generation,
            expiresAtUtc,
            meteredLaunch,
            fetchAttempt);
        ReadOnlySpan<byte> payloadBytes = buffer.WrittenSpan;

        Span<byte> mac = stackalloc byte[HMACSHA256.HashSizeInBytes];
        HMACSHA256.HashData(this.key, payloadBytes, mac);

        int payloadEncodedLen = Base64Url.GetEncodedLength(payloadBytes.Length);
        int macEncodedLen = Base64Url.GetEncodedLength(mac.Length);
        int totalLength = PrefixUtf8.Length + payloadEncodedLen + 1 + macEncodedLen;

        Span<byte> target = destination.GetSpan(totalLength);
        PrefixUtf8.CopyTo(target);
        int written = Base64Url.EncodeToUtf8(payloadBytes, target[PrefixUtf8.Length..]);
        int dotIndex = PrefixUtf8.Length + written;
        target[dotIndex] = (byte)'.';
        int macWritten = Base64Url.EncodeToUtf8(mac, target[(dotIndex + 1)..]);
        int finalLength = dotIndex + 1 + macWritten;
        destination.Advance(finalLength);
        return finalLength;
    }

    internal string Mint(
        string tenant,
        string scope,
        string effectScope,
        Guid invocationId,
        Guid workId,
        Guid leaseId,
        long generation,
        DateTimeOffset expiresAtUtc, Guid? meteredLaunch = null, string? fetchAttempt = null)
    {
        using var buffer = new PooledByteBufferWriter(512);
        HttpStepExecutor.WriteLeaseTokenClaimsToBuffer(
            buffer,
            tenant,
            scope,
            effectScope,
            invocationId,
            workId,
            leaseId,
            generation,
            expiresAtUtc, meteredLaunch, fetchAttempt);
        ReadOnlySpan<byte> payloadBytes = buffer.WrittenSpan;

        Span<byte> mac = stackalloc byte[HMACSHA256.HashSizeInBytes];
        HMACSHA256.HashData(this.key, payloadBytes, mac);

        int payloadEncodedLen = Base64Url.GetEncodedLength(payloadBytes.Length);
        int macEncodedLen = Base64Url.GetEncodedLength(mac.Length);
        int totalLength = Prefix.Length + payloadEncodedLen + 1 + macEncodedLen;

        return string.Create(
            totalLength,
            new MintTokenState(payloadBytes, mac),
            static (chars, state) =>
            {
                Prefix.CopyTo(chars);
                int written = Base64Url.EncodeToChars(state.Payload, chars[Prefix.Length..]);
                int dotIndex = Prefix.Length + written;
                chars[dotIndex] = '.';
                _ = Base64Url.EncodeToChars(state.Mac, chars[(dotIndex + 1)..]);
            });
    }

    /// <summary>Verifies <paramref name="token"/> signature and expiration against <paramref name="nowUtc"/>.</summary>
    /// <param name="token">The candidate lease token.</param>
    /// <param name="nowUtc">The current UTC timestamp.</param>
    /// <param name="claims">The verified claims when valid.</param>
    /// <param name="expired">Set to <see langword="true"/> when the signature is valid but <see cref="ScopedLeaseTokenClaims.ExpiresAtUtc"/> has elapsed.</param>
    /// <returns><see langword="true"/> if authentic and unexpired; otherwise <see langword="false"/>.</returns>
    public bool TryValidate(string? token, DateTimeOffset nowUtc, out ScopedLeaseTokenClaims? claims, out bool expired)
    {
        claims = null;
        expired = false;
        if (string.IsNullOrWhiteSpace(token) || !token.StartsWith(Prefix, StringComparison.Ordinal))
        {
            return false;
        }

        ReadOnlySpan<char> body = token.AsSpan(Prefix.Length);
        int dot = body.IndexOf('.');
        if (dot <= 0 || dot == body.Length - 1)
        {
            return false;
        }

        ReadOnlySpan<char> payloadChars = body[..dot];
        ReadOnlySpan<char> sigChars = body[(dot + 1)..];
        int maxSigBytes = Base64Url.GetMaxDecodedLength(sigChars.Length);
        if (maxSigBytes is < HMACSHA256.HashSizeInBytes or > 64)
        {
            return false;
        }

        int maxPayloadBytes = Base64Url.GetMaxDecodedLength(payloadChars.Length);
        Span<byte> scratch = stackalloc byte[Math.Min(maxPayloadBytes, 1024)];
        using var payload = ValueByteBuffer.Acquire(scratch, maxPayloadBytes);
        Span<byte> payloadBuffer = payload.RawSpan[..maxPayloadBytes];
        Span<byte> sigBuffer = stackalloc byte[maxSigBytes];
        if (Base64Url.DecodeFromChars(payloadChars, payloadBuffer, out _, out int payloadWritten) != OperationStatus.Done ||
            Base64Url.DecodeFromChars(sigChars, sigBuffer, out _, out int sigWritten) != OperationStatus.Done)
        {
            return false;
        }

        ReadOnlySpan<byte> payloadBytes = payloadBuffer[..payloadWritten];
        ReadOnlySpan<byte> signatureBytes = sigBuffer[..sigWritten];

        Span<byte> expectedMac = stackalloc byte[HMACSHA256.HashSizeInBytes];
        HMACSHA256.HashData(this.key, payloadBytes, expectedMac);
        if (!CryptographicOperations.FixedTimeEquals(signatureBytes, expectedMac))
        {
            return false;
        }

        ScopedLeaseTokenClaims? parsed;
        try
        {
            parsed = JsonSerializer.Deserialize(payloadBytes, ServerFastStorageJsonContext.Default.ScopedLeaseTokenClaims);
        }
        catch (JsonException)
        {
            return false;
        }

        if (parsed is null ||
            string.IsNullOrWhiteSpace(parsed.Tenant) ||
            string.IsNullOrWhiteSpace(parsed.EffectScope) ||
            parsed.Generation < 1)
        {
            return false;
        }

        if (parsed.ExpiresAtUtc <= nowUtc)
        {
            claims = parsed;
            expired = true;
            return false;
        }

        claims = parsed;
        return true;
    }

    private readonly ref struct MintTokenState(ReadOnlySpan<byte> payload, ReadOnlySpan<byte> mac)
    {
        public ReadOnlySpan<byte> Payload { get; } = payload;

        public ReadOnlySpan<byte> Mac { get; } = mac;
    }
}
