// =============================================================================
// <copyright file="FetchHandlerBinding.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Frozen;
using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Workflow;

namespace Bifrost.Server;

/// <summary>
/// Pins one private Fetch origin to a tenant, deployment and immutable set of typed jobs.
/// Both discovery and dispatch sign the binding digest as part of the request target.
/// </summary>
public sealed class FetchHandlerBinding
{
    internal const int MaxBytes = 16 * 1024 * 1024;
    private const string Capability = "fetch-step.v1";
    private const string CallbackCapability = "attempt-callbacks.v1";
    private readonly FrozenDictionary<string, HandlerJobContractV1> contracts = FrozenDictionary<string, HandlerJobContractV1>.Empty;
    private readonly IReadOnlyList<HandlerJobContractV1> jobs = [];
    private readonly Uri address = new("about:blank");
    private readonly string tenant = string.Empty;
    private readonly string deploymentName = string.Empty;
    private string? digest;

    /// <summary>Gets the private service origin. It has no path, credentials, query or fragment.</summary>
    /// <exception cref="ArgumentException">The address is not an HTTP or HTTPS origin.</exception>
    public required Uri Address
    {
        get => this.address;
        init
        {
            ArgumentNullException.ThrowIfNull(value);
            if (!value.IsAbsoluteUri || value.Scheme is not ("http" or "https") ||
                value.UserInfo.Length != 0 || value.PathAndQuery != "/" || value.Fragment.Length != 0)
                throw new ArgumentException("A Fetch handler needs an HTTP or HTTPS origin.", nameof(value));
            this.address = value;
        }
    }

    /// <summary>Gets the authorized tenant.</summary>
    public required string Tenant
    {
        get => this.tenant;
        init => this.tenant = Field(value);
    }

    /// <summary>Gets the registered deployment name.</summary>
    public required string DeploymentName
    {
        get => this.deploymentName;
        init => this.deploymentName = Field(value);
    }

    /// <summary>Gets the typed jobs that the handler serves. The binding keeps a copy.</summary>
    /// <exception cref="ArgumentException">There is no job, or a job key repeats.</exception>
    /// <exception cref="DeploymentPreflightException">A job has no versioned key, schema id or SHA-256 digest.</exception>
    public required IReadOnlyList<HandlerJobContractV1> Jobs
    {
        get => this.jobs;
        init
        {
            ArgumentNullException.ThrowIfNull(value);
            if (value.Count == 0) throw new ArgumentException("A Fetch handler needs at least one typed job.", nameof(value));
            this.jobs = Array.AsReadOnly(value.ToArray());
            foreach (var job in this.jobs) CheckJob(job);
            this.contracts = this.jobs.ToDictionary(Key, StringComparer.Ordinal).ToFrozenDictionary(StringComparer.Ordinal);
        }
    }

    /// <summary>Gets a value indicating whether signed memo and effect callbacks are required.</summary>
    public bool Callbacks { get; init; }

    /// <summary>Gets the fingerprint shared with the Fetch listener.</summary>
    public string Digest => this.digest ??= Fingerprint(this.Tenant, this.DeploymentName, this.Callbacks, this.Jobs);

    private string[] Capabilities => this.Callbacks
        ? ["portable-jobs.v1", Capability, CallbackCapability]
        : ["portable-jobs.v1", Capability];

    internal string Query => "?binding=" + this.Digest;

    internal bool Matches(Uri address) =>
        address.IsAbsoluteUri && address.GetLeftPart(UriPartial.Authority) == this.Address.GetLeftPart(UriPartial.Authority);

    internal bool Contains(StepExecutionRequest request) =>
        this.contracts.ContainsKey(string.Create(CultureInfo.InvariantCulture, $"{request.Executable.Job.Name}@{request.Executable.Job.Version}"));

    internal void CheckAttempt(StepExecutionRequest request, string jobKey, string? operationPolicy)
    {
        if (request.Address.Tenant != this.Tenant || operationPolicy is not null ||
            !this.contracts.TryGetValue(jobKey, out var job) ||
            job.RequestSchemaId != request.InputSchema || job.ResultSchemaId != request.ResultSchema)
            throw new DeploymentPreflightException("The Fetch binding does not admit this tenant, operation or job contract.");
    }

    internal static void Validate(FetchHandlerBinding? binding, string tenant, Uri origin, HandlerDiscoveryManifestV1 manifest)
    {
        if (binding is null || !binding.Matches(origin))
        {
            if (manifest.Capabilities?.Contains(Capability) == true)
                throw new DeploymentPreflightException("The Fetch origin has no pinned binding.");
            return;
        }

        if (tenant != binding.Tenant || origin != binding.Address ||
            manifest.DeploymentName != binding.DeploymentName || manifest.ProtocolVersion != "1.0" ||
            manifest.ServiceDefinitionsJson is not { Count: 0 } || manifest.Bindings is not { Count: 0 } ||
            manifest.Upcasters is not { Count: 0 } || manifest.WorkflowStarts is { Count: > 0 } ||
            manifest.Capabilities is not { } offered || offered.Count != binding.Capabilities.Length ||
            !binding.Capabilities.All(offered.Contains) || manifest.Jobs.Count != binding.contracts.Count ||
            !binding.contracts.Keys.All(manifest.Jobs.Contains) || manifest.JobContracts is not { } offeredJobs ||
            Fingerprint(tenant, manifest.DeploymentName, binding.Callbacks, offeredJobs) != binding.Digest)
            throw new DeploymentPreflightException("Fetch discovery differs from the pinned tenant, capabilities or typed job contracts.");
    }

    // The transport signs the full query. A resend uses the same reservation even
    // when it carries a new callback capability. A newly granted lease is distinct.
    internal void Bind(HttpRequestMessage request, Guid? leaseId = null)
    {
        var uri = request.RequestUri ?? throw new InvalidOperationException("A signed Fetch request needs a route.");
        var query = leaseId is { } lease
            ? this.Query + "&lease=" + Convert.ToHexStringLower(SHA256.HashData(lease.ToByteArray()))
            : this.Query;
        request.RequestUri = new Uri(this.Address, uri.AbsolutePath + query);
        request.Version = HttpVersion.Version11;
        request.VersionPolicy = HttpVersionPolicy.RequestVersionExact;
    }

    internal async Task<HandlerDiscoveryManifestV1> DiscoverAsync(HttpClient client, JsonSerializerOptions json, CancellationToken token)
    {
        using var request = Http2RelayClient.CreateRequest(HttpMethod.Get, new Uri(this.Address, "/bifrost/v1/discovery"));
        this.Bind(request);
        using var response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, token);
        response.EnsureSuccessStatusCode();
        await response.Content.LoadIntoBufferAsync(MaxBytes, token);
        var manifest = JsonSerializer.Deserialize<HandlerDiscoveryManifestV1>(await response.Content.ReadAsByteArrayAsync(token), json)
            ?? throw new DeploymentPreflightException("Empty Fetch discovery manifest.");
        Validate(this, this.Tenant, this.Address, manifest);
        return manifest;
    }

    private static string Key(HandlerJobContractV1 job) =>
        string.Create(CultureInfo.InvariantCulture, $"{job.JobName}@{job.JobVersion}");

    private static string Field(string value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value);
        return value.Contains('\0', StringComparison.Ordinal)
            ? throw new DeploymentPreflightException("Binding fields cannot contain NUL.")
            : value;
    }

    private static void CheckJob(HandlerJobContractV1 job)
    {
        if (job.JobVersion < 1 || !IsDigest(job.RequestSchemaDigest) || !IsDigest(job.ResultSchemaDigest) ||
            string.IsNullOrWhiteSpace(job.JobName) || string.IsNullOrWhiteSpace(job.RequestSchemaId) || string.IsNullOrWhiteSpace(job.ResultSchemaId))
            throw new DeploymentPreflightException("A Fetch job needs a versioned key, schema ids and two SHA-256 digests.");
        _ = Field(job.JobName);
        _ = Field(job.RequestSchemaId);
        _ = Field(job.ResultSchemaId);

        static bool IsDigest(string value) => value is { Length: 64 } && value.All(char.IsAsciiHexDigitLower);
    }

    private static string Fingerprint(string tenant, string deploymentName, bool callbacks, IReadOnlyList<HandlerJobContractV1> jobs)
    {
        List<string> fields = [Capability, Field(tenant), Field(deploymentName), callbacks ? CallbackCapability : ""];
        foreach (var job in jobs.OrderBy(x => x.JobName, StringComparer.Ordinal).ThenBy(x => x.JobVersion))
        {
            CheckJob(job);
            fields.AddRange([job.JobName, job.JobVersion.ToString(CultureInfo.InvariantCulture), job.RequestSchemaId,
                job.RequestSchemaDigest, job.ResultSchemaId, job.ResultSchemaDigest]);
        }

        return Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(string.Join('\0', fields))));
    }
}
