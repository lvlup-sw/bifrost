// =============================================================================
// <copyright file="BifrostHandlerSdkRegistration.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Collections.Concurrent;
using System.Globalization;
using System.IO.Pipelines;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography.X509Certificates;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Bifrost.Server.Sdk;

/// <summary>
/// Configuration options for a stateless <c>LevelUp.Bifrost.Server.Sdk</c> worker host.
/// </summary>
public sealed class BifrostHandlerSdkOptions
{
    private byte[] transportSigningKey = [];
    private TimeSpan signatureReplayWindow = TimeSpan.FromMinutes(5);
    private string serverApiPrefix = "bifrost/v1";
    private string registrationTenant = "default";

    /// <summary>Gets or sets the logical deployment name advertised in <c>GET /bifrost/v1/discovery</c> and startup self-registration.</summary>
    public string DeploymentName { get; set; } = "default";

    /// <summary>Gets or sets the base URI of <c>Bifrost.Server</c> used for fenced unary <c>memos:write</c>, <c>effects:*</c>, and deployment callbacks.</summary>
    public Uri? ServerBaseUri { get; set; }

    /// <summary>Gets or sets the relative API prefix where <c>Bifrost.Server</c> is mounted (defaults to <c>bifrost/v1</c>).</summary>
    public string ServerApiPrefix
    {
        get => this.serverApiPrefix;
        set
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(value);
            string trimmed = value.Trim().Trim('/');
            if (trimmed.Length == 0)
            {
                throw new ArgumentException("ServerApiPrefix must contain at least one path segment.", nameof(value));
            }

            this.serverApiPrefix = trimmed;
        }
    }

    /// <summary>
    /// Gets or sets a value indicating whether <see cref="RemoteAttemptStepMemoizer"/> may emit unacknowledged
    /// <see cref="StepMemoFrameV1"/> frames onto the active NDJSON stream when <see cref="ServerBaseUri"/> is not configured.
    /// Defaults to <see langword="false"/> so <c>StoreIfAbsentAsync</c> requires fenced unary acknowledgement by default.
    /// </summary>
    public bool AllowUnacknowledgedStreamMemos { get; set; }

    /// <summary>
    /// Gets or sets the optional HTTP/2 base URI advertised by this worker when self-registering its deployment
    /// with <c>Bifrost.Server</c> on startup (populated from <c>BIFROST_HANDLER_ADVERTISE_URL</c> when unset).
    /// </summary>
    public Uri? AdvertiseBaseUri { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether the worker automatically posts its deployment registration to
    /// <c>Bifrost.Server</c> on startup when both <see cref="ServerBaseUri"/> and <see cref="AdvertiseBaseUri"/> are configured.
    /// </summary>
    public bool AutoRegisterDeployment { get; set; } = true;

    /// <summary>Gets or sets the tenant partition used for startup deployment self-registration (defaults to <c>default</c>).</summary>
    public string RegistrationTenant
    {
        get => this.registrationTenant;
        set
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(value);
            this.registrationTenant = value.Trim();
        }
    }

    /// <summary>Gets or sets an optional bearer token presented on startup deployment self-registration calls.</summary>
    public string? RegistrationBearerToken { get; set; }

    /// <summary>Gets or sets the automatic NDJSON stream heartbeat interval during active <c>steps:execute</c> calls.</summary>
    public TimeSpan HeartbeatInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Gets or sets an optional custom <see cref="HttpMessageHandler"/> factory for outbound callbacks to <c>Bifrost.Server</c>.</summary>
    public Func<HttpMessageHandler>? ServerHttpMessageHandlerFactory { get; set; }

    /// <summary>
    /// Gets or sets an optional 32+-byte HMAC-SHA256 shared secret used to verify inbound <c>Bifrost.Server</c>
    /// requests and sign outbound handler callbacks (<see cref="ReadOnlyMemory{T}.Empty"/> disables HMAC transport signing).
    /// </summary>
    public ReadOnlyMemory<byte> TransportSigningKey
    {
        get => this.transportSigningKey;
        set
        {
            if (!value.IsEmpty && value.Length < 32)
            {
                throw new ArgumentOutOfRangeException(nameof(value), "TransportSigningKey must be empty or at least 32 bytes.");
            }

            this.transportSigningKey = value.ToArray();
        }
    }

    /// <summary>
    /// Gets or sets the id of <see cref="TransportSigningKey"/>. Outbound callbacks send it in
    /// <see cref="BifrostHandlerTransportSecurity.KeyIdHeaderName"/>, and an inbound request that names it is verified with
    /// <see cref="TransportSigningKey"/>. <see langword="null"/> sends no key id.
    /// </summary>
    public string? TransportSigningKeyId
    {
        get;
        set
        {
            if (value is not null && !BifrostHandlerTransportSecurity.IsValidKeyId(value))
            {
                throw new ArgumentException("A transport key id has 1 to 64 ASCII letters, digits, '.', '_' or '-'.", nameof(value));
            }

            field = value;
        }
    }

    /// <summary>
    /// Gets the other HMAC-SHA256 keys, by key id, that verify inbound requests during a key rotation. Add the new key
    /// here before a peer signs with it, and remove the old key after no peer signs with it. Each key has at least 32 bytes.
    /// </summary>
    public IDictionary<string, ReadOnlyMemory<byte>> TransportVerificationKeys { get; } =
        new Dictionary<string, ReadOnlyMemory<byte>>(StringComparer.Ordinal);

    /// <summary>Gets or sets the maximum clock-skew and replay window tolerated for signed transport requests.</summary>
    public TimeSpan SignatureReplayWindow
    {
        get => this.signatureReplayWindow;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value, TimeSpan.Zero, nameof(value));
            this.signatureReplayWindow = value;
        }
    }

    /// <summary>Gets or sets a value indicating whether inbound requests must present a valid mTLS client certificate.</summary>
    public bool RequireClientCertificate { get; set; }

    /// <summary>Gets the optional case-insensitive SHA-1/SHA-256 certificate thumbprint allowlist for mTLS verification.</summary>
    public ISet<string> AllowedClientCertificateThumbprints { get; } = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

    /// <summary>Gets the optional distinguished-name certificate subject allowlist for mTLS verification.</summary>
    public ISet<string> AllowedClientCertificateSubjects { get; } = new HashSet<string>(StringComparer.Ordinal);

    /// <summary>Gets or sets an optional X.509 client certificate presented on outbound mTLS callbacks to <c>Bifrost.Server</c>.</summary>
    public X509Certificate2? ClientCertificate { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether this worker advertises and accepts duplex fused step execution
    /// sessions (<c>POST /bifrost/v1/steps:session</c>, capability <c>fused-step-session.v1</c>) when inbound
    /// whole-body HMAC transport signing is not enabled. Defaults to <see langword="true"/>.
    /// </summary>
    public bool EnableFusedStepSession { get; set; } = true;
}

/// <summary>Names the pinned activation, re-entry policy and codecs of a metered handler.</summary>
public sealed class MeteredHandlerOptions
{
    /// <summary>Gets the handler re-entry policy.</summary>
    public required string OperationPolicy { get; init; }

    /// <summary>Gets the deployed activation identity.</summary>
    public required string ActivationId { get; init; }

    /// <summary>Gets the input schema identifier.</summary>
    public required string InputSchemaId { get; init; }

    /// <summary>Gets the result schema identifier.</summary>
    public required string ResultSchemaId { get; init; }
}

/// <summary>
/// Registry of job handlers, workflow continuation evaluators, standalone binding evaluators, portable service JSON declarations,
/// <c>B3-lite</c> JSON Pointer hints, and <see cref="IWorkflowStateUpcaster"/> instances served by a Handler SDK worker.
/// </summary>
public sealed class BifrostHandlerRegistry
{
    private static JsonSerializerOptions WireOptions => SdkWireJson.Options;

    private readonly ConcurrentDictionary<(string Name, int Version), RegisteredJobEntry> jobs = new();
    private readonly ConcurrentDictionary<(string Name, int Version), RegisteredWorkflowEntry> workflows = new();
    private readonly ConcurrentDictionary<string, Func<BindingEvaluateItemV1, CancellationToken, ValueTask<BindingEvaluateResultV1>>> bindingEvaluators = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<(string Name, int Version), Func<HandlerAttemptContext, StepContinuationContextV1, JsonElement, CancellationToken, ValueTask<SpeculativeContinuationV1?>>> stepContinuations = new();
    private readonly List<string> serviceDefinitionsJson = [];
    private readonly List<HandlerBindingDescriptorV1> bindingDescriptors = [];
    private readonly List<HandlerWorkflowStartDescriptorV1> workflowStartDescriptors = [];
    private readonly List<HandlerJobContractV1> jobContracts = [];
    private readonly List<IWorkflowStateUpcaster> upcasters = [];

    /// <summary>Registers a typed job handler invoked on <c>POST /bifrost/v1/steps:execute</c>.</summary>
    /// <typeparam name="TInput">The job input payload type.</typeparam>
    /// <typeparam name="TResult">The job result payload type.</typeparam>
    /// <param name="jobName">The catalog job name.</param>
    /// <param name="jobVersion">The catalog job version.</param>
    /// <param name="handler">The async handler delegate.</param>
    /// <param name="inputSchemaId">Optional portable input schema identifier.</param>
    /// <param name="resultSchemaId">Optional portable result schema identifier.</param>
    /// <returns>This registry instance for chaining.</returns>
    public BifrostHandlerRegistry AddJobHandler<TInput, TResult>(
        string jobName,
        int jobVersion,
        Func<HandlerAttemptContext, TInput, CancellationToken, ValueTask<TResult>> handler,
        string inputSchemaId = "bifrost.json",
        string resultSchemaId = "bifrost.json")
        => this.RegisterJob(jobName, jobVersion, handler, inputSchemaId, resultSchemaId, null, null);

    /// <summary>Registers a metered job whose handler may safely re-enter after a quota wait.</summary>
    /// <remarks>Use stable keys for every effect. Only signed metered requests with the same policy may run this handler.</remarks>
    public BifrostHandlerRegistry AddMeteredJobHandler<TInput, TResult>(
        string jobName, int jobVersion, MeteredHandlerOptions options,
        Func<HandlerAttemptContext, TInput, CancellationToken, ValueTask<TResult>> handler)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.OperationPolicy);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.ActivationId);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.InputSchemaId);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.ResultSchemaId);
        return this.RegisterJob(jobName, jobVersion, handler, options.InputSchemaId, options.ResultSchemaId,
            options.OperationPolicy, options.ActivationId);
    }

    private BifrostHandlerRegistry RegisterJob<TInput, TResult>(
        string jobName, int jobVersion, Func<HandlerAttemptContext, TInput, CancellationToken, ValueTask<TResult>> handler,
        string inputSchemaId, string resultSchemaId, string? operationPolicy, string? activationId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(jobName);
        ArgumentOutOfRangeException.ThrowIfLessThan(jobVersion, 1);
        ArgumentNullException.ThrowIfNull(handler);

        string key = FormatVersionedKey(jobName, jobVersion);
        JsonTypeInfo<TInput>? inputTypeInfo = typeof(TInput) == typeof(JsonElement)
            ? null
            : (JsonTypeInfo<TInput>)WireOptions.GetTypeInfo(typeof(TInput));
        JsonTypeInfo<TResult>? resultTypeInfo = typeof(TResult) == typeof(JsonElement)
            ? null
            : (JsonTypeInfo<TResult>)WireOptions.GetTypeInfo(typeof(TResult));
        this.jobs[(jobName, jobVersion)] = new RegisteredJobEntry(
            jobName,
            jobVersion,
            inputSchemaId,
            resultSchemaId,
            async (ctx, rawInput, ct) =>
            {
                if (inputTypeInfo is not null && rawInput.ValueKind == JsonValueKind.Undefined)
                {
                    throw new InvalidOperationException($"Job '{key}' received an undefined JSON input.");
                }

                TInput typedInput = inputTypeInfo is null
                    ? (TInput)(object)rawInput
                    : rawInput.Deserialize(inputTypeInfo)
                        ?? throw new InvalidOperationException($"Job '{key}' input deserialized to null.");
                TResult typedResult = await handler(ctx, typedInput, ct);
                if (resultTypeInfo is null)
                {
                    JsonElement rawResult = (JsonElement)(object)typedResult!;
                    if (rawResult.ValueKind == JsonValueKind.Undefined)
                    {
                        throw new InvalidOperationException($"Job '{key}' returned an undefined JsonElement.");
                    }

                    return rawResult;
                }

                return JsonSerializer.SerializeToElement(typedResult, resultTypeInfo);
            }, operationPolicy, activationId);
        return this;
    }

    /// <summary>Registers a raw JSON job handler invoked on <c>POST /bifrost/v1/steps:execute</c>.</summary>
    /// <param name="jobName">The catalog job name.</param>
    /// <param name="jobVersion">The catalog job version.</param>
    /// <param name="handler">The raw JSON async handler delegate.</param>
    /// <param name="inputSchemaId">Optional portable input schema identifier.</param>
    /// <param name="resultSchemaId">Optional portable result schema identifier.</param>
    /// <returns>This registry instance for chaining.</returns>
    public BifrostHandlerRegistry AddRawJobHandler(
        string jobName,
        int jobVersion,
        Func<HandlerAttemptContext, JsonElement, CancellationToken, ValueTask<JsonElement>> handler,
        string inputSchemaId = "bifrost.json",
        string resultSchemaId = "bifrost.json")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(jobName);
        ArgumentOutOfRangeException.ThrowIfLessThan(jobVersion, 1);
        ArgumentNullException.ThrowIfNull(handler);

        this.jobs[(jobName, jobVersion)] = new RegisteredJobEntry(jobName, jobVersion, inputSchemaId, resultSchemaId, handler);
        return this;
    }

    /// <summary>
    /// Registers an optional <c>B1</c> speculative continuation callback piggybacked onto <see cref="StepCompletedFrameV1"/>
    /// whenever <c>(jobName, jobVersion)</c> completes inside a workflow step.
    /// </summary>
    /// <param name="jobName">The catalog job name.</param>
    /// <param name="jobVersion">The catalog job version.</param>
    /// <param name="evaluator">The speculative continuation callback.</param>
    /// <returns>This registry instance for chaining.</returns>
    public BifrostHandlerRegistry AddStepContinuationEvaluator(
        string jobName,
        int jobVersion,
        Func<HandlerAttemptContext, StepContinuationContextV1, JsonElement, CancellationToken, ValueTask<SpeculativeContinuationV1?>> evaluator)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(jobName);
        ArgumentOutOfRangeException.ThrowIfLessThan(jobVersion, 1);
        ArgumentNullException.ThrowIfNull(evaluator);

        this.stepContinuations[(jobName, jobVersion)] = evaluator;
        return this;
    }

    /// <summary>
    /// Registers a <c>B2</c> workflow continuation evaluator invoked on <c>POST /bifrost/v1/bindings:evaluate</c>.
    /// </summary>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="workflowVersion">The workflow version.</param>
    /// <param name="stateSchemaId">The portable workflow state schema identifier.</param>
    /// <param name="stateSchemaVersion">The current workflow state schema version.</param>
    /// <param name="evaluator">The continuation evaluator callback.</param>
    /// <returns>This registry instance for chaining.</returns>
    public BifrostHandlerRegistry AddWorkflowEvaluator(
        string workflowName,
        int workflowVersion,
        string stateSchemaId,
        int stateSchemaVersion,
        Func<BindingEvaluateItemV1, CancellationToken, ValueTask<BindingEvaluateResultV1>> evaluator)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(workflowName);
        ArgumentOutOfRangeException.ThrowIfLessThan(workflowVersion, 1);
        ArgumentException.ThrowIfNullOrWhiteSpace(stateSchemaId);
        ArgumentOutOfRangeException.ThrowIfLessThan(stateSchemaVersion, 1);
        ArgumentNullException.ThrowIfNull(evaluator);

        this.workflows[(workflowName, workflowVersion)] = new RegisteredWorkflowEntry(workflowName, workflowVersion, stateSchemaId, stateSchemaVersion, evaluator);
        return this;
    }

    /// <summary>
    /// Registers a standalone binding evaluator (such as job key or concurrency-group derivation) invoked on
    /// <c>POST /bifrost/v1/bindings:evaluate</c> when <see cref="BindingEvaluateItemV1.BindingId"/> matches <paramref name="bindingId"/>.
    /// </summary>
    /// <param name="bindingId">The portable binding identifier.</param>
    /// <param name="evaluator">The binding evaluator callback.</param>
    /// <param name="inputSchemas">Optional ordered portable input schema identifiers advertised in discovery.</param>
    /// <param name="outputSchema">Optional portable output schema identifier advertised in discovery.</param>
    /// <returns>This registry instance for chaining.</returns>
    public BifrostHandlerRegistry AddBindingEvaluator(
        string bindingId,
        Func<BindingEvaluateItemV1, CancellationToken, ValueTask<BindingEvaluateResultV1>> evaluator,
        IReadOnlyList<string>? inputSchemas = null,
        string? outputSchema = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(bindingId);
        ArgumentNullException.ThrowIfNull(evaluator);

        this.bindingEvaluators[bindingId] = evaluator;
        if (inputSchemas is not null && !string.IsNullOrWhiteSpace(outputSchema))
        {
            this.AddBindingDescriptor(bindingId, inputSchemas, outputSchema, jsonPointer: null);
        }

        return this;
    }

    /// <summary>Registers a portable <c>ServiceDefinition</c> JSON document advertised in <c>GET /bifrost/v1/discovery</c>.</summary>
    /// <param name="serviceJson">The portable service JSON payload.</param>
    /// <returns>This registry instance for chaining.</returns>
    public BifrostHandlerRegistry AddPortableServiceJson(string serviceJson)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(serviceJson);
        this.serviceDefinitionsJson.Add(serviceJson);
        return this;
    }

    /// <summary>
    /// Registers a job contract that this worker was built against, and advertises it in <c>GET /bifrost/v1/discovery</c>
    /// with the capability <c>portable-jobs.v1</c> (DR-11). A contract for a job that this worker serves states the schemas
    /// of its handler. A contract for a job that this worker does not serve pins the schemas that its workflows need from
    /// the deployment that serves the job. The server routes a step only to a deployment that states the same contract.
    /// </summary>
    /// <param name="contract">The job key and version, and the id and digest of the request and result schemas.</param>
    /// <returns>This registry instance for chaining.</returns>
    public BifrostHandlerRegistry AddJobContract(HandlerJobContractV1 contract)
    {
        ArgumentNullException.ThrowIfNull(contract);
        this.jobContracts.Add(contract);
        return this;
    }

    /// <summary>Registers a <c>B3-lite</c> RFC 6901 JSON Pointer hint advertised in <c>GET /bifrost/v1/discovery</c>.</summary>
    /// <param name="bindingId">The portable binding identifier.</param>
    /// <param name="inputSchemas">The ordered portable input schema identifiers.</param>
    /// <param name="outputSchema">The portable output schema identifier.</param>
    /// <param name="jsonPointer">Optional RFC 6901 JSON Pointer expression.</param>
    /// <returns>This registry instance for chaining.</returns>
    public BifrostHandlerRegistry AddBindingDescriptor(
        string bindingId,
        IReadOnlyList<string> inputSchemas,
        string outputSchema,
        string? jsonPointer = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(bindingId);
        ArgumentNullException.ThrowIfNull(inputSchemas);
        ArgumentException.ThrowIfNullOrWhiteSpace(outputSchema);

        this.bindingDescriptors.Add(new HandlerBindingDescriptorV1
        {
            BindingId = bindingId,
            InputSchemas = inputSchemas,
            OutputSchema = outputSchema,
            JsonPointer = jsonPointer,
        });
        return this;
    }

    /// <summary>Registers a workflow state upcaster advertised in discovery and applied during <c>upcast_and_prepare</c>.</summary>
    /// <param name="upcaster">The pure state upcaster.</param>
    /// <returns>This registry instance for chaining.</returns>
    public BifrostHandlerRegistry AddUpcaster(IWorkflowStateUpcaster upcaster)
    {
        ArgumentNullException.ThrowIfNull(upcaster);
        this.upcasters.Add(upcaster);
        return this;
    }

    /// <summary>
    /// Registers a zero-hop <c>B3-lite</c> workflow start descriptor advertised in <c>GET /bifrost/v1/discovery</c>,
    /// allowing <c>Bifrost.Server</c> to synthesize initial workflow entry continuations in-process when the incoming
    /// state matches <see cref="HandlerWorkflowStartDescriptorV1.StateSchemaId"/> and
    /// <see cref="HandlerWorkflowStartDescriptorV1.StateSchemaVersion"/>.
    /// </summary>
    /// <param name="descriptor">The static workflow start descriptor.</param>
    /// <returns>This registry instance for chaining.</returns>
    public BifrostHandlerRegistry AddWorkflowStartDescriptor(HandlerWorkflowStartDescriptorV1 descriptor)
    {
        ArgumentNullException.ThrowIfNull(descriptor);
        ArgumentException.ThrowIfNullOrWhiteSpace(descriptor.WorkflowName);
        ArgumentOutOfRangeException.ThrowIfLessThan(descriptor.WorkflowVersion, 1);
        ArgumentException.ThrowIfNullOrWhiteSpace(descriptor.StateSchemaId);
        ArgumentOutOfRangeException.ThrowIfLessThan(descriptor.StateSchemaVersion, 1);
        ArgumentException.ThrowIfNullOrWhiteSpace(descriptor.EntryNode);
        ArgumentException.ThrowIfNullOrWhiteSpace(descriptor.JobName);
        ArgumentOutOfRangeException.ThrowIfLessThan(descriptor.JobVersion, 1);
        ArgumentException.ThrowIfNullOrWhiteSpace(descriptor.RequestSchemaId);
        ArgumentException.ThrowIfNullOrWhiteSpace(descriptor.OperationKey);

        this.workflowStartDescriptors.RemoveAll(existing =>
            string.Equals(existing.WorkflowName, descriptor.WorkflowName, StringComparison.Ordinal) &&
            existing.WorkflowVersion == descriptor.WorkflowVersion);
        this.workflowStartDescriptors.Add(descriptor);
        return this;
    }

    internal bool TryGetJob(string jobName, int jobVersion, out RegisteredJobEntry entry) =>
        this.jobs.TryGetValue((jobName, jobVersion), out entry!);

    internal bool TryGetStepContinuation(
        string jobName,
        int jobVersion,
        out Func<HandlerAttemptContext, StepContinuationContextV1, JsonElement, CancellationToken, ValueTask<SpeculativeContinuationV1?>> evaluator) =>
        this.stepContinuations.TryGetValue((jobName, jobVersion), out evaluator!);

    internal bool TryGetWorkflow(string workflowName, int workflowVersion, out RegisteredWorkflowEntry entry) =>
        this.workflows.TryGetValue((workflowName, workflowVersion), out entry!);

    internal bool TryGetBindingEvaluator(
        string bindingId,
        out Func<BindingEvaluateItemV1, CancellationToken, ValueTask<BindingEvaluateResultV1>> evaluator) =>
        this.bindingEvaluators.TryGetValue(bindingId, out evaluator!);

    internal WorkflowStateUpcasterChain BuildUpcasterChain(IEnumerable<IWorkflowStateUpcaster> diUpcasters)
    {
        if (this.upcasters.Count == 0 &&
            (diUpcasters is ICollection<IWorkflowStateUpcaster> { Count: 0 } || !diUpcasters.Any()))
        {
            return WorkflowStateUpcasterChain.Empty;
        }

        return new WorkflowStateUpcasterChain(this.upcasters.Concat(diUpcasters));
    }

    internal HandlerDiscoveryManifestV1 BuildDiscoveryManifest(
        string deploymentName,
        WorkflowStateUpcasterChain upcasterChain,
        bool enableFusedStepSession = true) =>
        new()
        {
            ProtocolVersion = "1.0",
            SupportedProtocolVersions = ["1.0"],
            DeploymentName = deploymentName,
            ServiceDefinitionsJson = this.serviceDefinitionsJson.ToArray(),
            Jobs = this.jobs.Values
                .OrderBy(j => j.JobName, StringComparer.Ordinal)
                .ThenBy(j => j.JobVersion)
                .Select(j => FormatVersionedKey(j.JobName, j.JobVersion))
                .ToArray(),
            Bindings = this.bindingDescriptors.ToArray(),
            Upcasters = upcasterChain.ToDiscoveryDescriptors(),
            Capabilities = this.BuildCapabilities(enableFusedStepSession),
            WorkflowStarts = this.workflowStartDescriptors.Count > 0 ? this.workflowStartDescriptors.ToArray() : null,
            JobContracts = this.jobContracts.Count > 0 ? this.jobContracts.ToArray() : null,
        };

    internal const string PortableJobsCapability = "portable-jobs.v1";

    internal const string FusedStepSessionCapability = "fused-step-session.v1";

    internal const string ReusableStepSessionCapability = "reusable-step-session.v1";

    private static string FormatVersionedKey(string name, int version) =>
        string.Create(CultureInfo.InvariantCulture, $"{name}@{version}");

    /// <summary>Lists the transport capabilities, and adds <c>portable-jobs.v1</c> when the worker states a job contract.</summary>
    private string[]? BuildCapabilities(bool enableFusedStepSession)
    {
        if (this.jobContracts.Count == 0)
        {
            return enableFusedStepSession ? [FusedStepSessionCapability, ReusableStepSessionCapability] : null;
        }

        return enableFusedStepSession
            ? [FusedStepSessionCapability, ReusableStepSessionCapability, PortableJobsCapability]
            : [PortableJobsCapability];
    }

    internal sealed record RegisteredJobEntry(
        string JobName,
        int JobVersion,
        string InputSchemaId,
        string ResultSchemaId,
        Func<HandlerAttemptContext, JsonElement, CancellationToken, ValueTask<JsonElement>> Handler, string? OperationPolicy = null, string? ActivationId = null);

    internal sealed record RegisteredWorkflowEntry(
        string WorkflowName,
        int WorkflowVersion,
        string StateSchemaId,
        int StateSchemaVersion,
        Func<BindingEvaluateItemV1, CancellationToken, ValueTask<BindingEvaluateResultV1>> Evaluator);
}

/// <summary>
/// Dependency-injection and ASP.NET Core endpoint mapping extensions for <c>LevelUp.Bifrost.Server.Sdk</c>.
/// </summary>
public static class BifrostHandlerSdkRegistration
{
    private static readonly IReadOnlyDictionary<string, int> SharedEmptyLoops =
        new Dictionary<string, int>(0, StringComparer.Ordinal).AsReadOnly();

    private static readonly IReadOnlyList<object> SharedEmptyArguments = [];

    [ThreadStatic]
    private static Utf8JsonWriter? reusableJsonWriter;

    private static JsonSerializerOptions WireOptions => SdkWireJson.Options;

    private static ReadOnlySpan<byte> Utf8Bom => [0xEF, 0xBB, 0xBF];

    /// <summary>
    /// Registers <c>Bifrost.Server.Sdk</c> options, HTTP/2 callback client, optional startup deployment self-registration,
    /// and <see cref="BifrostHandlerRegistry"/>.
    /// </summary>
    /// <param name="services">The worker service collection.</param>
    /// <param name="configureOptions">Optional callback configuring <see cref="BifrostHandlerSdkOptions"/>.</param>
    /// <param name="configureHandlers">Optional callback registering handlers, evaluators, and upcasters on <see cref="BifrostHandlerRegistry"/>.</param>
    /// <returns>The same <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddBifrostHandlerSdk(
        this IServiceCollection services,
        Action<BifrostHandlerSdkOptions>? configureOptions = null,
        Action<BifrostHandlerRegistry>? configureHandlers = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        var options = new BifrostHandlerSdkOptions();
        string? envDeploymentId = Environment.GetEnvironmentVariable("BIFROST_DEPLOYMENT_ID");
        if (!string.IsNullOrWhiteSpace(envDeploymentId))
        {
            options.DeploymentName = envDeploymentId.Trim();
        }

        string? envTenant = Environment.GetEnvironmentVariable("BIFROST_TENANT");
        if (!string.IsNullOrWhiteSpace(envTenant))
        {
            options.RegistrationTenant = envTenant.Trim();
        }

        string? envBearer = Environment.GetEnvironmentVariable("BIFROST_REGISTRATION_BEARER_TOKEN");
        if (!string.IsNullOrWhiteSpace(envBearer))
        {
            options.RegistrationBearerToken = envBearer.Trim();
        }

        configureOptions?.Invoke(options);

        string? envServerUrl = Environment.GetEnvironmentVariable("BIFROST_SERVER_URL");
        if (options.ServerBaseUri is null &&
            !string.IsNullOrWhiteSpace(envServerUrl) &&
            Uri.TryCreate(envServerUrl, UriKind.Absolute, out var parsedEnvUri))
        {
            options.ServerBaseUri = parsedEnvUri;
        }

        string? envAdvertiseUrl = Environment.GetEnvironmentVariable("BIFROST_HANDLER_ADVERTISE_URL");
        if (options.AdvertiseBaseUri is null &&
            !string.IsNullOrWhiteSpace(envAdvertiseUrl) &&
            Uri.TryCreate(envAdvertiseUrl, UriKind.Absolute, out var parsedAdvertiseUri))
        {
            options.AdvertiseBaseUri = parsedAdvertiseUri;
        }

        ValidateTransportOptions(options);

        var registry = new BifrostHandlerRegistry();
        configureHandlers?.Invoke(registry);

        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton(options);
        services.AddSingleton(registry);
        services.TryAddSingleton(provider => new ServerCallbackHttpClientHolder(
            CreateHttp2Client(provider.GetRequiredService<BifrostHandlerSdkOptions>(), provider.GetService<TimeProvider>())));
        services.AddHostedService<HandlerDeploymentSelfRegistrationHostedService>();
        return services;
    }

    private static void ValidateTransportOptions(BifrostHandlerSdkOptions options)
    {
        if (options.TransportSigningKeyId is not null && options.TransportSigningKey.IsEmpty)
        {
            throw new InvalidOperationException(
                "TransportSigningKeyId is set, but TransportSigningKey is missing or empty.");
        }

        foreach (var (keyId, key) in options.TransportVerificationKeys)
        {
            if (!BifrostHandlerTransportSecurity.IsValidKeyId(keyId) || key.Length < 32)
            {
                throw new InvalidOperationException(
                    $"TransportVerificationKeys entry '{keyId}' needs a valid key id and a key of at least 32 bytes.");
            }
        }

        if (options.TransportVerificationKeys.Count > 0)
        {
            if (options.TransportSigningKey.IsEmpty)
            {
                throw new InvalidOperationException(
                    "TransportVerificationKeys requires TransportSigningKey to be configured.");
            }

            if (string.IsNullOrWhiteSpace(options.TransportSigningKeyId))
            {
                throw new InvalidOperationException(
                    "TransportVerificationKeys requires TransportSigningKeyId to distinguish the active signing key.");
            }
        }

        if (!string.IsNullOrWhiteSpace(options.TransportSigningKeyId) &&
            !options.TransportSigningKey.IsEmpty &&
            options.TransportVerificationKeys.TryGetValue(options.TransportSigningKeyId, out var duplicateKey) &&
            !duplicateKey.Span.SequenceEqual(options.TransportSigningKey.Span))
        {
            throw new InvalidOperationException(
                $"TransportVerificationKeys entry '{options.TransportSigningKeyId}' conflicts with TransportSigningKey.");
        }
    }

    /// <summary>
    /// Maps the stateless <c>bifrost.handler.v1</c> worker endpoints (<c>GET /discovery</c>,
    /// <c>POST /steps:execute</c> NDJSON stream, and <c>POST /bindings:evaluate</c>) beneath <paramref name="prefix"/>.
    /// </summary>
    /// <param name="endpoints">The ASP.NET Core endpoint route builder.</param>
    /// <param name="prefix">The URL prefix (defaults to <c>/bifrost/v1</c>).</param>
    /// <returns>The configured <see cref="RouteGroupBuilder"/>.</returns>
    public static RouteGroupBuilder MapBifrostHandlerSdk(
        this IEndpointRouteBuilder endpoints,
        string prefix = "/bifrost/v1")
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        ArgumentException.ThrowIfNullOrWhiteSpace(prefix);

        if (endpoints.ServiceProvider.GetService<BifrostHandlerSdkOptions>() is { } registeredOptions)
        {
            ValidateTransportOptions(registeredOptions);
        }

        string normalizedPrefix = "/" + prefix.Trim('/');
        var group = endpoints.MapGroup(normalizedPrefix);
        var cachedClock = endpoints.ServiceProvider.GetService<TimeProvider>();

        group.MapGet("/discovery", async (
            HttpContext http,
            BifrostHandlerSdkOptions options,
            BifrostHandlerRegistry registry,
            IEnumerable<IWorkflowStateUpcaster> diUpcasters) =>
        {
            if (options.RequireClientCertificate || !options.TransportSigningKey.IsEmpty)
            {
                var authFailure = await VerifyInboundTransportAsync(
                    http,
                    options,
                    cachedClock ?? http.RequestServices.GetService<TimeProvider>() ?? TimeProvider.System);
                if (authFailure is not null)
                {
                    await authFailure.ExecuteAsync(http);
                    return;
                }
            }

            var chain = registry.BuildUpcasterChain(diUpcasters);
            var manifest = registry.BuildDiscoveryManifest(
                options.DeploymentName,
                chain,
                options.EnableFusedStepSession && options.TransportSigningKey.IsEmpty);
            http.Response.StatusCode = StatusCodes.Status200OK;
            http.Response.ContentType = "application/json; charset=utf-8";
            WriteJsonToPipe(http.Response.BodyWriter, manifest, SdkWireJson.HandlerDiscoveryManifestV1);
            _ = await http.Response.BodyWriter.FlushAsync(http.RequestAborted);
        });

        group.MapPost("/steps:execute", (HttpContext http, BifrostHandlerSdkOptions options,
            BifrostHandlerRegistry registry, ServerCallbackHttpClientHolder clients) => ExecuteStepAsync(http, options, registry, clients, false));
        group.MapPost("/steps:executeMetered", (HttpContext http, BifrostHandlerSdkOptions options,
            BifrostHandlerRegistry registry, ServerCallbackHttpClientHolder clients) => ExecuteStepAsync(http, options, registry, clients, true));

        async Task ExecuteStepAsync(HttpContext http, BifrostHandlerSdkOptions options, BifrostHandlerRegistry registry,
            ServerCallbackHttpClientHolder clientHolder, bool metered)
        {
            if (metered && (options.TransportSigningKey.IsEmpty || options.ServerBaseUri is null || options.AllowUnacknowledgedStreamMemos))
            {
                http.Response.StatusCode = StatusCodes.Status403Forbidden;
                return;
            }

            if (options.RequireClientCertificate || !options.TransportSigningKey.IsEmpty)
            {
                var authFailure = await VerifyInboundTransportAsync(
                    http,
                    options,
                    cachedClock ?? http.RequestServices.GetService<TimeProvider>() ?? TimeProvider.System);
                if (authFailure is not null)
                {
                    await authFailure.ExecuteAsync(http);
                    return;
                }
            }

            StepExecuteRequestV1? request;
            try
            {
                request = metered
                    ? await JsonSerializer.DeserializeAsync(http.Request.Body, SdkWireJson.StepExecuteRequestV1, http.RequestAborted)
                    : await ReadStepExecuteRequestAsync(http, http.RequestAborted);
            }
            catch (JsonException)
            {
                http.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }

            if (request is null || string.IsNullOrWhiteSpace(request.JobName) || request.JobVersion < 1)
            {
                http.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }

            if (!registry.TryGetJob(request.JobName, request.JobVersion, out var jobEntry))
            {
                http.Response.StatusCode = StatusCodes.Status404NotFound;
                return;
            }

            if (metered != (jobEntry.OperationPolicy is not null) || request.OperationPolicy != jobEntry.OperationPolicy ||
                request.OperationActivationId != jobEntry.ActivationId ||
                (metered && request.ProtocolVersion != "1.0"))
            {
                http.Response.StatusCode = StatusCodes.Status409Conflict;
                return;
            }

            Uri? serverUri = options.ServerBaseUri;
            HttpClient? callbackClient = serverUri is not null ? clientHolder.Client : null;
            http.Response.StatusCode = StatusCodes.Status200OK;
            http.Response.ContentType = "application/x-ndjson";

            _ = await ExecuteSingleStepAttemptAsync(
                http,
                options,
                registry,
                callbackClient,
                serverUri,
                request,
                jobEntry);
        }

        group.MapPost("/steps:session", async (
            HttpContext http,
            BifrostHandlerSdkOptions options,
            BifrostHandlerRegistry registry,
            ServerCallbackHttpClientHolder clientHolder) =>
        {
            if (!options.EnableFusedStepSession || !options.TransportSigningKey.IsEmpty)
            {
                http.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }

            if (options.RequireClientCertificate)
            {
                var authFailure = await VerifyInboundTransportAsync(
                    http,
                    options,
                    cachedClock ?? http.RequestServices.GetService<TimeProvider>() ?? TimeProvider.System);
                if (authFailure is not null)
                {
                    await authFailure.ExecuteAsync(http);
                    return;
                }
            }

            StepExecuteRequestV1? currentRequest;
            try
            {
                currentRequest = await ReadNextSessionCommandAsync<StepExecuteRequestV1?>(
                    http.Request.BodyReader,
                    ParseSessionInitialRequest,
                    http.RequestAborted);
            }
            catch (JsonException)
            {
                http.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }

            if (currentRequest is null)
            {
                http.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }

            if (!registry.TryGetJob(currentRequest.JobName, currentRequest.JobVersion, out var currentJobEntry))
            {
                http.Response.StatusCode = StatusCodes.Status404NotFound;
                return;
            }

            if (currentJobEntry.OperationPolicy is not null || currentRequest.OperationPolicy is not null ||
                currentRequest.OperationActivationId is not null)
            {
                http.Response.StatusCode = StatusCodes.Status409Conflict;
                return;
            }

            Uri? serverUri = options.ServerBaseUri;
            HttpClient? callbackClient = serverUri is not null ? clientHolder.Client : null;
            http.Response.StatusCode = StatusCodes.Status200OK;
            http.Response.ContentType = "application/x-ndjson";

            while (true)
            {
                var emittedFrame = await ExecuteSingleStepAttemptAsync(
                    http,
                    options,
                    registry,
                    callbackClient,
                    serverUri,
                    currentRequest,
                    currentJobEntry);
                if (emittedFrame is null)
                {
                    return;
                }

                StepContinuationContextV1? priorContCtx = null;
                SpeculativeContinuationV1? lastSpec = null;
                StagedDispatchIntentV1? stagedNext = null;
                if (emittedFrame is StepCompletedFrameV1 { Outcome: StepAttemptOutcomeKindV1.Succeeded } completedFrame &&
                    completedFrame.SpeculativeContinuation is { NextNode: { Length: > 0 }, NextDispatch: { } nextDispatch } spec &&
                    currentRequest.ContinuationContext is { } activeContCtx)
                {
                    priorContCtx = activeContCtx;
                    lastSpec = spec;
                    stagedNext = nextDispatch;
                }

                SessionNextCommand nextCommand;
                try
                {
                    nextCommand = await ReadNextSessionCommandAsync<SessionNextCommand>(
                        http.Request.BodyReader,
                        priorContCtx is not null ? ParseSessionContinueOrExecuteCommand : ParseSessionExecuteOnlyCommand,
                        http.RequestAborted);
                }
                catch (OperationCanceledException) when (http.RequestAborted.IsCancellationRequested)
                {
                    return;
                }
                catch (IOException)
                {
                    return;
                }
                catch (JsonException parseErr)
                {
                    WriteNdjsonFrameToPipe(
                        http.Response.BodyWriter,
                        new StepCompletedFrameV1
                        {
                            Outcome = StepAttemptOutcomeKindV1.Failed,
                            FailureCode = nameof(JsonException),
                            FailureMessage = parseErr.Message,
                            Retryable = false,
                        });
                    _ = await http.Response.BodyWriter.FlushAsync(http.RequestAborted);
                    return;
                }

                if (nextCommand.IsEmpty)
                {
                    return;
                }

                if (nextCommand.Execute is { } nextRequest)
                {
                    if (!registry.TryGetJob(nextRequest.JobName, nextRequest.JobVersion, out currentJobEntry) ||
                        currentJobEntry.OperationPolicy is not null ||
                        nextRequest.OperationPolicy is not null ||
                        nextRequest.OperationActivationId is not null)
                    {
                        WriteNdjsonFrameToPipe(
                            http.Response.BodyWriter,
                            new StepCompletedFrameV1
                            {
                                Outcome = StepAttemptOutcomeKindV1.Failed,
                                FailureCode = "HandlerJobNotFound",
                                FailureMessage = $"Job '{nextRequest.JobName}@{nextRequest.JobVersion}' is not available for duplex sessions on this worker.",
                                Retryable = false,
                            });
                        _ = await http.Response.BodyWriter.FlushAsync(http.RequestAborted);
                        return;
                    }

                    currentRequest = nextRequest;
                    continue;
                }

                var nextCmd = nextCommand.Continue!;
                if (!registry.TryGetJob(nextCmd.JobName, nextCmd.JobVersion, out currentJobEntry) ||
                    currentJobEntry.OperationPolicy is not null)
                {
                    WriteNdjsonFrameToPipe(
                        http.Response.BodyWriter,
                        new StepCompletedFrameV1
                        {
                            Outcome = StepAttemptOutcomeKindV1.Failed,
                            FailureCode = "HandlerJobNotFound",
                            FailureMessage = $"Job '{nextCmd.JobName}@{nextCmd.JobVersion}' is not available for duplex sessions on this worker.",
                            Retryable = false,
                        });
                    _ = await http.Response.BodyWriter.FlushAsync(http.RequestAborted);
                    return;
                }

                var nextContCtx = new StepContinuationContextV1
                {
                    WorkflowName = priorContCtx!.WorkflowName,
                    WorkflowVersion = priorContCtx.WorkflowVersion,
                    Scope = priorContCtx.Scope,
                    DeploymentId = priorContCtx.DeploymentId,
                    GraphDigest = priorContCtx.GraphDigest,
                    CurrentNode = nextCmd.CurrentNode,
                    ExpectedRunRevision = nextCmd.ExpectedRunRevision,
                    CurrentState = nextCmd.CurrentState ?? lastSpec!.NextState,
                    LoopIterations = nextCmd.LoopIterations ?? lastSpec!.LoopIterations,
                    ActivationInputs = priorContCtx.ActivationInputs,
                };
                currentRequest = new StepExecuteRequestV1
                {
                    ProtocolVersion = "1.0",
                    Tenant = currentRequest.Tenant,
                    InvocationId = nextCmd.InvocationId,
                    WorkId = nextCmd.WorkId,
                    EffectScope = nextCmd.EffectScope,
                    LeaseToken = nextCmd.LeaseToken,
                    Generation = nextCmd.Generation,
                    Attempt = nextCmd.Attempt,
                    JobName = nextCmd.JobName,
                    JobVersion = nextCmd.JobVersion,
                    OperationKey = nextCmd.OperationKey,
                    DeadlineUtc = nextCmd.DeadlineUtc,
                    Traceparent = nextCmd.Traceparent,
                    Tracestate = nextCmd.Tracestate,
                    Input = nextCmd.Input ?? stagedNext!.Request,
                    MemoSnapshot = nextCmd.MemoSnapshot,
                    ContinuationContext = nextContCtx,
                };
            }
        });

        group.MapPost("/bindings:evaluate", async (
            HttpContext http,
            BifrostHandlerSdkOptions options,
            BifrostHandlerRegistry registry,
            IEnumerable<IWorkflowStateUpcaster> diUpcasters) =>
        {
            if (options.RequireClientCertificate || !options.TransportSigningKey.IsEmpty)
            {
                var authFailure = await VerifyInboundTransportAsync(
                    http,
                    options,
                    cachedClock ?? http.RequestServices.GetService<TimeProvider>() ?? TimeProvider.System);
                if (authFailure is not null)
                {
                    await authFailure.ExecuteAsync(http);
                    return;
                }
            }

            using var activity = BifrostHandlerSdkTelemetry.StartInboundActivity(
                http,
                wireTraceParent: null,
                wireTraceState: null,
                "bifrost.sdk.bindings.evaluate");

            var batch = await ReadBindingBatchRequestAsync(http, http.RequestAborted);
            if (batch is null || batch.Items is null)
            {
                http.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }

            var upcasterChain = registry.BuildUpcasterChain(diUpcasters);
            int count = batch.Items.Count;
            var results = new BindingEvaluateResultV1[count];
            for (int i = 0; i < count; i++)
            {
                var item = batch.Items[i];
                try
                {
                    results[i] = await EvaluateSingleBindingItemAsync(item, registry, upcasterChain, http.RequestAborted);
                }
                catch (Exception error) when (error is not OperationCanceledException || !http.RequestAborted.IsCancellationRequested)
                {
                    results[i] = new BindingEvaluateResultV1
                    {
                        ItemId = item.ItemId,
                        Succeeded = false,
                        ErrorCode = error.GetType().Name,
                        ErrorMessage = error.Message,
                    };
                }
            }

            http.Response.StatusCode = StatusCodes.Status200OK;
            http.Response.ContentType = "application/json; charset=utf-8";
            WriteBindingBatchResponseToPipe(http.Response.BodyWriter, results);
            _ = await http.Response.BodyWriter.FlushAsync(http.RequestAborted);
        });

        return group;
    }

    private delegate T SessionLineParser<out T>(ReadOnlySpan<byte> utf8Line);

    private readonly record struct SessionNextCommand(StepExecuteRequestV1? Execute, StepSessionContinueV1? Continue)
    {
        public bool IsEmpty => this.Execute is null && this.Continue is null;
    }

    private static async ValueTask<StepStreamFrameV1?> ExecuteSingleStepAttemptAsync(
        HttpContext http,
        BifrostHandlerSdkOptions options,
        BifrostHandlerRegistry registry,
        HttpClient? callbackClient,
        Uri? serverUri,
        StepExecuteRequestV1 request,
        BifrostHandlerRegistry.RegisteredJobEntry jobEntry)
    {
        using var activity = BifrostHandlerSdkTelemetry.StartInboundActivity(
            http,
            request.Traceparent,
            request.Tracestate,
            "bifrost.sdk.step.execute");
        activity?.SetTag("bifrost.invocation.id", request.InvocationId);
        activity?.SetTag("bifrost.work.id", request.WorkId);
        activity?.SetTag("bifrost.job", $"{request.JobName}@{request.JobVersion}");
        activity?.SetTag("bifrost.attempt", request.Attempt);

        var attemptContext = new HandlerAttemptContext(
            request,
            options,
            callbackClient,
            serverUri,
            http.Response.BodyWriter,
            http.RequestAborted);

        try
        {
            PeriodicTimer? heartbeatTimer = null;
            Task? heartbeatPump = null;
            StepStreamFrameV1 terminalFrame;
            try
            {
                JsonElement inputElement = WorkflowStateUpcasterChain.UnwrapOrSerializeJsonElement(request.Input);
                ValueTask<JsonElement> handlerVt = jobEntry.Handler(attemptContext, inputElement, http.RequestAborted);
                if (!handlerVt.IsCompleted && options.HeartbeatInterval > TimeSpan.Zero)
                {
                    heartbeatTimer = new PeriodicTimer(options.HeartbeatInterval);
                    heartbeatPump = RunPeriodicHeartbeatsAsync(heartbeatTimer, attemptContext, http.RequestAborted);
                }

                JsonElement outputElement = await handlerVt;
                if (jobEntry.OperationPolicy is not null)
                {
                    await attemptContext.DrainOperationsAsync();
                    attemptContext.ThrowIfDeferred();
                }

                if (outputElement.ValueKind == JsonValueKind.Undefined)
                {
                    throw new InvalidOperationException(
                        $"Job '{request.JobName}@{request.JobVersion}' returned an undefined JsonElement.");
                }

                if (attemptContext.SpeculativeContinuation is null &&
                    request.ContinuationContext is { } contCtx &&
                    registry.TryGetStepContinuation(request.JobName, request.JobVersion, out var specEval))
                {
                    var computedContinuation = await specEval(attemptContext, contCtx, outputElement, http.RequestAborted);
                    if (computedContinuation is not null)
                    {
                        attemptContext.SetSpeculativeContinuation(computedContinuation);
                    }
                }

                terminalFrame = new StepCompletedFrameV1
                {
                    Outcome = StepAttemptOutcomeKindV1.Succeeded,
                    Result = outputElement,
                    ResultSchemaId = jobEntry.ResultSchemaId,
                    InferenceEvidence = attemptContext.InferenceEvidence,
                    SpeculativeContinuation = attemptContext.SpeculativeContinuation,
                };
            }
            catch (HandlerYieldException yielded)
            {
                terminalFrame = new StepYieldFrameV1
                {
                    RecheckAtUtc = yielded.RecheckAtUtc.UtcDateTime.ToString("O", CultureInfo.InvariantCulture),
                    Reason = yielded.Reason,
                };
            }
            catch (OperationCanceledException) when (http.RequestAborted.IsCancellationRequested)
            {
                return null;
            }
            catch (Exception error)
            {
                if (http.RequestAborted.IsCancellationRequested)
                {
                    return null;
                }

                terminalFrame = new StepCompletedFrameV1
                {
                    Outcome = StepAttemptOutcomeKindV1.Failed,
                    FailureCode = error.GetType().Name,
                    FailureMessage = error.Message,
                    Retryable = error is not (BifrostLeaseLostException or BifrostEffectQuarantinedException),
                    InferenceEvidence = attemptContext.InferenceEvidence,
                };
            }
            finally
            {
                if (jobEntry.OperationPolicy is not null)
                {
                    await attemptContext.DrainOperationsAsync();
                }

                heartbeatTimer?.Dispose();
                if (heartbeatPump is not null)
                {
                    await heartbeatPump;
                }
            }

            await attemptContext.WriteTerminalFrameAsync(terminalFrame, http.RequestAborted);
            return terminalFrame;
        }
        finally
        {
            attemptContext.DisposeWriteGate();
        }
    }

    private static StepExecuteRequestV1? ParseSessionInitialRequest(ReadOnlySpan<byte> utf8Line) =>
        TryReadFastStepExecuteRequest(utf8Line, out var fast)
            ? fast
            : JsonSerializer.Deserialize(utf8Line, SdkWireJson.StepExecuteRequestV1);

    private static SessionNextCommand ParseSessionExecuteOnlyCommand(ReadOnlySpan<byte> utf8Line)
    {
        if (TryReadFastStepExecuteRequest(utf8Line, out var fastExecute))
        {
            return new SessionNextCommand(fastExecute, null);
        }

        if (IsContinueSessionCommand(utf8Line))
        {
            throw new JsonException("A session continue command requires an active speculative continuation.");
        }

        return new SessionNextCommand(
            JsonSerializer.Deserialize(utf8Line, SdkWireJson.StepExecuteRequestV1),
            null);
    }

    private static SessionNextCommand ParseSessionContinueOrExecuteCommand(ReadOnlySpan<byte> utf8Line)
    {
        if (TryReadFastSessionContinue(utf8Line, out var fastContinue))
        {
            return new SessionNextCommand(null, fastContinue);
        }

        if (TryReadFastStepExecuteRequest(utf8Line, out var fastExecute))
        {
            return new SessionNextCommand(fastExecute, null);
        }

        if (IsContinueSessionCommand(utf8Line))
        {
            return new SessionNextCommand(
                null,
                JsonSerializer.Deserialize(utf8Line, SdkWireJson.StepSessionContinueV1));
        }

        return new SessionNextCommand(
            JsonSerializer.Deserialize(utf8Line, SdkWireJson.StepExecuteRequestV1),
            null);
    }

    private static bool IsContinueSessionCommand(ReadOnlySpan<byte> utf8Line)
    {
        var reader = new Utf8JsonReader(utf8Line, isFinalBlock: true, state: default);
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
        {
            return false;
        }

        while (reader.Read())
        {
            if (reader.TokenType == JsonTokenType.EndObject)
            {
                return false;
            }

            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                return false;
            }

            bool isKind = reader.ValueTextEquals("kind"u8);
            if (!reader.Read())
            {
                return false;
            }

            if (isKind)
            {
                return reader.TokenType == JsonTokenType.String && reader.ValueTextEquals("continue"u8);
            }

            if (!reader.TrySkip())
            {
                return false;
            }
        }

        return false;
    }

    private static ReadOnlySpan<byte> TrimSessionLineSpan(ReadOnlySpan<byte> span)
    {
        if (span.StartsWith(Utf8Bom))
        {
            span = span[3..];
        }

        while (!span.IsEmpty && span[0] is (byte)' ' or (byte)'\t' or (byte)'\r')
        {
            span = span[1..];
        }

        while (!span.IsEmpty && span[^1] is (byte)' ' or (byte)'\t' or (byte)'\r')
        {
            span = span[..^1];
        }

        return span;
    }

    private static async ValueTask<T?> ReadNextSessionCommandAsync<T>(
        PipeReader reader,
        SessionLineParser<T> parser,
        CancellationToken cancellationToken)
    {
        while (true)
        {
            ReadResult read = await reader.ReadAsync(cancellationToken);
            ReadOnlySequence<byte> buffer = read.Buffer;
            SequencePosition? newline = buffer.PositionOf((byte)'\n');
            if (newline is { } nlPos)
            {
                ReadOnlySequence<byte> lineSeq = buffer.Slice(0, nlPos);
                SequencePosition nextStart = buffer.GetPosition(1, nlPos);
                if (lineSeq.IsSingleSegment)
                {
                    ReadOnlySpan<byte> span = TrimSessionLineSpan(lineSeq.FirstSpan);
                    if (span.IsEmpty)
                    {
                        reader.AdvanceTo(nextStart);
                        continue;
                    }

                    try
                    {
                        return parser(span);
                    }
                    finally
                    {
                        reader.AdvanceTo(nextStart);
                    }
                }

                int len = checked((int)lineSeq.Length);
                byte[] rented = ArrayPool<byte>.Shared.Rent(len);
                try
                {
                    lineSeq.CopyTo(rented);
                    reader.AdvanceTo(nextStart);
                    ReadOnlySpan<byte> span = TrimSessionLineSpan(rented.AsSpan(0, len));
                    if (span.IsEmpty)
                    {
                        continue;
                    }

                    return parser(span);
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(rented);
                }
            }

            if (read.IsCompleted)
            {
                if (buffer.IsEmpty)
                {
                    reader.AdvanceTo(buffer.End);
                    return default;
                }

                if (buffer.IsSingleSegment)
                {
                    ReadOnlySpan<byte> tail = TrimSessionLineSpan(buffer.FirstSpan);
                    try
                    {
                        return tail.IsEmpty ? default : parser(tail);
                    }
                    finally
                    {
                        reader.AdvanceTo(buffer.End);
                    }
                }

                int tailLen = checked((int)buffer.Length);
                byte[] rentedTail = ArrayPool<byte>.Shared.Rent(tailLen);
                try
                {
                    buffer.CopyTo(rentedTail);
                    reader.AdvanceTo(buffer.End);
                    ReadOnlySpan<byte> tail = TrimSessionLineSpan(rentedTail.AsSpan(0, tailLen));
                    return tail.IsEmpty ? default : parser(tail);
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(rentedTail);
                }
            }

            reader.AdvanceTo(buffer.Start, buffer.End);
        }
    }

    private static bool TryReadFastSessionContinue(ReadOnlySpan<byte> utf8, out StepSessionContinueV1? parsed)
    {
        parsed = null;
        try
        {
            var reader = new Utf8JsonReader(utf8, isFinalBlock: true, state: default);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                return false;
            }

            string? protocolVersion = null;
            string? kind = null;
            string? invocationId = null;
            string? workId = null;
            string? effectScope = null;
            string? leaseToken = null;
            bool hasGeneration = false;
            int generation = 0;
            bool hasAttempt = false;
            int attempt = 0;
            string? jobName = null;
            bool hasJobVersion = false;
            int jobVersion = 0;
            string? operationKey = null;
            string? deadlineUtc = null;
            string? currentNode = null;
            bool hasExpectedRevision = false;
            int expectedRunRevision = 0;
            string? traceparent = null;
            string? tracestate = null;
            object? input = null;

            while (reader.Read())
            {
                if (reader.TokenType == JsonTokenType.EndObject)
                {
                    if (reader.Read() ||
                        !string.Equals(protocolVersion, "1.0", StringComparison.Ordinal) ||
                        !string.Equals(kind, "continue", StringComparison.Ordinal) ||
                        invocationId is null ||
                        workId is null ||
                        effectScope is null ||
                        leaseToken is null ||
                        !hasGeneration ||
                        !hasAttempt ||
                        jobName is null ||
                        !hasJobVersion ||
                        operationKey is null ||
                        deadlineUtc is null ||
                        currentNode is null ||
                        !hasExpectedRevision)
                    {
                        return false;
                    }

                    var cmd = new StepSessionContinueV1
                    {
                        ProtocolVersion = "1.0",
                        Kind = "continue",
                        InvocationId = invocationId,
                        WorkId = workId,
                        EffectScope = effectScope,
                        LeaseToken = leaseToken,
                        Generation = generation,
                        Attempt = attempt,
                        JobName = jobName,
                        JobVersion = jobVersion,
                        OperationKey = operationKey,
                        DeadlineUtc = deadlineUtc,
                        CurrentNode = currentNode,
                        ExpectedRunRevision = expectedRunRevision,
                        Traceparent = traceparent,
                        Tracestate = tracestate,
                        Input = input,
                    };
                    ((IJsonOnDeserialized)cmd).OnDeserialized();
                    parsed = cmd;
                    return true;
                }

                if (reader.TokenType != JsonTokenType.PropertyName)
                {
                    return false;
                }

                if (reader.ValueTextEquals("protocolVersion"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    protocolVersion = reader.ValueTextEquals("1.0"u8) ? "1.0" : reader.GetString();
                }
                else if (reader.ValueTextEquals("kind"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    kind = reader.ValueTextEquals("continue"u8) ? "continue" : reader.GetString();
                }
                else if (reader.ValueTextEquals("invocationId"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    invocationId = reader.GetString();
                }
                else if (reader.ValueTextEquals("workId"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    workId = reader.GetString();
                }
                else if (reader.ValueTextEquals("effectScope"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    effectScope = reader.GetString();
                }
                else if (reader.ValueTextEquals("leaseToken"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    leaseToken = reader.GetString();
                }
                else if (reader.ValueTextEquals("generation"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out generation))
                    {
                        return false;
                    }

                    hasGeneration = true;
                }
                else if (reader.ValueTextEquals("attempt"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out attempt))
                    {
                        return false;
                    }

                    hasAttempt = true;
                }
                else if (reader.ValueTextEquals("jobName"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    jobName = reader.GetString();
                }
                else if (reader.ValueTextEquals("jobVersion"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out jobVersion))
                    {
                        return false;
                    }

                    hasJobVersion = true;
                }
                else if (reader.ValueTextEquals("operationKey"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    operationKey = reader.GetString();
                }
                else if (reader.ValueTextEquals("deadlineUtc"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    deadlineUtc = reader.GetString();
                }
                else if (reader.ValueTextEquals("currentNode"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    currentNode = reader.GetString();
                }
                else if (reader.ValueTextEquals("expectedRunRevision"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out expectedRunRevision))
                    {
                        return false;
                    }

                    hasExpectedRevision = true;
                }
                else if (reader.ValueTextEquals("traceparent"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    traceparent = reader.TokenType == JsonTokenType.Null
                        ? null
                        : reader.TokenType == JsonTokenType.String ? reader.GetString() : throw new JsonException();
                }
                else if (reader.ValueTextEquals("tracestate"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    tracestate = reader.TokenType == JsonTokenType.Null
                        ? null
                        : reader.TokenType == JsonTokenType.String ? reader.GetString() : throw new JsonException();
                }
                else if (reader.ValueTextEquals("input"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    input = JsonElement.ParseValue(ref reader);
                }
                else
                {
                    return false;
                }
            }

            return false;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    internal static Uri BuildServerCallbackUri(Uri serverBaseUri, string serverApiPrefix, string endpoint)
    {
        ArgumentNullException.ThrowIfNull(serverBaseUri);
        string baseStr = serverBaseUri.AbsoluteUri;
        if (!baseStr.EndsWith('/'))
        {
            baseStr += "/";
        }

        string prefix = string.IsNullOrWhiteSpace(serverApiPrefix) ? "bifrost/v1" : serverApiPrefix.Trim().Trim('/');
        string cleanEndpoint = endpoint.TrimStart('/');
        return new Uri(new Uri(baseStr, UriKind.Absolute), $"{prefix}/{cleanEndpoint}");
    }

    private static async ValueTask<BindingEvaluateResultV1> EvaluateSingleBindingItemAsync(
        BindingEvaluateItemV1 item,
        BifrostHandlerRegistry registry,
        WorkflowStateUpcasterChain upcasterChain,
        CancellationToken cancellationToken)
    {
        if (item.EvaluateKind == BindingEvaluateKindV1.UpcastAndPrepare && item.CurrentState is not null)
        {
            BifrostHandlerRegistry.RegisteredWorkflowEntry? targetWf = null;
            if (!string.IsNullOrWhiteSpace(item.WorkflowName) &&
                item.WorkflowVersion is { } wfVer &&
                registry.TryGetWorkflow(item.WorkflowName, wfVer, out var resolvedWf))
            {
                targetWf = resolvedWf;
            }

            int? effectiveTargetVersion = item.TargetSchemaVersion ?? targetWf?.StateSchemaVersion;
            StateEnvelopeV1 upcast = upcasterChain.UpcastToVersion(item.CurrentState, effectiveTargetVersion);
            if (targetWf is not null)
            {
                var adjustedItem = new BindingEvaluateItemV1
                {
                    ItemId = item.ItemId,
                    EvaluateKind = item.EvaluateKind,
                    BindingId = item.BindingId,
                    WorkflowName = item.WorkflowName,
                    WorkflowVersion = item.WorkflowVersion,
                    CurrentNode = item.CurrentNode,
                    ExpectedRunRevision = item.ExpectedRunRevision,
                    CurrentState = upcast,
                    TargetSchemaVersion = effectiveTargetVersion,
                    Arguments = item.Arguments,
                    LoopIterations = item.LoopIterations,
                    EvaluatedAtUtc = item.EvaluatedAtUtc,
                };
                return await targetWf.Evaluator(adjustedItem, cancellationToken);
            }

            return new BindingEvaluateResultV1
            {
                ItemId = item.ItemId,
                Succeeded = true,
                Continuation = new SpeculativeContinuationV1
                {
                    ExpectedRunRevision = item.ExpectedRunRevision ?? 0,
                    NextState = upcast,
                    NextNode = item.CurrentNode,
                    LoopIterations = item.LoopIterations ?? new Dictionary<string, int>(StringComparer.Ordinal),
                },
            };
        }

        if (!string.IsNullOrWhiteSpace(item.WorkflowName) &&
            item.WorkflowVersion is { } version &&
            registry.TryGetWorkflow(item.WorkflowName, version, out var registered))
        {
            return await registered.Evaluator(item, cancellationToken);
        }

        if (!string.IsNullOrWhiteSpace(item.BindingId) &&
            registry.TryGetBindingEvaluator(item.BindingId, out var bindingEvaluator))
        {
            return await bindingEvaluator(item, cancellationToken);
        }

        return new BindingEvaluateResultV1
        {
            ItemId = item.ItemId,
            Succeeded = false,
            ErrorCode = "UnregisteredBindingTarget",
            ErrorMessage = $"No evaluator is registered for item '{item.ItemId}' ({item.EvaluateKind}).",
        };
    }

    private static async Task RunPeriodicHeartbeatsAsync(
        PeriodicTimer timer,
        HandlerAttemptContext attemptContext,
        CancellationToken cancellationToken)
    {
        try
        {
            while (await timer.WaitForNextTickAsync(cancellationToken))
            {
                await attemptContext.WriteStreamFrameAsync(
                    new StepHeartbeatFrameV1
                    {
                        ObservedAtUtc = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                        ProgressDetail = "alive",
                    },
                    cancellationToken);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
    }

    private static async ValueTask<IResult?> VerifyInboundTransportAsync(
        HttpContext http,
        BifrostHandlerSdkOptions options,
        TimeProvider clock)
    {
        DateTimeOffset nowUtc = clock.GetUtcNow();
        if (options.RequireClientCertificate)
        {
            var cert = await http.Connection.GetClientCertificateAsync(http.RequestAborted);
            var verdict = BifrostHandlerTransportSecurity.VerifyClientCertificate(
                cert,
                nowUtc,
                (IReadOnlySet<string>)options.AllowedClientCertificateThumbprints,
                (IReadOnlySet<string>)options.AllowedClientCertificateSubjects);
            if (verdict == TransportAuthVerdict.Unauthorized)
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
            }

            if (verdict == TransportAuthVerdict.Forbidden)
            {
                return Results.StatusCode(StatusCodes.Status403Forbidden);
            }
        }

        if (!options.TransportSigningKey.IsEmpty)
        {
            http.Request.EnableBuffering();
            byte[] bodyBytes;
            using (var ms = new MemoryStream())
            {
                await http.Request.Body.CopyToAsync(ms, http.RequestAborted);
                bodyBytes = ms.ToArray();
            }

            http.Request.Body.Position = 0;
            string pathAndQuery = string.Concat(http.Request.PathBase.ToUriComponent(), http.Request.Path.ToUriComponent(), http.Request.QueryString.ToUriComponent());
            if (string.IsNullOrEmpty(pathAndQuery))
            {
                pathAndQuery = "/";
            }

            string? tsHeader = http.Request.Headers[BifrostHandlerTransportSecurity.TimestampHeaderName].ToString();
            string? sigHeader = http.Request.Headers[BifrostHandlerTransportSecurity.SignatureHeaderName].ToString();
            string? keyIdHeader = http.Request.Headers[BifrostHandlerTransportSecurity.KeyIdHeaderName].ToString();
            bool valid = BifrostHandlerTransportSecurity.TrySelectVerificationKey(
                    options.TransportSigningKey,
                    options.TransportSigningKeyId,
                    (IReadOnlyDictionary<string, ReadOnlyMemory<byte>>)options.TransportVerificationKeys,
                    keyIdHeader,
                    out var verificationKey) &&
                BifrostHandlerTransportSecurity.TryVerifySignature(
                    verificationKey.Span,
                    tsHeader,
                    sigHeader,
                    http.Request.Method,
                    pathAndQuery,
                    bodyBytes,
                    nowUtc,
                    options.SignatureReplayWindow);
            if (!valid)
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
            }
        }

        return null;
    }

    private static HttpClient CreateHttp2Client(BifrostHandlerSdkOptions options, TimeProvider? timeProvider)
    {
        HttpMessageHandler handler;
        if (options.ServerHttpMessageHandlerFactory is not null)
        {
            handler = options.ServerHttpMessageHandlerFactory();
            for (HttpMessageHandler? current = handler; current is not null; current = (current as DelegatingHandler)?.InnerHandler)
            {
                switch (current)
                {
                    case SocketsHttpHandler { AllowAutoRedirect: true } custom:
                        custom.AllowAutoRedirect = false;
                        break;
                    case HttpClientHandler { AllowAutoRedirect: true } custom:
                        custom.AllowAutoRedirect = false;
                        break;
                }
            }
        }
        else
        {
            var sockets = new SocketsHttpHandler
            {
                AllowAutoRedirect = false,
                EnableMultipleHttp2Connections = true,
                PooledConnectionIdleTimeout = TimeSpan.FromMinutes(5),
            };
            if (options.ClientCertificate is not null)
            {
                sockets.SslOptions.ClientCertificates ??= [];
                sockets.SslOptions.ClientCertificates.Add(options.ClientCertificate);
            }

            handler = sockets;
        }

        if (!options.TransportSigningKey.IsEmpty)
        {
            handler = new BifrostTransportSigningHandler(handler, options.TransportSigningKey, timeProvider)
            {
                SigningKeyId = options.TransportSigningKeyId,
            };
        }

        return new HttpClient(handler, disposeHandler: true)
        {
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
    }

    internal sealed class ServerCallbackHttpClientHolder(HttpClient client) : IDisposable
    {
        public HttpClient Client { get; } = client;

        public void Dispose() => this.Client.Dispose();
    }

    private sealed class HandlerDeploymentSelfRegistrationHostedService(
        BifrostHandlerSdkOptions options,
        ServerCallbackHttpClientHolder clientHolder,
        IServiceProvider serviceProvider,
        IHostApplicationLifetime? lifetime = null,
        ILogger<HandlerDeploymentSelfRegistrationHostedService>? logger = null) : IHostedService, IDisposable
    {
        private readonly CancellationTokenSource shutdownCts = new();
        private Task? deferredTask;

        public async Task StartAsync(CancellationToken cancellationToken)
        {
            if (!options.AutoRegisterDeployment || options.ServerBaseUri is null || options.AdvertiseBaseUri is null)
            {
                return;
            }

            var addresses = serviceProvider.GetService<IServer>()?.Features.Get<IServerAddressesFeature>()?.Addresses;
            if (addresses is { Count: > 0 })
            {
                await this.RegisterWithRetryAsync(cancellationToken);
                return;
            }

            if (lifetime is not null)
            {
                lifetime.ApplicationStarted.Register(() =>
                {
                    this.deferredTask = this.RegisterWithRetryAsync(this.shutdownCts.Token);
                });
            }
        }

        public async Task StopAsync(CancellationToken cancellationToken)
        {
            await this.shutdownCts.CancelAsync();
            if (this.deferredTask is not null)
            {
                try
                {
                    await this.deferredTask.WaitAsync(cancellationToken);
                }
                catch (OperationCanceledException)
                {
                }
            }
        }

        public void Dispose() => this.shutdownCts.Dispose();

        private async Task RegisterWithRetryAsync(CancellationToken cancellationToken)
        {
            Uri targetUri = BuildServerCallbackUri(options.ServerBaseUri!, options.ServerApiPrefix, "deployments");
            byte[] payload = JsonSerializer.SerializeToUtf8Bytes(
                new
                {
                    deploymentId = options.DeploymentName,
                    baseUri = options.AdvertiseBaseUri,
                },
                WireOptions);

            TimeSpan delay = TimeSpan.FromMilliseconds(150);
            for (int attempt = 1; attempt <= 8; attempt++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                try
                {
                    using var request = new HttpRequestMessage(HttpMethod.Post, targetUri)
                    {
                        Version = HttpVersion.Version20,
                        VersionPolicy = HttpVersionPolicy.RequestVersionExact,
                        Content = new ByteArrayContent(payload),
                    };
                    request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
                    request.Headers.TryAddWithoutValidation("X-Bifrost-Tenant", options.RegistrationTenant);
                    if (!string.IsNullOrWhiteSpace(options.RegistrationBearerToken))
                    {
                        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", options.RegistrationBearerToken);
                    }

                    using var response = await clientHolder.Client.SendAsync(request, cancellationToken);
                    if (response.IsSuccessStatusCode)
                    {
                        return;
                    }

                    if ((int)response.StatusCode is >= 400 and < 500 && response.StatusCode != HttpStatusCode.RequestTimeout)
                    {
                        string detail = await response.Content.ReadAsStringAsync(cancellationToken);
                        throw new InvalidOperationException(
                            $"Startup deployment self-registration for '{options.DeploymentName}' failed with HTTP {(int)response.StatusCode}: {detail}");
                    }
                }
                catch (HttpRequestException error) when (attempt < 8)
                {
                    logger?.LogWarning(
                        error,
                        "Transient HTTP error during startup deployment self-registration for '{DeploymentName}' (attempt {Attempt}/8).",
                        options.DeploymentName,
                        attempt);
                }

                await Task.Delay(delay, cancellationToken);
                delay = TimeSpan.FromMilliseconds(Math.Min(2_000, delay.TotalMilliseconds * 2));
            }

            throw new InvalidOperationException(
                $"Startup deployment self-registration for '{options.DeploymentName}' to '{targetUri}' exhausted 8 attempts.");
        }
    }

    internal static void WriteNdjsonFrameToPipe(PipeWriter writer, StepStreamFrameV1 frame)
    {
        if (!TryWriteFastCompletedFrameToPipe(writer, frame))
        {
            WriteJsonToPipe(writer, frame, SdkWireJson.StepStreamFrameV1);
        }

        Span<byte> nl = writer.GetSpan(1);
        nl[0] = (byte)'\n';
        writer.Advance(1);
    }

    private static bool TryWriteFastCompletedFrameToPipe(PipeWriter pipeWriter, StepStreamFrameV1 frame)
    {
        if (frame is not StepCompletedFrameV1 completed ||
            completed.InferenceEvidence is not null ||
            completed.ResultDigest is not null ||
            completed.Outcome is not (StepAttemptOutcomeKindV1.Succeeded or StepAttemptOutcomeKindV1.Failed) ||
            (completed.Result is not null and not JsonElement) ||
            (completed.ResultSchemaId is not null && string.IsNullOrWhiteSpace(completed.ResultSchemaId)) ||
            (completed.FailureCode is not null && string.IsNullOrWhiteSpace(completed.FailureCode)))
        {
            return false;
        }

        JsonElement nextStatePayload = default;
        JsonElement nextDispatchRequest = default;
        if (completed.SpeculativeContinuation is { } cont)
        {
            if (cont.SleepDurationMs is not null ||
                cont.ChildStart is not null ||
                cont.TerminalEmission is not null ||
                (cont.NextNode is not null && string.IsNullOrWhiteSpace(cont.NextNode)) ||
                cont.LoopIterations is null ||
                cont.NextState is not { Encoding: "inline", Digest.Length: >= 71, Payload: JsonElement stEl } ||
                string.IsNullOrWhiteSpace(cont.NextState.SchemaId))
            {
                return false;
            }

            nextStatePayload = stEl;
            if (cont.NextDispatch is { } disp)
            {
                if (disp.Request is not JsonElement reqEl ||
                    string.IsNullOrWhiteSpace(disp.JobName) ||
                    string.IsNullOrWhiteSpace(disp.RequestSchemaId) ||
                    string.IsNullOrWhiteSpace(disp.OperationKey) ||
                    string.IsNullOrWhiteSpace(disp.DeadlineUtc) ||
                    (disp.FairnessKey is not null && string.IsNullOrWhiteSpace(disp.FairnessKey)) ||
                    (disp.Pool is not null && string.IsNullOrWhiteSpace(disp.Pool)))
                {
                    return false;
                }

                nextDispatchRequest = reqEl;
            }
        }

        Utf8JsonWriter? writer = reusableJsonWriter;
        reusableJsonWriter = null;
        if (writer is null)
        {
            writer = new Utf8JsonWriter(pipeWriter);
        }
        else
        {
            writer.Reset(pipeWriter);
        }

        try
        {
            writer.WriteStartObject();
            writer.WriteString("kind"u8, "completed"u8);
            writer.WriteString("outcome"u8, completed.Outcome == StepAttemptOutcomeKindV1.Succeeded ? "succeeded"u8 : "failed"u8);
            if (completed.Result is JsonElement { ValueKind: not JsonValueKind.Undefined } resEl)
            {
                writer.WritePropertyName("result"u8);
                resEl.WriteTo(writer);
            }

            if (completed.ResultSchemaId is not null)
            {
                writer.WriteString("resultSchemaId"u8, completed.ResultSchemaId);
            }

            if (completed.FailureCode is not null)
            {
                writer.WriteString("failureCode"u8, completed.FailureCode);
            }

            if (completed.FailureMessage is not null)
            {
                writer.WriteString("failureMessage"u8, completed.FailureMessage);
            }

            if (completed.Retryable is { } retryable)
            {
                writer.WriteBoolean("retryable"u8, retryable);
            }

            if (completed.SpeculativeContinuation is { } spec)
            {
                var st = spec.NextState;
                writer.WritePropertyName("speculativeContinuation"u8);
                writer.WriteStartObject();
                writer.WriteNumber("expectedRunRevision"u8, spec.ExpectedRunRevision);

                writer.WritePropertyName("nextState"u8);
                writer.WriteStartObject();
                writer.WriteString("schemaId"u8, st.SchemaId);
                writer.WriteNumber("schemaVersion"u8, st.SchemaVersion);
                writer.WriteString("digest"u8, st.Digest);
                writer.WriteString("encoding"u8, "inline"u8);
                writer.WriteNumber("maxInlineBytes"u8, st.MaxInlineBytes);
                writer.WritePropertyName("payload"u8);
                nextStatePayload.WriteTo(writer);
                writer.WriteEndObject();

                if (spec.NextNode is not null)
                {
                    writer.WriteString("nextNode"u8, spec.NextNode);
                }

                writer.WritePropertyName("loopIterations"u8);
                writer.WriteStartObject();
                foreach (var kv in spec.LoopIterations)
                {
                    writer.WriteNumber(kv.Key, kv.Value);
                }

                writer.WriteEndObject();

                if (spec.NextDispatch is { } staged)
                {
                    writer.WritePropertyName("nextDispatch"u8);
                    writer.WriteStartObject();
                    writer.WriteString("jobName"u8, staged.JobName);
                    writer.WriteNumber("jobVersion"u8, staged.JobVersion);
                    writer.WritePropertyName("request"u8);
                    nextDispatchRequest.WriteTo(writer);
                    writer.WriteString("requestSchemaId"u8, staged.RequestSchemaId);
                    writer.WriteString("operationKey"u8, staged.OperationKey);
                    writer.WriteString("deadlineUtc"u8, staged.DeadlineUtc);
                    if (staged.FairnessKey is not null)
                    {
                        writer.WriteString("fairnessKey"u8, staged.FairnessKey);
                    }

                    if (staged.Pool is not null)
                    {
                        writer.WriteString("pool"u8, staged.Pool);
                    }

                    writer.WriteEndObject();
                }

                writer.WriteEndObject();
            }

            writer.WriteEndObject();
            writer.Flush();
            return true;
        }
        finally
        {
            writer.Reset();
            reusableJsonWriter = writer;
        }
    }

    private static void WriteBindingBatchResponseToPipe(PipeWriter pipeWriter, BindingEvaluateResultV1[] results)
    {
        if (TryWriteFastBindingBatchResponse(pipeWriter, results))
        {
            return;
        }

        WriteJsonToPipe(
            pipeWriter,
            new BindingEvaluateBatchResponseV1
            {
                ProtocolVersion = "1.0",
                Results = results,
            },
            SdkWireJson.BindingEvaluateBatchResponseV1);
    }

    private static bool TryWriteFastBindingBatchResponse(PipeWriter pipeWriter, BindingEvaluateResultV1[] results)
    {
        for (int i = 0; i < results.Length; i++)
        {
            var r = results[i];
            if (r is null ||
                string.IsNullOrWhiteSpace(r.ItemId) ||
                r.Output is not null ||
                r.FairnessKey is not null ||
                r.OperationKey is not null ||
                (r.ErrorCode is not null && string.IsNullOrWhiteSpace(r.ErrorCode)))
            {
                return false;
            }

            if (r.Continuation is { } cont)
            {
                if (cont.SleepDurationMs is not null ||
                    cont.ChildStart is not null ||
                    cont.TerminalEmission is not null ||
                    (cont.NextNode is not null && string.IsNullOrWhiteSpace(cont.NextNode)) ||
                    cont.LoopIterations is null ||
                    cont.NextState is not { Encoding: "inline", Digest.Length: >= 71, Payload: JsonElement } ||
                    string.IsNullOrWhiteSpace(cont.NextState.SchemaId))
                {
                    return false;
                }

                if (cont.NextDispatch is { } disp)
                {
                    if (disp.Request is not JsonElement ||
                        string.IsNullOrWhiteSpace(disp.JobName) ||
                        string.IsNullOrWhiteSpace(disp.RequestSchemaId) ||
                        string.IsNullOrWhiteSpace(disp.OperationKey) ||
                        string.IsNullOrWhiteSpace(disp.DeadlineUtc) ||
                        (disp.FairnessKey is not null && string.IsNullOrWhiteSpace(disp.FairnessKey)) ||
                        (disp.Pool is not null && string.IsNullOrWhiteSpace(disp.Pool)))
                    {
                        return false;
                    }
                }
            }
        }

        Utf8JsonWriter? writer = reusableJsonWriter;
        reusableJsonWriter = null;
        if (writer is null)
        {
            writer = new Utf8JsonWriter(pipeWriter);
        }
        else
        {
            writer.Reset(pipeWriter);
        }

        try
        {
            writer.WriteStartObject();
            writer.WriteString("protocolVersion"u8, "1.0"u8);
            writer.WritePropertyName("results"u8);
            writer.WriteStartArray();
            for (int i = 0; i < results.Length; i++)
            {
                var r = results[i];
                writer.WriteStartObject();
                writer.WriteString("itemId"u8, r.ItemId);
                writer.WriteBoolean("succeeded"u8, r.Succeeded);
                if (r.Continuation is { } spec)
                {
                    var st = spec.NextState;
                    var stEl = (JsonElement)st.Payload!;
                    writer.WritePropertyName("continuation"u8);
                    writer.WriteStartObject();
                    writer.WriteNumber("expectedRunRevision"u8, spec.ExpectedRunRevision);

                    writer.WritePropertyName("nextState"u8);
                    writer.WriteStartObject();
                    writer.WriteString("schemaId"u8, st.SchemaId);
                    writer.WriteNumber("schemaVersion"u8, st.SchemaVersion);
                    writer.WriteString("digest"u8, st.Digest);
                    writer.WriteString("encoding"u8, "inline"u8);
                    writer.WriteNumber("maxInlineBytes"u8, st.MaxInlineBytes);
                    writer.WritePropertyName("payload"u8);
                    stEl.WriteTo(writer);
                    writer.WriteEndObject();

                    if (spec.NextNode is not null)
                    {
                        writer.WriteString("nextNode"u8, spec.NextNode);
                    }

                    writer.WritePropertyName("loopIterations"u8);
                    writer.WriteStartObject();
                    foreach (var kv in spec.LoopIterations)
                    {
                        writer.WriteNumber(kv.Key, kv.Value);
                    }

                    writer.WriteEndObject();

                    if (spec.NextDispatch is { } staged)
                    {
                        var reqEl = (JsonElement)staged.Request!;
                        writer.WritePropertyName("nextDispatch"u8);
                        writer.WriteStartObject();
                        writer.WriteString("jobName"u8, staged.JobName);
                        writer.WriteNumber("jobVersion"u8, staged.JobVersion);
                        writer.WritePropertyName("request"u8);
                        reqEl.WriteTo(writer);
                        writer.WriteString("requestSchemaId"u8, staged.RequestSchemaId);
                        writer.WriteString("operationKey"u8, staged.OperationKey);
                        writer.WriteString("deadlineUtc"u8, staged.DeadlineUtc);
                        if (staged.FairnessKey is not null)
                        {
                            writer.WriteString("fairnessKey"u8, staged.FairnessKey);
                        }

                        if (staged.Pool is not null)
                        {
                            writer.WriteString("pool"u8, staged.Pool);
                        }

                        writer.WriteEndObject();
                    }

                    writer.WriteEndObject();
                }

                if (r.ErrorCode is not null)
                {
                    writer.WriteString("errorCode"u8, r.ErrorCode);
                }

                if (r.ErrorMessage is not null)
                {
                    writer.WriteString("errorMessage"u8, r.ErrorMessage);
                }

                writer.WriteEndObject();
            }

            writer.WriteEndArray();
            writer.WriteEndObject();
            writer.Flush();
            return true;
        }
        finally
        {
            writer.Reset();
            reusableJsonWriter = writer;
        }
    }

    private static void WriteJsonToPipe<T>(PipeWriter writer, T value, JsonTypeInfo<T> typeInfo)
    {
        Utf8JsonWriter? jsonWriter = reusableJsonWriter;
        reusableJsonWriter = null;
        if (jsonWriter is null)
        {
            jsonWriter = new Utf8JsonWriter(writer);
        }
        else
        {
            jsonWriter.Reset(writer);
        }

        try
        {
            JsonSerializer.Serialize(jsonWriter, value, typeInfo);
            jsonWriter.Flush();
        }
        finally
        {
            jsonWriter.Reset();
            reusableJsonWriter = jsonWriter;
        }
    }

    private static async ValueTask<StepExecuteRequestV1?> ReadStepExecuteRequestAsync(
        HttpContext http,
        CancellationToken cancellationToken)
    {
        try
        {
            PipeReader reader = http.Request.BodyReader;
            while (true)
            {
                ReadResult read = await reader.ReadAsync(cancellationToken);
                ReadOnlySequence<byte> buffer = read.Buffer;
                if (read.IsCompleted)
                {
                    if (buffer.IsEmpty)
                    {
                        reader.AdvanceTo(buffer.End);
                        return null;
                    }

                    if (buffer.IsSingleSegment)
                    {
                        ReadOnlySpan<byte> span = buffer.FirstSpan;
                        if (!span.StartsWith(Utf8Bom))
                        {
                            try
                            {
                                return TryReadFastStepExecuteRequest(span, out var fast)
                                    ? fast
                                    : JsonSerializer.Deserialize(span, SdkWireJson.StepExecuteRequestV1);
                            }
                            finally
                            {
                                reader.AdvanceTo(buffer.End);
                            }
                        }
                    }

                    reader.AdvanceTo(buffer.Start);
                    return await DeserializeStreamWithBomSupportAsync(reader, SdkWireJson.StepExecuteRequestV1, cancellationToken);
                }

                if (!buffer.IsSingleSegment || (buffer.Length >= 3 && buffer.FirstSpan.StartsWith(Utf8Bom)))
                {
                    reader.AdvanceTo(buffer.Start);
                    return await DeserializeStreamWithBomSupportAsync(reader, SdkWireJson.StepExecuteRequestV1, cancellationToken);
                }

                reader.AdvanceTo(buffer.Start, buffer.End);
            }
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static async ValueTask<BindingEvaluateBatchRequestV1?> ReadBindingBatchRequestAsync(
        HttpContext http,
        CancellationToken cancellationToken)
    {
        try
        {
            PipeReader reader = http.Request.BodyReader;
            while (true)
            {
                ReadResult read = await reader.ReadAsync(cancellationToken);
                ReadOnlySequence<byte> buffer = read.Buffer;
                if (read.IsCompleted)
                {
                    if (buffer.IsEmpty)
                    {
                        reader.AdvanceTo(buffer.End);
                        return null;
                    }

                    if (buffer.IsSingleSegment)
                    {
                        ReadOnlySpan<byte> span = buffer.FirstSpan;
                        if (!span.StartsWith(Utf8Bom))
                        {
                            try
                            {
                                return TryReadFastBindingBatchRequest(span, out var fast)
                                    ? fast
                                    : JsonSerializer.Deserialize(span, SdkWireJson.BindingEvaluateBatchRequestV1);
                            }
                            finally
                            {
                                reader.AdvanceTo(buffer.End);
                            }
                        }
                    }

                    reader.AdvanceTo(buffer.Start);
                    return await DeserializeStreamWithBomSupportAsync(reader, SdkWireJson.BindingEvaluateBatchRequestV1, cancellationToken);
                }

                if (!buffer.IsSingleSegment || (buffer.Length >= 3 && buffer.FirstSpan.StartsWith(Utf8Bom)))
                {
                    reader.AdvanceTo(buffer.Start);
                    return await DeserializeStreamWithBomSupportAsync(reader, SdkWireJson.BindingEvaluateBatchRequestV1, cancellationToken);
                }

                reader.AdvanceTo(buffer.Start, buffer.End);
            }
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static bool TryReadFastStepExecuteRequest(ReadOnlySpan<byte> utf8, out StepExecuteRequestV1? parsed)
    {
        parsed = null;
        try
        {
            var reader = new Utf8JsonReader(utf8, isFinalBlock: true, state: default);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                return false;
            }

            string? protocolVersion = null;
            string? tenant = null;
            string? invocationId = null;
            string? workId = null;
            string? effectScope = null;
            string? leaseToken = null;
            bool hasGeneration = false;
            int generation = 0;
            bool hasAttempt = false;
            int attempt = 0;
            string? jobName = null;
            bool hasJobVersion = false;
            int jobVersion = 0;
            string? operationKey = null;
            string? deadlineUtc = null;
            string? traceparent = null;
            string? tracestate = null;
            bool hasInput = false;
            object? input = null;
            StepContinuationContextV1? continuationContext = null;

            while (reader.Read())
            {
                if (reader.TokenType == JsonTokenType.EndObject)
                {
                    if (reader.Read() ||
                        protocolVersion is null ||
                        tenant is null ||
                        invocationId is null ||
                        workId is null ||
                        effectScope is null ||
                        leaseToken is null ||
                        !hasGeneration ||
                        !hasAttempt ||
                        jobName is null ||
                        !hasJobVersion ||
                        operationKey is null ||
                        deadlineUtc is null ||
                        !hasInput)
                    {
                        return false;
                    }

                    var req = new StepExecuteRequestV1
                    {
                        ProtocolVersion = protocolVersion,
                        Tenant = tenant,
                        InvocationId = invocationId,
                        WorkId = workId,
                        EffectScope = effectScope,
                        LeaseToken = leaseToken,
                        Generation = generation,
                        Attempt = attempt,
                        JobName = jobName,
                        JobVersion = jobVersion,
                        OperationKey = operationKey,
                        DeadlineUtc = deadlineUtc,
                        Traceparent = traceparent,
                        Tracestate = tracestate,
                        Input = input,
                        ContinuationContext = continuationContext,
                    };
                    ((IJsonOnDeserialized)req).OnDeserialized();
                    parsed = req;
                    return true;
                }

                if (reader.TokenType != JsonTokenType.PropertyName)
                {
                    return false;
                }

                if (reader.ValueTextEquals("protocolVersion"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    protocolVersion = reader.ValueTextEquals("1.0"u8) ? "1.0" : reader.GetString();
                }
                else if (reader.ValueTextEquals("tenant"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    tenant = reader.GetString();
                }
                else if (reader.ValueTextEquals("invocationId"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    invocationId = reader.GetString();
                }
                else if (reader.ValueTextEquals("workId"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    workId = reader.GetString();
                }
                else if (reader.ValueTextEquals("effectScope"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    effectScope = reader.GetString();
                }
                else if (reader.ValueTextEquals("leaseToken"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    leaseToken = reader.GetString();
                }
                else if (reader.ValueTextEquals("generation"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out generation))
                    {
                        return false;
                    }

                    hasGeneration = true;
                }
                else if (reader.ValueTextEquals("attempt"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out attempt))
                    {
                        return false;
                    }

                    hasAttempt = true;
                }
                else if (reader.ValueTextEquals("jobName"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    jobName = reader.GetString();
                }
                else if (reader.ValueTextEquals("jobVersion"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out jobVersion))
                    {
                        return false;
                    }

                    hasJobVersion = true;
                }
                else if (reader.ValueTextEquals("operationKey"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    operationKey = reader.GetString();
                }
                else if (reader.ValueTextEquals("deadlineUtc"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    deadlineUtc = reader.GetString();
                }
                else if (reader.ValueTextEquals("traceparent"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    if (reader.TokenType == JsonTokenType.Null)
                    {
                        traceparent = null;
                    }
                    else if (reader.TokenType == JsonTokenType.String)
                    {
                        traceparent = reader.GetString();
                    }
                    else
                    {
                        return false;
                    }
                }
                else if (reader.ValueTextEquals("tracestate"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    if (reader.TokenType == JsonTokenType.Null)
                    {
                        tracestate = null;
                    }
                    else if (reader.TokenType == JsonTokenType.String)
                    {
                        tracestate = reader.GetString();
                    }
                    else
                    {
                        return false;
                    }
                }
                else if (reader.ValueTextEquals("input"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    input = reader.TokenType == JsonTokenType.Null ? null : JsonElement.ParseValue(ref reader);
                    hasInput = true;
                }
                else if (reader.ValueTextEquals("continuationContext"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    if (reader.TokenType == JsonTokenType.Null)
                    {
                        continuationContext = null;
                    }
                    else if (!TryReadFastContinuationContext(ref reader, out continuationContext))
                    {
                        return false;
                    }
                }
                else
                {
                    return false;
                }
            }

            return false;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static bool TryReadFastContinuationContext(ref Utf8JsonReader reader, out StepContinuationContextV1? context)
    {
        context = null;
        if (reader.TokenType != JsonTokenType.StartObject)
        {
            return false;
        }

        string? workflowName = null;
        bool hasWorkflowVersion = false;
        int workflowVersion = 0;
        string? scope = null;
        string? deploymentId = null;
        string? graphDigest = null;
        string? currentNode = null;
        bool hasExpectedRev = false;
        int expectedRunRevision = 0;
        StateEnvelopeV1? currentState = null;
        IReadOnlyDictionary<string, int>? loopIterations = null;

        while (reader.Read())
        {
            if (reader.TokenType == JsonTokenType.EndObject)
            {
                if (workflowName is null ||
                    !hasWorkflowVersion ||
                    scope is null ||
                    deploymentId is null ||
                    graphDigest is null ||
                    currentNode is null ||
                    !hasExpectedRev ||
                    currentState is null ||
                    loopIterations is null)
                {
                    return false;
                }

                var parsed = new StepContinuationContextV1
                {
                    WorkflowName = workflowName,
                    WorkflowVersion = workflowVersion,
                    Scope = scope,
                    DeploymentId = deploymentId,
                    GraphDigest = graphDigest,
                    CurrentNode = currentNode,
                    ExpectedRunRevision = expectedRunRevision,
                    CurrentState = currentState,
                    LoopIterations = loopIterations,
                };
                ((IJsonOnDeserialized)parsed).OnDeserialized();
                context = parsed;
                return true;
            }

            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                return false;
            }

            if (reader.ValueTextEquals("workflowName"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                {
                    return false;
                }

                workflowName = reader.GetString();
            }
            else if (reader.ValueTextEquals("workflowVersion"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out workflowVersion))
                {
                    return false;
                }

                hasWorkflowVersion = true;
            }
            else if (reader.ValueTextEquals("scope"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                {
                    return false;
                }

                scope = reader.GetString();
            }
            else if (reader.ValueTextEquals("deploymentId"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                {
                    return false;
                }

                deploymentId = reader.GetString();
            }
            else if (reader.ValueTextEquals("graphDigest"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                {
                    return false;
                }

                graphDigest = reader.GetString();
            }
            else if (reader.ValueTextEquals("currentNode"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                {
                    return false;
                }

                currentNode = reader.GetString();
            }
            else if (reader.ValueTextEquals("expectedRunRevision"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out expectedRunRevision))
                {
                    return false;
                }

                hasExpectedRev = true;
            }
            else if (reader.ValueTextEquals("currentState"u8))
            {
                if (!reader.Read() || !TryReadFastStateEnvelope(ref reader, out currentState))
                {
                    return false;
                }
            }
            else if (reader.ValueTextEquals("loopIterations"u8))
            {
                if (!reader.Read() || !TryReadFastLoops(ref reader, out loopIterations))
                {
                    return false;
                }
            }
            else
            {
                return false;
            }
        }

        return false;
    }

    private static bool TryReadFastBindingBatchRequest(ReadOnlySpan<byte> utf8, out BindingEvaluateBatchRequestV1? request)
    {
        request = null;
        try
        {
            var reader = new Utf8JsonReader(utf8, isFinalBlock: true, state: default);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                return false;
            }

            string? protocolVersion = null;
            string? deploymentId = null;
            string? graphDigest = null;
            List<BindingEvaluateItemV1>? items = null;

            while (reader.Read())
            {
                if (reader.TokenType == JsonTokenType.EndObject)
                {
                    if (reader.Read() || protocolVersion is null || deploymentId is null || graphDigest is null || items is null)
                    {
                        return false;
                    }

                    var parsed = new BindingEvaluateBatchRequestV1
                    {
                        ProtocolVersion = protocolVersion,
                        DeploymentId = deploymentId,
                        GraphDigest = graphDigest,
                        Items = items,
                    };
                    ((IJsonOnDeserialized)parsed).OnDeserialized();
                    request = parsed;
                    return true;
                }

                if (reader.TokenType != JsonTokenType.PropertyName)
                {
                    return false;
                }

                if (reader.ValueTextEquals("protocolVersion"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    protocolVersion = reader.ValueTextEquals("1.0"u8) ? "1.0" : reader.GetString();
                }
                else if (reader.ValueTextEquals("deploymentId"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    deploymentId = reader.GetString();
                }
                else if (reader.ValueTextEquals("graphDigest"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    graphDigest = reader.GetString();
                }
                else if (reader.ValueTextEquals("items"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.StartArray)
                    {
                        return false;
                    }

                    items = new List<BindingEvaluateItemV1>(8);
                    while (reader.Read())
                    {
                        if (reader.TokenType == JsonTokenType.EndArray)
                        {
                            break;
                        }

                        if (!TryReadFastBindingItem(ref reader, out var item))
                        {
                            return false;
                        }

                        items.Add(item!);
                    }
                }
                else
                {
                    return false;
                }
            }

            return false;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static bool TryReadFastBindingItem(ref Utf8JsonReader reader, out BindingEvaluateItemV1? item)
    {
        item = null;
        if (reader.TokenType != JsonTokenType.StartObject)
        {
            return false;
        }

        string? itemId = null;
        bool hasEvaluateKind = false;
        BindingEvaluateKindV1 evaluateKind = default;
        string? workflowName = null;
        int? workflowVersion = null;
        int? expectedRunRevision = null;
        StateEnvelopeV1? currentState = null;
        bool hasArguments = false;
        IReadOnlyDictionary<string, int>? loopIterations = null;
        string? evaluatedAtUtc = null;

        while (reader.Read())
        {
            if (reader.TokenType == JsonTokenType.EndObject)
            {
                if (itemId is null || !hasEvaluateKind || !hasArguments || evaluatedAtUtc is null)
                {
                    return false;
                }

                var parsed = new BindingEvaluateItemV1
                {
                    ItemId = itemId,
                    EvaluateKind = evaluateKind,
                    WorkflowName = workflowName,
                    WorkflowVersion = workflowVersion,
                    ExpectedRunRevision = expectedRunRevision,
                    CurrentState = currentState,
                    Arguments = SharedEmptyArguments,
                    LoopIterations = loopIterations,
                    EvaluatedAtUtc = evaluatedAtUtc,
                };
                ((IJsonOnDeserialized)parsed).OnDeserialized();
                item = parsed;
                return true;
            }

            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                return false;
            }

            if (reader.ValueTextEquals("itemId"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                {
                    return false;
                }

                itemId = reader.GetString();
            }
            else if (reader.ValueTextEquals("evaluateKind"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.String || !reader.ValueTextEquals("workflow_start"u8))
                {
                    return false;
                }

                evaluateKind = BindingEvaluateKindV1.WorkflowStart;
                hasEvaluateKind = true;
            }
            else if (reader.ValueTextEquals("workflowName"u8))
            {
                if (!reader.Read())
                {
                    return false;
                }

                if (reader.TokenType == JsonTokenType.Null)
                {
                    workflowName = null;
                }
                else if (reader.TokenType == JsonTokenType.String)
                {
                    workflowName = reader.GetString();
                }
                else
                {
                    return false;
                }
            }
            else if (reader.ValueTextEquals("workflowVersion"u8))
            {
                if (!reader.Read())
                {
                    return false;
                }

                if (reader.TokenType == JsonTokenType.Null)
                {
                    workflowVersion = null;
                }
                else if (reader.TokenType == JsonTokenType.Number && reader.TryGetInt32(out int wfVer))
                {
                    workflowVersion = wfVer;
                }
                else
                {
                    return false;
                }
            }
            else if (reader.ValueTextEquals("expectedRunRevision"u8))
            {
                if (!reader.Read())
                {
                    return false;
                }

                if (reader.TokenType == JsonTokenType.Null)
                {
                    expectedRunRevision = null;
                }
                else if (reader.TokenType == JsonTokenType.Number && reader.TryGetInt32(out int expRev))
                {
                    expectedRunRevision = expRev;
                }
                else
                {
                    return false;
                }
            }
            else if (reader.ValueTextEquals("currentState"u8))
            {
                if (!reader.Read())
                {
                    return false;
                }

                if (reader.TokenType == JsonTokenType.Null)
                {
                    currentState = null;
                }
                else if (!TryReadFastStateEnvelope(ref reader, out currentState))
                {
                    return false;
                }
            }
            else if (reader.ValueTextEquals("arguments"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.StartArray)
                {
                    return false;
                }

                if (!reader.Read() || reader.TokenType != JsonTokenType.EndArray)
                {
                    return false;
                }

                hasArguments = true;
            }
            else if (reader.ValueTextEquals("loopIterations"u8))
            {
                if (!reader.Read())
                {
                    return false;
                }

                if (reader.TokenType == JsonTokenType.Null)
                {
                    loopIterations = null;
                }
                else if (!TryReadFastLoops(ref reader, out loopIterations))
                {
                    return false;
                }
            }
            else if (reader.ValueTextEquals("evaluatedAtUtc"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                {
                    return false;
                }

                evaluatedAtUtc = reader.GetString();
            }
            else
            {
                return false;
            }
        }

        return false;
    }

    private static bool TryReadFastStateEnvelope(ref Utf8JsonReader reader, out StateEnvelopeV1? envelope)
    {
        envelope = null;
        if (reader.TokenType != JsonTokenType.StartObject)
        {
            return false;
        }

        string? schemaId = null;
        bool hasSchemaVersion = false;
        int schemaVersion = 0;
        string? digest = null;
        string? encoding = null;
        bool hasMaxInlineBytes = false;
        int maxInlineBytes = 0;
        bool hasPayload = false;
        object? payload = null;

        while (reader.Read())
        {
            if (reader.TokenType == JsonTokenType.EndObject)
            {
                if (schemaId is null || !hasSchemaVersion || digest is null || encoding is null || !hasMaxInlineBytes || !hasPayload)
                {
                    return false;
                }

                var parsed = new StateEnvelopeV1
                {
                    SchemaId = schemaId,
                    SchemaVersion = schemaVersion,
                    Digest = digest,
                    Encoding = encoding,
                    MaxInlineBytes = maxInlineBytes,
                    Payload = payload,
                };
                ((IJsonOnDeserialized)parsed).OnDeserialized();
                envelope = parsed;
                return true;
            }

            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                return false;
            }

            if (reader.ValueTextEquals("schemaId"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                {
                    return false;
                }

                schemaId = reader.GetString();
            }
            else if (reader.ValueTextEquals("schemaVersion"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out schemaVersion))
                {
                    return false;
                }

                hasSchemaVersion = true;
            }
            else if (reader.ValueTextEquals("digest"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                {
                    return false;
                }

                digest = reader.GetString();
            }
            else if (reader.ValueTextEquals("encoding"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                {
                    return false;
                }

                encoding = reader.ValueTextEquals("inline"u8) ? "inline" : reader.GetString();
            }
            else if (reader.ValueTextEquals("maxInlineBytes"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out maxInlineBytes))
                {
                    return false;
                }

                hasMaxInlineBytes = true;
            }
            else if (reader.ValueTextEquals("payload"u8))
            {
                if (!reader.Read())
                {
                    return false;
                }

                payload = reader.TokenType == JsonTokenType.Null ? null : JsonElement.ParseValue(ref reader);
                hasPayload = true;
            }
            else
            {
                return false;
            }
        }

        return false;
    }

    private static bool TryReadFastLoops(ref Utf8JsonReader reader, out IReadOnlyDictionary<string, int>? loops)
    {
        loops = null;
        if (reader.TokenType != JsonTokenType.StartObject)
        {
            return false;
        }

        Dictionary<string, int>? dict = null;
        while (reader.Read())
        {
            if (reader.TokenType == JsonTokenType.EndObject)
            {
                loops = dict is null ? SharedEmptyLoops : dict;
                return true;
            }

            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                return false;
            }

            string key = reader.GetString()!;
            if (!reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out int val))
            {
                return false;
            }

            dict ??= new Dictionary<string, int>(StringComparer.Ordinal);
            dict[key] = val;
        }

        return false;
    }

    private static async ValueTask<T?> ReadJsonBodyAsync<T>(
        HttpContext http,
        JsonTypeInfo<T> typeInfo,
        CancellationToken cancellationToken)
    {
        try
        {
            PipeReader reader = http.Request.BodyReader;
            while (true)
            {
                ReadResult read = await reader.ReadAsync(cancellationToken);
                ReadOnlySequence<byte> buffer = read.Buffer;
                if (read.IsCompleted)
                {
                    if (buffer.IsEmpty)
                    {
                        reader.AdvanceTo(buffer.End);
                        return default;
                    }

                    if (buffer.IsSingleSegment)
                    {
                        ReadOnlySpan<byte> span = buffer.FirstSpan;
                        if (!span.StartsWith(Utf8Bom))
                        {
                            try
                            {
                                return JsonSerializer.Deserialize(span, typeInfo);
                            }
                            finally
                            {
                                reader.AdvanceTo(buffer.End);
                            }
                        }
                    }

                    reader.AdvanceTo(buffer.Start);
                    return await DeserializeStreamWithBomSupportAsync(reader, typeInfo, cancellationToken);
                }

                if (!buffer.IsSingleSegment || (buffer.Length >= 3 && buffer.FirstSpan.StartsWith(Utf8Bom)))
                {
                    reader.AdvanceTo(buffer.Start);
                    return await DeserializeStreamWithBomSupportAsync(reader, typeInfo, cancellationToken);
                }

                reader.AdvanceTo(buffer.Start, buffer.End);
            }
        }
        catch (JsonException)
        {
            return default;
        }
    }

    private static async ValueTask<T?> DeserializeStreamWithBomSupportAsync<T>(
        PipeReader reader,
        JsonTypeInfo<T> typeInfo,
        CancellationToken cancellationToken)
    {
        try
        {
            Stream rawStream = reader.AsStream();
            byte[] prefix = new byte[3];
            int totalRead = 0;
            while (totalRead < 3)
            {
                int n = await rawStream.ReadAsync(prefix.AsMemory(totalRead, 3 - totalRead), cancellationToken);
                if (n == 0)
                {
                    break;
                }

                totalRead += n;
            }

            if (totalRead == 0)
            {
                return default;
            }

            if (totalRead == 3 && prefix.AsSpan().SequenceEqual(Utf8Bom))
            {
                return await JsonSerializer.DeserializeAsync(rawStream, typeInfo, cancellationToken);
            }

            await using var combined = new PrefixedReadStream(prefix, totalRead, rawStream);
            return await JsonSerializer.DeserializeAsync(combined, typeInfo, cancellationToken);
        }
        catch (JsonException)
        {
            return default;
        }
    }

    private sealed class PrefixedReadStream(byte[] prefix, int prefixLength, Stream inner) : Stream
    {
        private int prefixOffset;

        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count) =>
            this.Read(buffer.AsSpan(offset, count));

        public override int Read(Span<byte> buffer)
        {
            if (this.prefixOffset < prefixLength)
            {
                int copy = Math.Min(buffer.Length, prefixLength - this.prefixOffset);
                prefix.AsSpan(this.prefixOffset, copy).CopyTo(buffer);
                this.prefixOffset += copy;
                return copy;
            }

            return inner.Read(buffer);
        }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (this.prefixOffset < prefixLength)
            {
                int copy = Math.Min(buffer.Length, prefixLength - this.prefixOffset);
                prefix.AsMemory(this.prefixOffset, copy).CopyTo(buffer);
                this.prefixOffset += copy;
                return ValueTask.FromResult(copy);
            }

            return inner.ReadAsync(buffer, cancellationToken);
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}

internal static class SdkWireJson
{
    internal static readonly JsonSerializerOptions Options = CreateOptions();

    internal static readonly JsonTypeInfo<StepExecuteRequestV1> StepExecuteRequestV1 =
        (JsonTypeInfo<StepExecuteRequestV1>)Options.GetTypeInfo(typeof(StepExecuteRequestV1));

    internal static readonly JsonTypeInfo<StepSessionContinueV1> StepSessionContinueV1 =
        (JsonTypeInfo<StepSessionContinueV1>)Options.GetTypeInfo(typeof(StepSessionContinueV1));

    internal static readonly JsonTypeInfo<StepStreamFrameV1> StepStreamFrameV1 =
        (JsonTypeInfo<StepStreamFrameV1>)Options.GetTypeInfo(typeof(StepStreamFrameV1));

    internal static readonly JsonTypeInfo<BindingEvaluateBatchRequestV1> BindingEvaluateBatchRequestV1 =
        (JsonTypeInfo<BindingEvaluateBatchRequestV1>)Options.GetTypeInfo(typeof(BindingEvaluateBatchRequestV1));

    internal static readonly JsonTypeInfo<BindingEvaluateBatchResponseV1> BindingEvaluateBatchResponseV1 =
        (JsonTypeInfo<BindingEvaluateBatchResponseV1>)Options.GetTypeInfo(typeof(BindingEvaluateBatchResponseV1));

    internal static readonly JsonTypeInfo<HandlerDiscoveryManifestV1> HandlerDiscoveryManifestV1 =
        (JsonTypeInfo<HandlerDiscoveryManifestV1>)Options.GetTypeInfo(typeof(HandlerDiscoveryManifestV1));

    private static JsonSerializerOptions CreateOptions()
    {
        var options = new JsonSerializerOptions(ContractsJson.Options)
        {
            WriteIndented = false,
            TypeInfoResolver = JsonTypeInfoResolver.Combine(
                SdkWireJsonContext.Default,
                ContractsJson.Options.TypeInfoResolver ?? new DefaultJsonTypeInfoResolver()),
        };
        return options;
    }
}

[JsonSourceGenerationOptions(
    GenerationMode = JsonSourceGenerationMode.Metadata,
    WriteIndented = false,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    RespectNullableAnnotations = true)]
[JsonSerializable(typeof(StepExecuteRequestV1))]
[JsonSerializable(typeof(StepSessionContinueV1))]
[JsonSerializable(typeof(StepStreamFrameV1))]
[JsonSerializable(typeof(StepCompletedFrameV1))]
[JsonSerializable(typeof(StepHeartbeatFrameV1))]
[JsonSerializable(typeof(StepMemoFrameV1))]
[JsonSerializable(typeof(StepYieldFrameV1))]
[JsonSerializable(typeof(BindingEvaluateBatchRequestV1))]
[JsonSerializable(typeof(BindingEvaluateBatchResponseV1))]
[JsonSerializable(typeof(BindingEvaluateItemV1))]
[JsonSerializable(typeof(BindingEvaluateResultV1))]
[JsonSerializable(typeof(BindingEvaluateResultV1[]))]
[JsonSerializable(typeof(SpeculativeContinuationV1))]
[JsonSerializable(typeof(StagedDispatchIntentV1))]
[JsonSerializable(typeof(StateEnvelopeV1))]
[JsonSerializable(typeof(StepContinuationContextV1))]
[JsonSerializable(typeof(HandlerMemoEntryV1))]
[JsonSerializable(typeof(WorkflowInferenceEvidenceV1))]
[JsonSerializable(typeof(OperationCallbackRequestV1))]
[JsonSerializable(typeof(OperationCallbackResponseV1))]
[JsonSerializable(typeof(EffectAuthorizeRequestV1))]
[JsonSerializable(typeof(EffectAuthorizeResponseV1))]
[JsonSerializable(typeof(EffectObserveRequestV1))]
[JsonSerializable(typeof(EffectObserveResponseV1))]
[JsonSerializable(typeof(HandlerDiscoveryManifestV1))]
[JsonSerializable(typeof(HandlerWorkflowStartDescriptorV1))]
[JsonSerializable(typeof(Dictionary<string, int>))]
[JsonSerializable(typeof(JsonElement))]
internal sealed partial class SdkWireJsonContext : JsonSerializerContext;
