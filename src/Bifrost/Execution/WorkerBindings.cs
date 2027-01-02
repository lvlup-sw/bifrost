using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Collections;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Execution;

/// <summary>A typed binding to a portable job version and its input and result schemas.</summary>
public sealed record TypedJob<TRequest, TResult>
{
    /// <summary>Creates a handle for a compiled or imported declaration.</summary>
    public TypedJob(VersionedKey key, Schema<TRequest> input, Schema<TResult> result)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(result);
        Key = key;
        Input = input;
        Result = result;
    }

    /// <summary>The portable versioned job key.</summary>
    public VersionedKey Key { get; }

    /// <summary>The portable and CLR input schema.</summary>
    public Schema<TRequest> Input { get; }

    /// <summary>The portable and CLR result schema.</summary>
    public Schema<TResult> Result { get; }

    /// <summary>Converts an authoring handle into a runtime binding.</summary>
    internal static TypedJob<TRequest, TResult> From(JobBuilder<TRequest, TResult> job)
    {
        ArgumentNullException.ThrowIfNull(job);
        return new(job.Key, job.Input, job.Result);
    }
}

// Only a supervised local launch carries this fence. Never serialize it in a worker request.
internal sealed record JobAttemptFence(
    Continuation.DispatchAddress Address, Guid WorkId, Guid LeaseId, Guid LaunchId, Guid EffectId);

/// <summary>The trusted identity supplied to a typed job handler for one attempt.</summary>
/// <param name="Tenant">The authorized tenant.</param>
/// <param name="InvocationId">The persisted or locally assigned dispatch visit.</param>
/// <param name="AttemptId">The distinct attempt or lease identity.</param>
/// <param name="EffectId">The effect identity that can survive another authorized attempt.</param>
/// <param name="Operation">The original operation key.</param>
public sealed record JobAttemptContext(
    string Tenant, Guid InvocationId, Guid AttemptId, Guid EffectId, OperationKey Operation)
{
    /// <summary>Admission metadata for a producer, schedule or operator replacement, when supplied by the dispatcher.</summary>
    public DurableSubmittedWork? SubmittedWork { get; init; }

    /// <summary>The previous completed launch for an explicitly authorized resume callback.</summary>
    public Guid? PreviousYield { get; init; }

    /// <summary>The durable counters and original external horizon, when supplied by the issuing dispatcher.</summary>
    public DurableAttemptProgress? DurableProgress { get; init; }

    internal LocalResultSnapshot? ResultSnapshot { get; init; }

    internal JobAttemptFence? Fence { get; init; }

    /// <summary>The allocation identity, when the dispatcher or worker host supplies it.</summary>
    public Guid WorkId { get; init; }

    /// <summary>The immutable activation that selected this attempt, absent on legacy work.</summary>
    public string? ActivationId { get; init; }

    /// <summary>The immutable worker implementation and reader digests expected by the admitted visit.</summary>
    public ActivatedJobExecutable? Executable { get; init; }

    // Keep one reference per attempt. A metered scope already owns the original memoizer.
    private readonly object? replay;

    /// <summary>Optional durable or in-process step memoizer preserving sub-step outcomes across retries of <see cref="EffectId"/>.</summary>
    [System.Text.Json.Serialization.JsonIgnore]
    public IAttemptStepMemoizer? StepMemoizer
    {
        get => this.replay is IAttemptOperations operations ? operations.Memoizer : (IAttemptStepMemoizer?)this.replay;
        init => this.replay = value;
    }

    internal IAttemptOperations? Operations
    {
        get => this.replay as IAttemptOperations;
        init => this.replay = value;
    }

    /// <summary>Charges one start for a single supplier call and replays the committed result on retry.</summary>
    /// <remarks>Keep redirects and transport retries outside the callback. Reuse a step key only with the same supplier and schema.</remarks>
    public ValueTask<T> RunAsync<T>(string stepKey, OperationDependency dependency, JsonTypeInfo<T> typeInfo,
        Func<CancellationToken, ValueTask<T>> action, string schemaId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stepKey);
        ArgumentNullException.ThrowIfNull(dependency);
        ArgumentNullException.ThrowIfNull(typeInfo);
        ArgumentNullException.ThrowIfNull(action);
        ArgumentException.ThrowIfNullOrWhiteSpace(schemaId);
        if (this.Operations is null || this.StepMemoizer is null)
        {
            throw new InvalidOperationException("Metered operations require an authorized dispatcher and replay support.");
        }

        return this.Operations.RunAsync(this, stepKey, dependency, typeInfo, action, schemaId, cancellationToken);
    }

    /// <summary>Executes <paramref name="action"/> once per <paramref name="stepKey"/> under this attempt's <see cref="EffectId"/> and replays the stored result on retry.</summary>
    public ValueTask<T> RunAsync<T>(
        string stepKey,
        JsonTypeInfo<T> typeInfo,
        Func<CancellationToken, ValueTask<T>> action,
        string? schemaId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stepKey);
        ArgumentNullException.ThrowIfNull(typeInfo);
        ArgumentNullException.ThrowIfNull(action);
        if (this.StepMemoizer is null)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return action(cancellationToken);
        }

        var key = new AttemptStepKey(this.Tenant, this.EffectId.ToString("N"), stepKey);
        return AttemptStepMemoizerRunner.RunAsync(this.StepMemoizer, key, typeInfo, action, schemaId, cancellationToken);
    }
}

/// <summary>The authority that admitted this work item.</summary>
public enum DurableSubmissionSource
{
    /// <summary>An immediate producer delivery.</summary>
    Immediate = 0,

    /// <summary>A recorded schedule occurrence.</summary>
    Schedule = 1,

    /// <summary>An authorized operator replacement.</summary>
    Rerun = 2,
}

/// <summary>The persisted delivery envelope supplied to an authorized isolated job handler.</summary>
public sealed record DurableSubmittedWork(string Tenant, string? Subkey, string DeliveryKey, string HandlerId, int HandlerVersion,
    PoolWorkClass WorkClass, DateTimeOffset? AdmissionDeadline, DateTimeOffset? NotBefore, string? Dependency,
    int MaximumFailures, bool ReplayExpiredClaims, TimeSpan? ExternalLifetime, bool RetainDependencyPermit)
{
    /// <summary>The operator decision that admitted this replacement, when present.</summary>
    public Guid? RerunDecisionId { get; init; }

    /// <summary>The admission source of the current work item, preserved across its attempts.</summary>
    [System.Text.Json.Serialization.JsonIgnore]
    public DurableSubmissionSource Source
    {
        get
        {
            if (this.RerunDecisionId.HasValue)
            {
                return DurableSubmissionSource.Rerun;
            }

            return this.ScheduleKey is not null ? DurableSubmissionSource.Schedule : DurableSubmissionSource.Immediate;
        }
    }

    /// <summary>The trusted schedule key for a scheduled delivery.</summary>
    public string? ScheduleKey { get; init; }

    /// <summary>Whether the original recorded schedule finalizes capacity rejection.</summary>
    public bool FinalizeOnFull { get; init; }
}

/// <summary>The dispatcher-recorded counters at issuance of an isolated handler invocation.</summary>
public sealed record DurableAttemptProgress(long Attempt, int FailureCount, long WaitCount, DateTimeOffset? ExternalDeadline);

/// <summary>Registers implementations against the independent worker role manifest.</summary>
public sealed class WorkerBindings
{
    private readonly WorkerManifest manifest;
    private readonly ActivationManifest? activation;
    private readonly ImmutableDictionary<VersionedKey, WorkerJobContract> contracts;
    private readonly Dictionary<VersionedKey, HandlerBinding> handlers = [];

    /// <summary>Starts worker registration and checks its expected graph digest and capabilities.</summary>
    public WorkerBindings(
        WorkerManifest manifest, string expectedDigest, IReadOnlySet<string>? capabilities = null)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        ExecutionRole.Require(manifest.Header, ServiceRole.Worker, expectedDigest, capabilities);
        this.manifest = manifest;
        contracts = manifest.Jobs.ToImmutableDictionary(job => job.Key);
    }

    /// <summary>Requires the worker's deployed executable digests to match the selected graph activation.</summary>
    /// <remarks>
    /// A legacy worker manifest carries the digest of the graph of the activation. A format 4 worker manifest carries the
    /// digest of its own contracts (task 2.5), which the activation manifest checked when it was made, so it serves each
    /// activation whose executables are its jobs.
    /// </remarks>
    public WorkerBindings(WorkerManifest manifest, string expectedDigest, ActivationManifest activation,
        IEnumerable<ActivatedJobExecutable> deployed, IReadOnlySet<string>? capabilities = null) : this(manifest, expectedDigest, capabilities)
    {
        ArgumentNullException.ThrowIfNull(activation);
        ArgumentNullException.ThrowIfNull(deployed);
        var implementations = deployed.ToArray();
        if ((activation.GraphDigest != manifest.Header.GraphDigest && !manifest.HasContractScopedDigest) || activation.Service != manifest.Header.ServiceKey
            || implementations.Length != contracts.Count
            || implementations.Select(item => item.Job).Distinct().Count() != contracts.Count
            || implementations.Any((owner: this, activation), static (state, item) => !state.owner.contracts.ContainsKey(item.Job) || item != state.activation.GetExecutable(item.Job)))
        {
            throw new ArgumentException("The loaded worker implementations do not match the pinned activation.", nameof(deployed));
        }

        this.activation = activation;
    }

    /// <summary>Registers a single named handler with the exact job version and schema signature.</summary>
    public WorkerBindings Bind<TRequest, TResult>(
        TypedJob<TRequest, TResult> job,
        string handlerBinding,
        Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler)
        => this.BindLocal(job, handlerBinding, handler, null);

    /// <summary>Registers a metered handler that can safely run again after a quota wait.</summary>
    /// <remarks>Use stable step keys for all effects. Re-entry starts at the beginning of the handler
    /// with the same effect identity and does not count as a failed attempt.</remarks>
    public WorkerBindings BindResumable<TRequest, TResult>(
        TypedJob<TRequest, TResult> job,
        string handlerBinding,
        Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler)
        => this.BindLocal(job, handlerBinding, handler, null, resumable: true);

    /// <summary>Registers a batch handler. Metered batches must be safe to re-enter with the same membership.</summary>
    public WorkerBindings AddBatchHandler<T, TResult>(TypedJob<T, TResult> job, string handlerBinding,
        Func<JobAttemptContext, BatchRequest<T>, CancellationToken, ValueTask<ImmutableArray<BatchOutcome<TResult>>>> handler)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(handler);
        var contract = contracts[job.Key];
        var batch = new BatchHandler<T, TResult>(handler);
        return this.BindLocal(LocalBatchWork<T>.Job(job), handlerBinding, batch.InvokeAsync, null,
            resumable: !contract.OperationDependencies.IsDefaultOrEmpty, batch: true);
    }

    private sealed class BatchHandler<T, TResult>(
        Func<JobAttemptContext, BatchRequest<T>, CancellationToken, ValueTask<ImmutableArray<BatchOutcome<TResult>>>> handler)
    {
        internal ValueTask<ImmutableArray<BatchOutcome<TResult>>> InvokeAsync(
            JobAttemptContext context, LocalBatchWork<T> work, CancellationToken token)
        {
            var batch = work.Begin();
            return batch.Members.IsEmpty ? ValueTask.FromResult(ImmutableArray<BatchOutcome<TResult>>.Empty)
                : handler(context, batch, token);
        }
    }

    internal WorkerBindings BindLocal<TRequest, TResult>(TypedJob<TRequest, TResult> job, string handlerBinding,
        Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler, LocalHandlerRetry? retry, bool resumable = false, bool batch = false)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(handler);
        if (!contracts.TryGetValue(job.Key, out var contract) ||
            !StringComparer.Ordinal.Equals(contract.Handler.Id, handlerBinding) ||
            !StringComparer.Ordinal.Equals(contract.InputSchema, job.Input.Id) ||
            !StringComparer.Ordinal.Equals(contract.ResultSchema, job.Result.Id) ||
            contract.Handler.InputSchemas.Length != 1 ||
            !StringComparer.Ordinal.Equals(contract.Handler.InputSchemas[0], job.Input.Id) ||
            !StringComparer.Ordinal.Equals(contract.Handler.OutputSchema, job.Result.Id))
        {
            throw new InvalidOperationException("The named handler does not match the job contract in the worker manifest.");
        }

        if (batch != (contract.Batch is not null) ||
            (batch && !manifest.Header.RequiredCapabilities.Contains(BatchPolicy.Capability)) ||
            (contract.Batch?.FlushBeforeDeadline > TimeSpan.Zero && !manifest.Header.RequiredCapabilities.Contains(BatchPolicy.DeadlineCapability)))
            throw new InvalidOperationException("Batch jobs require an explicit batch handler and matching capability.");

        if (resumable != !contract.OperationDependencies.IsDefaultOrEmpty)
        {
            throw new InvalidOperationException("Use BindResumable for metered jobs and Bind for ordinary jobs.");
        }

        if (!handlers.TryAdd(job.Key, new HandlerBinding<TRequest, TResult>(job, handler) { Retry = retry }))
        {
            throw new InvalidOperationException("The worker already has a handler for this job version.");
        }

        return this;
    }

    /// <summary>Freezes the named bindings after checking for missing handlers.</summary>
    public BoundWorker Build() => this.Build(null);

    internal BoundWorker Build(IReadOnlySet<VersionedKey>? trusted)
    {
        if (trusted is null ? handlers.Count != contracts.Count : !trusted.SetEquals(handlers.Keys))
        {
            var required = trusted is null ? contracts.Keys : trusted.AsEnumerable();
            var missing = required.Where(key => !handlers.ContainsKey(key));
            throw new InvalidOperationException($"Missing worker handler(s): {string.Join(", ", missing.Select(key => $"{key.Name}@{key.Version}"))}.");
        }

        return new BoundWorker(manifest, handlers.ToFrozenDictionary(), activation);
    }
}

/// <summary>An immutable worker role with typed attempt invocation.</summary>
public sealed class BoundWorker
{
    private readonly FrozenDictionary<VersionedKey, HandlerBinding> handlers;
    private readonly ActivationManifest? activation;

    internal BoundWorker(WorkerManifest manifest, FrozenDictionary<VersionedKey, HandlerBinding> handlers, ActivationManifest? activation)
    {
        Manifest = manifest;
        this.handlers = handlers;
        this.activation = activation;
    }

    /// <summary>The compatible worker manifest used to register these handlers.</summary>
    public WorkerManifest Manifest { get; }

    /// <summary>Runs one typed handler attempt; callers own selection and outcome commitment.</summary>
    public ValueTask<TResult> InvokeAsync<TRequest, TResult>(
        TypedJob<TRequest, TResult> job, JobAttemptContext context, TRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        cancellationToken.ThrowIfCancellationRequested();
        RequireActivation(job, context.ActivationId, context.Executable);
        return Resolve(job)(context, request, cancellationToken);
    }

    /// <summary>Adapts a named typed handler to JSON with caller-supplied, trim-safe metadata.</summary>
    public Func<JobAttemptContext, JsonElement, CancellationToken, ValueTask<JsonElement>> CreateJsonInvoker<TRequest, TResult>(
        TypedJob<TRequest, TResult> job, JsonTypeInfo<TRequest> input, JsonTypeInfo<TResult> result)
    {
        if (activation is not null)
        {
            throw new InvalidOperationException("An activated worker requires its pinned input and result reader identities.");
        }

        return CreateInvoker(job, input, result);
    }

    /// <summary>Adapts an activated handler using the exact registered schema readers.</summary>
    public Func<JobAttemptContext, JsonElement, CancellationToken, ValueTask<JsonElement>> CreateJsonInvoker<TRequest, TResult>(
        TypedJob<TRequest, TResult> job, JsonTypeInfo<TRequest> input, JsonTypeInfo<TResult> result,
        string inputReaderDigest, string resultReaderDigest)
    {
        ArgumentNullException.ThrowIfNull(job);
        if (activation?.GetExecutable(job.Key) is not { } expected ||
            expected.InputReaderDigest != inputReaderDigest || expected.ResultReaderDigest != resultReaderDigest)
        {
            throw new InvalidOperationException("The requested schema readers do not match the pinned job activation.");
        }

        return CreateInvoker(job, input, result);
    }

    private Func<JobAttemptContext, JsonElement, CancellationToken, ValueTask<JsonElement>> CreateInvoker<TRequest, TResult>(
        TypedJob<TRequest, TResult> job, JsonTypeInfo<TRequest> input, JsonTypeInfo<TResult> result)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(result);
        return new JsonInvoker<TRequest, TResult>(this, job, input, result, Resolve(job)).InvokeAsync;
    }

    private sealed class JsonInvoker<TRequest, TResult>(
        BoundWorker worker,
        TypedJob<TRequest, TResult> job,
        JsonTypeInfo<TRequest> input,
        JsonTypeInfo<TResult> result,
        Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler)
    {
        internal async ValueTask<JsonElement> InvokeAsync(
            JobAttemptContext context, JsonElement payload, CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(context);
            cancellationToken.ThrowIfCancellationRequested();
            worker.RequireActivation(job, context.ActivationId, context.Executable);
            var output = await handler(context, payload.Deserialize(input)!, cancellationToken);
            cancellationToken.ThrowIfCancellationRequested();
            return JsonSerializer.SerializeToElement(output, result);
        }
    }

    internal void RequireActivation<TRequest, TResult>(TypedJob<TRequest, TResult> job, string? activationId, ActivatedJobExecutable? executable)
    {
        ArgumentNullException.ThrowIfNull(job);
        if (activationId != activation?.Identity
            || executable != activation?.GetExecutable(job.Key))
        {
            throw new InvalidOperationException("The attempt belongs to a different executable or schema reader activation.");
        }
    }

    internal LocalDispatchRequest<T> ApplyBudget<T>(VersionedKey job, LocalDispatchRequest<T> request)
    {
        if (handlers[job].Retry is not { } retry)
        {
            return request;
        }

        return request with
        {
            HandlerRetry = retry,
            AttemptTimeout = request.AttemptTimeout is { } shorter && shorter < retry.Budget ? shorter : retry.Budget,
        };
    }

    internal Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> Resolve<TRequest, TResult>(
        TypedJob<TRequest, TResult> job)
    {
        ArgumentNullException.ThrowIfNull(job);
        if (!handlers.TryGetValue(job.Key, out var bound) ||
            bound is not HandlerBinding<TRequest, TResult> typed ||
            !StringComparer.Ordinal.Equals(typed.Job.Input.Id, job.Input.Id) ||
            !StringComparer.Ordinal.Equals(typed.Job.Result.Id, job.Result.Id))
        {
            throw new InvalidOperationException("No typed handler matches the requested job version and schemas.");
        }

        return typed.Handler;
    }
}

internal abstract record HandlerBinding
{
    internal LocalHandlerRetry? Retry { get; init; }
}

internal sealed record HandlerBinding<TRequest, TResult>(
    TypedJob<TRequest, TResult> Job,
    Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> Handler) : HandlerBinding;

internal static class ExecutionRole
{
    internal static void Require(
        RoleManifestHeader header, ServiceRole role, string digest, IReadOnlySet<string>? capabilities)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(digest);
        if (RoleArtifacts.CheckCompatibility(header, role, ServiceCompiler.FormatVersion, digest) is { } diagnostic)
        {
            throw new InvalidOperationException(diagnostic.Message);
        }

        foreach (var required in header.RequiredCapabilities)
        {
            if (capabilities?.Contains(required, StringComparer.Ordinal) != true)
            {
                throw new NotSupportedException($"The {role} host has no registered capability '{required}'.");
            }
        }
    }
}
