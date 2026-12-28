using System.Buffers;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Contracts;
using Bifrost.Postgres;
using Npgsql;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow;

/// <summary>The trusted origin and activation settings retained with a standalone allocation.</summary>
public sealed record StandaloneOrigin(JobStartKeyV1 Key, string Actor, string ActivationManifest)
{
    /// <summary>The recorded schedule generation when its fenced occurrence issued this work.</summary>
    public ScheduledOrigin? Schedule { get; init; }
}

/// <summary>Immutable source authority for a journaled delivery.</summary>
public sealed record ScheduledOrigin(string Key, long Generation, bool RejectOnFull);

/// <summary>Stages application database writes for newly admitted work.</summary>
/// <param name="transaction">The active PostgreSQL transaction owned by Bifrost.</param>
/// <param name="receipt">The staged receipt, including the new work ID.</param>
/// <param name="cancellationToken">Cancels the operation before commit.</param>
/// <returns>Null to accept, or a rejection to roll back all admission and application writes.</returns>
/// <remarks>Use this transaction for all SQL. Do not commit, roll back, dispose, retain, or use it concurrently.
/// Keep network calls and other external effects outside the callback.</remarks>
public delegate ValueTask<JobStartResult.Rejected?> PostgresJobAdmissionEffect(
    NpgsqlTransaction transaction, ReceiptV1 receipt, CancellationToken cancellationToken);

/// <summary>Issues standalone work through the same PostgreSQL admission and lease authority as workflow visits.</summary>
public sealed partial class DurableStandaloneJobStore(
    WorkflowTransactions transactions, PostgresAllocator allocator, WorkflowActivationCatalog activations,
    DurableDispatchRoutes routes, IJobStartPolicy policy, IEnumerable<RemoteJobInput> inputs, VisitAndResultStore documents,
    NpgsqlDataSource database, DurableProducerCatalog catalog, DurableDispatcher dispatcher, TimeSpan admissionWindow) : IStandaloneJobStore
{
    private const int MaxWireEnvelopeBytes = 1_048_576;
    private const int FixedJobStartEnvelopeOverheadBytes = 103;
    private const long MaxSafeSequenceNumber = 9_007_199_254_740_991L;
    private static readonly JsonEncodedText TenantProperty = JsonEncodedText.Encode("tenant");
    private static readonly JsonEncodedText KindProperty = JsonEncodedText.Encode("kind");
    private static readonly JsonEncodedText ServiceProperty = JsonEncodedText.Encode("Service");
    private static readonly JsonEncodedText JobProperty = JsonEncodedText.Encode("Job");
    private static readonly JsonEncodedText VersionProperty = JsonEncodedText.Encode("Version");
    private static readonly JsonEncodedText DeliveryKeyProperty = JsonEncodedText.Encode("deliveryKey");

    [ThreadStatic]
    private static DeliveryIdWriterState? threadDeliveryIdState;

    private readonly Dictionary<JobKeyV1, RemoteJobInput> inputs = inputs.ToDictionary(input => input.Job);

    internal static Guid DeliveryId(string tenant, string kind, JobKeyV1 job, string deliveryKey)
    {
        string service = job.Service;
        string jobName = job.Job;
        long version = job.Version;

        var state = threadDeliveryIdState ??= new DeliveryIdWriterState();
        var writer = state.Prepare();
        writer.WriteStartObject();
        writer.WriteString(TenantProperty, tenant);
        writer.WriteString(KindProperty, kind);
        writer.WriteString(ServiceProperty, service);
        writer.WriteString(JobProperty, jobName);
        writer.WriteNumber(VersionProperty, version);
        writer.WriteString(DeliveryKeyProperty, deliveryKey);
        writer.WriteEndObject();
        writer.Flush();

        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(state.Buffer.WrittenSpan, hash);
        state.ResetAfterHash();
        return new Guid(hash[..16]);
    }

    internal static bool TrySerializeValidatedJobStartInput(JobStartV1? start, out byte[] inputBytes, out int wireByteLength)
    {
        inputBytes = [];
        wireByteLength = 0;
        if (start is null || start.SchemaVersion != 1 || start.Job is not { } jobKey)
        {
            return false;
        }

        if (!IsValidWireIdentifier(jobKey.Service) ||
            !IsValidWireIdentifier(jobKey.Job) ||
            jobKey.Version is < 1 or > MaxSafeSequenceNumber ||
            !IsValidWireIdentifier(start.DeliveryKey) ||
            !IsValidWireIdentifier(start.InputSchema) ||
            start.Input.ValueKind == JsonValueKind.Undefined)
        {
            return false;
        }

        int envelopeOverhead = FixedJobStartEnvelopeOverheadBytes
            + jobKey.Service.Length
            + jobKey.Job.Length
            + CountPositiveAsciiDigits(jobKey.Version)
            + start.DeliveryKey.Length
            + start.InputSchema.Length;
        int maxInputBytes = MaxWireEnvelopeBytes - envelopeOverhead;
        var state = threadDeliveryIdState ??= new DeliveryIdWriterState();
        var bufferWriter = state.BeginBoundedWrite(maxInputBytes, out var writer);
        try
        {
            start.Input.WriteTo(writer);
            writer.Flush();
            if (bufferWriter.Exceeded)
            {
                return false;
            }

            DurableOutcomeWriter.EnsureUniqueJsonProperties(bufferWriter.WrittenSpan, bufferWriter.WrittenMemory);
            wireByteLength = envelopeOverhead + bufferWriter.WrittenCount;
            inputBytes = bufferWriter.WrittenSpan.ToArray();
            return true;
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException)
        {
            return false;
        }
        finally
        {
            bufferWriter.Release();
        }
    }

    /// <inheritdoc />
    public ValueTask<JobStartResult> StartAsync(RemoteJobPrincipal principal, JobStartV1 start, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(start);
        return this.StartCoreAsync(principal, start, null, cancellationToken);
    }

    /// <summary>Starts a typed job and commits its admission with application writes in the same PostgreSQL transaction.</summary>
    /// <remarks>
    /// Bifrost opens and completes the transaction. The effect runs once per fresh admission attempt after Bifrost
    /// stages the allocation and receipt. A rejection, exception, or cancellation before commit rolls back both sets
    /// of writes. A retry after rollback can run the effect again. Replay of a retained receipt skips the effect.
    /// After an uncertain commit or lost response, retry with the same tenant, job, delivery key, and input.
    /// </remarks>
    public ValueTask<JobStartResult> StartJobWithEffectAsync<TRequest, TResult>(
        RemoteJobPrincipal principal, JobHandle<TRequest, TResult> job, TRequest request, string deliveryKey,
        JsonTypeInfo<TRequest> metadata, PostgresJobAdmissionEffect effect, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(metadata);
        ArgumentNullException.ThrowIfNull(effect);
        cancellationToken.ThrowIfCancellationRequested();

        JobStartV1 start;
        try
        {
            start = new(1, job.Key, deliveryKey, job.InputSchema, JsonSerializer.SerializeToElement(request, metadata));
        }
        catch (JsonException)
        {
            return ValueTask.FromResult<JobStartResult>(new JobStartResult.Rejected(JobStartFailure.InvalidRequest));
        }

        return this.StartCoreAsync(principal, start, effect, cancellationToken);
    }

    // An immediate submission without a cutoff uses the last finite PostgreSQL microsecond
    // representable by the .NET carrier.
    private async ValueTask<JobStartResult> StartCoreAsync(RemoteJobPrincipal principal, JobStartV1 start,
        PostgresJobAdmissionEffect? effect, CancellationToken cancellationToken)
    {
        if (await this.DenialAsync(principal, start.Job, JobStartOperation.Start, cancellationToken) is { } denied)
        {
            return denied;
        }

        if (!TrySerializeValidatedJobStartInput(start, out byte[] inputBytes, out _))
        {
            return new JobStartResult.Rejected(JobStartFailure.InvalidRequest);
        }

        var replayDenied = await this.DenialAsync(principal, start.Job, JobStartOperation.Read, cancellationToken);
        var key = new JobStartKeyV1(1, start.Job, start.DeliveryKey);
        var id = DeliveryId(principal.TenantId, "job", start.Job, start.DeliveryKey);
        string scope = $"standalone-{id:N}";
        try
        {
            return await transactions.ExecuteScopedAsync<JobStartResult>(ExecutionTransaction.Request, id, null,
                new RecoveryScope(principal.TenantId, scope), async (context, cancellationToken) =>
                {
                    var generation = await allocator.AdvanceGenerationAsync(context.Transaction, principal.TenantId, scope, 1, cancellationToken);
                    if (!generation.Active && await Supervisor.SqlSupervisorAndBatchStore.LoadBatchItemAsync(context, id, cancellationToken) is { } member)
                        return replayDenied ?? ReplayMember(member, principal, key, start);
                    var prior = await context.Documents.LoadAsync<WorkflowVisitDocument>(id, cancellationToken);
                    if (prior is not null)
                    {
                        if (replayDenied is not null)
                        {
                            return replayDenied;
                        }

                        var priorBytes = prior.Visit.Intent.InputBytes.AsSpan();
                        if (prior.Origin?.Key != key || prior.Visit.Intent.Run.Tenant != principal.TenantId ||
                            prior.Visit.Intent.InputSchema != start.InputSchema ||
                            (!priorBytes.SequenceEqual(inputBytes) &&
                             !JsonElement.DeepEquals(
                                 JsonSerializer.Deserialize(priorBytes, DurableDefaultJsonContext.Default.JsonElement),
                                 start.Input)))
                        {
                            return new JobStartResult.Rejected(JobStartFailure.Conflict);
                        }

                        return await this.ReplayAsync(context.Transaction, prior, cancellationToken);
                    }

                    var activation = activations.Current;
                    var compiled = catalog.Find(activation, start.Job);
                    if (!generation.Active) throw new AdmissionRejected(JobStartFailure.Expired);
                    if (activation.Manifest.Service != start.Job.Service || compiled is null ||
                        !this.inputs.TryGetValue(start.Job, out var input))
                    {
                        throw new AdmissionRejected(JobStartFailure.NotFound);
                    }

                    await using var clock = new NpgsqlCommand("select clock_timestamp()", context.Transaction.Connection, context.Transaction);
                    var now = new DateTimeOffset((DateTime)(await clock.ExecuteScalarAsync(cancellationToken))!);
                    var deadline = now.Add(admissionWindow);
                    var request = new JobRequestV1(1, start.Job, principal.TenantId, id.ToString("N"), scope, 1, start.InputSchema, start.Input, deadline);
                    if (compiled.InputSchema != start.InputSchema || !input.Accepts(request))
                    {
                        throw new AdmissionRejected(JobStartFailure.InvalidRequest);
                    }

                    var selected = routes.SelectSubmission(activation.Manifest.GraphDigest, compiled.Key, compiled.ResultSchema, inputBytes);
                    var retry = routes.Find(activation.Manifest.GraphDigest, compiled.Key)?.StandaloneRetry;
                    ProcessSelected(now, selected, ref retry, ref deadline);

                    var run = new WorkflowRunIdentity(principal.TenantId, scope, 1, new VersionedKey("standalone", 1),
                        activation.Manifest.GraphDigest) { ActivationId = activation.Manifest.Identity };
                    var intent = new DispatchIntent(run, "standalone", id, id, compiled.Key, compiled.InputSchema, compiled.ResultSchema,
                        scope, deadline, ImmutableCollectionsMarshal.AsImmutableArray(inputBytes))
                    {
                        Executable = activation.Manifest.GetExecutable(compiled.Key),
                        AuthoredRetry = retry,
                    };
                    var visit = routes.CreateVisit(intent) with { Origin = new(key, principal.ActorId, activation.Manifest.CanonicalJson) };
                    UpdateVisit(selected, ref visit);

                    if (visit.Route.Batch is { } batch)
                    {
                        await allocator.AdvanceGenerationAsync(context.Transaction, principal.TenantId, scope, BatchDeliveryFence, cancellationToken);
                        return await BufferAsync(context, visit, routes.BatchPolicyFor(intent.Run.GraphDigest, intent.Job)!,
                            routes.BatchCanReplay(intent.Run.GraphDigest, intent.Job),
                            batch, inputBytes, effect, cancellationToken);
                    }

                    var allocation = DurableDispatchRoutes.Request(visit);
                    var recorded = await allocator.RecordWorkflowIntentAsync(context.Transaction, allocation, visit.Route.Pending,
                        visit.Route.Priority, visit.Route.Limits, cancellationToken);
                    if (recorded != IntentStatus.Recorded)
                    {
                        throw new AdmissionRejected(recorded == IntentStatus.PendingOverloaded ? JobStartFailure.Full : JobStartFailure.Conflict);
                    }

                    var wake = new DurableAdmissionMessage(intent.Address);
                    var admitted = await dispatcher.AdmitCoreAsync(context, wake, null, cancellationToken, visit with { PendingReserved = true });
                    if (admitted is not { Status: AdmissionStatus.Accepted, Receipt: { } receipt })
                    {
                        throw new AdmissionRejected(admitted.Status switch
                        {
                            AdmissionStatus.Full or AdmissionStatus.PendingOverloaded => JobStartFailure.Full,
                            AdmissionStatus.Expired => JobStartFailure.Expired,
                            AdmissionStatus.InvalidPolicy => JobStartFailure.InvalidRequest,
                            _ => JobStartFailure.Conflict,
                        });
                    }

                    var producerReceipt = ProducerReceipt(visit, receipt);
                    if (effect is not null && await effect(context.Transaction, producerReceipt, cancellationToken) is { } rejected)
                    {
                        throw new AdmissionRejected(rejected);
                    }

                    await context.SendTracedAsync(wake);
                    await context.ObserveWriteAsync("standalone-admission", cancellationToken);
                    return new JobStartResult.Accepted(producerReceipt, false);
                }, cancellationToken);
        }
        catch (UnregisteredDependencyException)
        {
            return new JobStartResult.Rejected(JobStartFailure.InvalidRequest);
        }
        catch (AdmissionRejected reject)
        {
            return reject.Result;
        }

        static void UpdateVisit(StandaloneSubmissionPolicy? selected, ref WorkflowVisitDocument? visit)
        {
            if (selected is not null)
            {
                visit = visit with { Submission = selected, Route = visit.Route with { WorkClass = selected.WorkClass } };
            }
        }

        static void ProcessSelected(
            DateTimeOffset now,
            StandaloneSubmissionPolicy? selected,
            ref RetryPolicy? retry,
            ref DateTimeOffset deadline)
        {
            if (selected is null)
            {
                return;
            }

            if (!selected.IsValid(retry))
            {
                throw new AdmissionRejected(JobStartFailure.InvalidRequest);
            }

            deadline = DateTimeOffset.MaxValue.AddTicks(-9);
            if (selected.Deadline is { } cutoff)
            {
                if (cutoff <= now)
                {
                    throw new AdmissionRejected(JobStartFailure.Expired);
                }

                deadline = DurableDispatchRoutes.CeilingMicrosecond(cutoff);
            }

            if (selected.MaximumFailures is { } failures)
            {
                retry = new(failures, retry?.Delay ?? TimeSpan.Zero);
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<JobStartResult> RecoverAsync(RemoteJobPrincipal principal, JobStartKeyV1 key, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(key);

        if (await this.DenialAsync(principal, key.Job, JobStartOperation.Read, cancellationToken) is { } denied)
        {
            return denied;
        }

        var id = DeliveryId(principal.TenantId, "job", key.Job, key.DeliveryKey);
        string serviceSchema = documents.Options.DatabaseSchemaName;
        if (routes.HasBatches && await Supervisor.SqlSupervisorAndBatchStore.LoadBatchItemAsync(database, serviceSchema, id, cancellationToken) is { } member)
            return ReplayMember(member, principal, key);
        await using var session = documents.QuerySession();
        var visit = await session.LoadAsync<WorkflowVisitDocument>(id, cancellationToken);
        if (visit is null && !routes.HasBatches && await Supervisor.SqlSupervisorAndBatchStore.LoadBatchItemAsync(database, serviceSchema, id, cancellationToken) is { } retained)
            return ReplayMember(retained, principal, key);
        if (visit?.Origin?.Key != key || visit.Visit.Intent.Run.Tenant != principal.TenantId)
        {
            return new JobStartResult.Rejected(JobStartFailure.NotFound);
        }

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database, cancellationToken);
        var connection = connectionScope.Connection;
        await using var tx = await connection.BeginTransactionAsync(cancellationToken);
        return await this.ReplayAsync(tx, visit, cancellationToken);
    }

    /// <inheritdoc />
    public async ValueTask<JobStatusV1?> GetStatusAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, CancellationToken cancellationToken) =>
        principal is null ? null : (await this.ReadStatusAsync(principal, job, workId, cancellationToken)).Status;

    private async ValueTask<(JobStatusV1? Status, WorkflowBatchItem? Member)> ReadStatusAsync(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, CancellationToken cancellationToken)
    {
        if (await this.DenialAsync(principal, job, JobStartOperation.Read, cancellationToken) is not null)
            return default;

        string serviceSchema = documents.Options.DatabaseSchemaName;
        if (routes.HasBatches && await Supervisor.SqlSupervisorAndBatchStore.LoadBatchItemAsync(database, serviceSchema, workId, cancellationToken) is { } member)
            return member.Visible(principal, job) ? (member.Status, member) : default;
        await using var session = documents.QuerySession();
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(database, cancellationToken))
        await using (var tx = await connectionScope.Connection.BeginTransactionAsync(cancellationToken))
        {
            var id = await PostgresAllocator.FindRetainedInvocationAsync(tx, principal.TenantId, workId, cancellationToken);
            if (id is { } invocation)
            {
                var visit = await session.LoadAsync<WorkflowVisitDocument>(invocation, cancellationToken);
                if (visit?.Origin?.Key.Job != job || visit.Visit.Intent.Node == "batch" ||
                    visit.Visit.Intent.Run.Tenant != principal.TenantId || visit.Visit.WorkId != workId)
                    return default;
                var status = await allocator.FindStatusAsync(tx, visit.Visit.Intent, visit.Route.Pool, cancellationToken);
                return status is null ? default : (DurableRemoteJobAdmission.Status(status, ProducerReceipt(visit, status.Receipt)), null);
            }
        }

        if (!routes.HasBatches && await Supervisor.SqlSupervisorAndBatchStore.LoadBatchItemAsync(database, serviceSchema, workId, cancellationToken) is { } retained &&
            retained.Visible(principal, job))
            return (retained.Status, retained);
        return default;
    }

    /// <inheritdoc />
    public async ValueTask<JobResultV1?> GetResultAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(principal);

        var (status, member) = await this.ReadStatusAsync(principal, job, workId, cancellationToken);
        if (status is null || status.Revision < 1)
        {
            return null;
        }

        var kind = status.State switch
        {
            JobStateV1.Succeeded => OutcomeKindV1.Succeeded,
            JobStateV1.Failed => OutcomeKindV1.Failed,
            JobStateV1.Cancelled => OutcomeKindV1.Cancelled,
            JobStateV1.Superseded => OutcomeKindV1.Superseded,
            JobStateV1.ReviewRequired => OutcomeKindV1.ReviewRequired,
            _ => (OutcomeKindV1?)null,
        };
        if (kind is null)
        {
            return null;
        }

        var receipt = status.Receipt;
        var id = WorkflowResultDocument.Key(workId, status.Revision);
        if (member is not null)
        {
            if (!member.Visible(principal, job) || member.Pending || member.State != status.State) return null;
            return new(1, job, principal.TenantId, receipt.InvocationId, receipt.WorkId, receipt.Generation, status.Revision,
                kind.Value, member.Value is null ? null : member.ResultSchema, member.Value is null ? default : JsonElement.Parse(member.Value), null);
        }

        await using var session = documents.QuerySession();
        var stored = await session.LoadAsync<WorkflowResultDocument>(id, cancellationToken);
        var evidence = await Supervisor.SqlSupervisorAndBatchStore.LoadInferenceEvidenceAsync(
            database, documents.Options.DatabaseSchemaName, id, cancellationToken);
        if (kind == OutcomeKindV1.Succeeded && stored is null && evidence?.Artifact is null)
        {
            return null;
        }

        JsonElement resultPayload = stored is null ? default : stored.ReadValue();
        return new(1, job, principal.TenantId, receipt.InvocationId, receipt.WorkId, receipt.Generation,
            status.Revision, kind.Value, stored?.Schema,
            resultPayload,
            evidence?.Artifact?.Reference);
    }

    // The allocator addresses its visit by its internal operation. Producers recover by the original delivery key.
    private static ReceiptV1 ProducerReceipt(WorkflowVisitDocument visit, AllocationReceipt receipt)
    {
        var key = visit.Origin!.Key;
        return DurableRemoteJobAdmission.Receipt(key.Job, visit.Visit.Intent, receipt) with { OperationKey = key.DeliveryKey };
    }

    private static bool IsValidWireIdentifier(string? value)
    {
        if (value is null || (uint)(value.Length - 1) >= 128u || !char.IsAsciiLetterOrDigit(value[0]))
        {
            return false;
        }

        for (int i = 1; i < value.Length; i++)
        {
            char c = value[i];
            if (!char.IsAsciiLetterOrDigit(c) && c is not ('.' or '_' or ':' or '-'))
            {
                return false;
            }
        }

        return true;
    }

    private static int CountPositiveAsciiDigits(long value)
    {
        int digits = 1;
        while (value >= 10)
        {
            value /= 10;
            digits++;
        }

        return digits;
    }

    private async Task<JobStartResult> ReplayAsync(NpgsqlTransaction tx, WorkflowVisitDocument visit, CancellationToken cancellationToken)
    {
        var intent = visit.Visit.Intent;
        var receipt = await allocator.FindReceiptAsync(tx, intent.Run.Tenant, intent.Run.Scope, visit.Route.Pool, intent.OperationKey, cancellationToken);
        return receipt is null ? new JobStartResult.Rejected(JobStartFailure.Expired) :
            new JobStartResult.Accepted(ProducerReceipt(visit, receipt), true);
    }

    private async ValueTask<JobStartResult.Rejected?> DenialAsync(RemoteJobPrincipal principal, JobKeyV1 job, JobStartOperation operation, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(principal?.TenantId) || string.IsNullOrWhiteSpace(principal.ActorId))
        {
            return new(JobStartFailure.Unauthenticated);
        }

        return await policy.AuthorizeAsync(principal, job, operation, cancellationToken) switch
        {
            JobStartAccess.Allowed => null,
            JobStartAccess.Forbidden => new(JobStartFailure.Forbidden),
            _ => new(JobStartFailure.NotFound),
        };
    }

    private sealed class DeliveryIdWriterState
    {
        public ArrayBufferWriter<byte> Buffer { get; private set; } = new(256);

        private readonly BoundedPooledBufferWriter bounded = new();
        private Utf8JsonWriter? deliveryWriter;
        private Utf8JsonWriter? boundedWriter;

        public Utf8JsonWriter Prepare()
        {
            this.Buffer.ResetWrittenCount();
            if (this.deliveryWriter is null)
            {
                this.deliveryWriter = new Utf8JsonWriter(this.Buffer);
            }
            else
            {
                this.deliveryWriter.Reset();
            }

            return this.deliveryWriter;
        }

        public BoundedPooledBufferWriter BeginBoundedWrite(int maxBytes, out Utf8JsonWriter jsonWriter)
        {
            this.bounded.Initialize(maxBytes);
            if (this.boundedWriter is null)
            {
                this.boundedWriter = new Utf8JsonWriter(this.bounded);
            }
            else
            {
                this.boundedWriter.Reset();
            }

            jsonWriter = this.boundedWriter;
            return this.bounded;
        }

        public void ResetAfterHash()
        {
            if (this.Buffer.Capacity > 4096)
            {
                this.Buffer = new ArrayBufferWriter<byte>(256);
                this.deliveryWriter?.Reset(this.Buffer);
            }
            else
            {
                this.Buffer.ResetWrittenCount();
            }
        }
    }

    private sealed class BoundedPooledBufferWriter : IBufferWriter<byte>
    {
        private int maxBytes;
        private byte[]? rented;
        private int written;
        private bool exceeded;

        public bool Exceeded => this.exceeded;

        public int WrittenCount => this.written;

        public ReadOnlySpan<byte> WrittenSpan =>
            this.rented is null ? ReadOnlySpan<byte>.Empty : this.rented.AsSpan(0, this.written);

        public ReadOnlyMemory<byte> WrittenMemory =>
            this.rented is null ? ReadOnlyMemory<byte>.Empty : this.rented.AsMemory(0, this.written);

        public void Initialize(int maxAllowedBytes)
        {
            this.Release();
            this.maxBytes = maxAllowedBytes;
            this.written = 0;
            this.exceeded = maxAllowedBytes < 0;
            if (maxAllowedBytes >= 0)
            {
                this.rented = ArrayPool<byte>.Shared.Rent(4096);
            }
        }

        public Span<byte> GetSpan(int sizeHint = 0)
        {
            int needed = Math.Max(sizeHint, 256);
            if (this.exceeded)
            {
                if (this.rented is null || this.rented.Length < needed)
                {
                    ProcessShared(needed);
                }

                return this.rented.AsSpan();
            }

            if (this.rented!.Length - this.written < needed)
            {
                int nextSize = Math.Max(this.rented.Length * 2, this.written + needed);
                byte[] next = ArrayPool<byte>.Shared.Rent(nextSize);
                this.rented.AsSpan(0, this.written).CopyTo(next);
                ArrayPool<byte>.Shared.Return(this.rented);
                this.rented = next;
            }

            return this.rented.AsSpan(this.written);

            void ProcessShared(int needed)
            {
                if (this.rented is not null)
                {
                    ArrayPool<byte>.Shared.Return(this.rented);
                }

                this.rented = ArrayPool<byte>.Shared.Rent(needed);
            }
        }

        public Memory<byte> GetMemory(int sizeHint = 0)
        {
            _ = this.GetSpan(sizeHint);
            return this.exceeded ? this.rented.AsMemory() : this.rented.AsMemory(this.written);
        }

        public void Advance(int count)
        {
            if (this.exceeded)
            {
                return;
            }

            if (count < 0 || this.written + count > this.maxBytes)
            {
                this.exceeded = true;
                return;
            }

            this.written += count;
        }

        public void Release()
        {
            if (this.rented is not { } array)
            {
                return;
            }

            this.rented = null;
            ArrayPool<byte>.Shared.Return(array);
        }
    }

    private sealed class AdmissionRejected(JobStartResult.Rejected result) : Exception
    {
        public AdmissionRejected(JobStartFailure reason) : this(new JobStartResult.Rejected(reason)) { }

        public JobStartResult.Rejected Result { get; } = result;
    }
}
