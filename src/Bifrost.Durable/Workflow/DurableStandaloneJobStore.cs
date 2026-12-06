using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Contracts;
using Marten;
using Npgsql;
using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow.Recovery;
using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services;

namespace Strategos.Durable.Workflow;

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
public sealed class DurableStandaloneJobStore(
    WorkflowTransactions transactions, PostgresAllocator allocator, WorkflowActivationCatalog activations,
    DurableDispatchRoutes routes, IJobStartPolicy policy, IEnumerable<RemoteJobInput> inputs, IDocumentStore documents,
    NpgsqlDataSource database, DurableProducerCatalog catalog, DurableDispatcher dispatcher, TimeSpan admissionWindow) : IStandaloneJobStore, IStandaloneJobResults
{
    private readonly Dictionary<JobKeyV1, RemoteJobInput> inputs = inputs.ToDictionary(input => input.Job);

    internal static Guid DeliveryId(string tenant, string kind, JobKeyV1 job, string deliveryKey) =>
        new(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new { tenant, kind, job.Service, job.Job, job.Version, deliveryKey })).AsSpan(0, 16));

    /// <inheritdoc />
    public ValueTask<JobStartResult> StartAsync(RemoteJobPrincipal principal, JobStartV1 start, CancellationToken cancellationToken) =>
        this.StartCoreAsync(principal, start, null, cancellationToken);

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

    private async ValueTask<JobStartResult> StartCoreAsync(RemoteJobPrincipal principal, JobStartV1 start,
        PostgresJobAdmissionEffect? effect, CancellationToken cancellationToken)
    {
        if (await this.DenialAsync(principal, start.Job, JobStartOperation.Start, cancellationToken).ConfigureAwait(false) is { } denied)
        {
            return denied;
        }

        try
        {
            if (WireJson.Serialize(start).Length > 1_048_576)
            {
                return new JobStartResult.Rejected(JobStartFailure.InvalidRequest);
            }
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException)
        {
            return new JobStartResult.Rejected(JobStartFailure.InvalidRequest);
        }

        var replayDenied = await this.DenialAsync(principal, start.Job, JobStartOperation.Read, cancellationToken).ConfigureAwait(false);
        var key = new JobStartKeyV1(1, start.Job, start.DeliveryKey);
        var id = DeliveryId(principal.TenantId, "job", start.Job, start.DeliveryKey);
        string scope = $"standalone-{id:N}";
        try
        {
            return await transactions.ExecuteScopedAsync<JobStartResult>(ExecutionTransaction.Request, id, null,
                new RecoveryScope(principal.TenantId, scope), async (context, ct) =>
                {
                    var generation = await allocator.AdvanceGenerationAsync(context.Transaction, principal.TenantId, scope, 1, ct).ConfigureAwait(false);
                    var prior = await context.Documents.LoadAsync<WorkflowVisitDocument>(id, ct).ConfigureAwait(false);
                    if (prior is not null)
                    {
                        if (replayDenied is not null)
                        {
                            return replayDenied;
                        }

                        if (prior.Origin?.Key != key || prior.Visit.Intent.Run.Tenant != principal.TenantId ||
                            prior.Visit.Intent.InputSchema != start.InputSchema ||
                            !JsonElement.DeepEquals(JsonSerializer.Deserialize<JsonElement>(prior.Visit.Intent.InputBytes.AsSpan()), start.Input))
                        {
                            return new JobStartResult.Rejected(JobStartFailure.Conflict);
                        }

                        return await this.ReplayAsync(context.Transaction, prior, ct).ConfigureAwait(false);
                    }

                    var activation = activations.Current;
                    var compiled = catalog.Find(activation, start.Job);
                    if (!generation.Active || activation.Manifest.Service != start.Job.Service || compiled is null ||
                        !this.inputs.TryGetValue(start.Job, out var input))
                    {
                        throw new AdmissionRejected(JobStartFailure.NotFound);
                    }

                    await using var clock = new NpgsqlCommand("select clock_timestamp()", context.Transaction.Connection, context.Transaction);
                    var now = new DateTimeOffset((DateTime)(await clock.ExecuteScalarAsync(ct).ConfigureAwait(false))!);
                    var deadline = now.Add(admissionWindow);
                    var request = new JobRequestV1(1, start.Job, principal.TenantId, id.ToString("N"), scope, 1, start.InputSchema, start.Input, deadline);
                    if (compiled.InputSchema != start.InputSchema || !input.Accepts(request))
                    {
                        throw new AdmissionRejected(JobStartFailure.InvalidRequest);
                    }

                    var inputBytes = JsonSerializer.SerializeToUtf8Bytes(start.Input);
                    var selected = routes.SelectSubmission(activation.Manifest.GraphDigest, compiled.Key, compiled.ResultSchema, inputBytes);
                    var retry = routes.Find(activation.Manifest.GraphDigest, compiled.Key)?.StandaloneRetry;
                    if (selected is not null)
                    {
                        if (!selected.IsValid(retry))
                            throw new AdmissionRejected(JobStartFailure.InvalidRequest);
                        // An immediate submission without a cutoff uses the last finite PostgreSQL microsecond
                        // representable by the .NET carrier.
                        deadline = DateTimeOffset.MaxValue.AddTicks(-9);
                        if (selected.Deadline is { } cutoff)
                        {
                            if (cutoff <= now) throw new AdmissionRejected(JobStartFailure.Expired);
                            deadline = DurableDispatchRoutes.CeilingMicrosecond(cutoff);
                        }

                        if (selected.MaximumFailures is { } failures)
                            retry = new(failures, retry?.Delay ?? TimeSpan.Zero);
                    }

                    var run = new WorkflowRunIdentity(principal.TenantId, scope, 1, new VersionedKey("standalone", 1),
                        activation.Manifest.GraphDigest) { ActivationId = activation.Manifest.Identity };
                    var intent = new DispatchIntent(run, "standalone", id, id, compiled.Key, compiled.InputSchema, compiled.ResultSchema,
                        scope, deadline, [.. inputBytes])
                    {
                        Executable = activation.Manifest.GetExecutable(compiled.Key),
                        AuthoredRetry = retry,
                    };
                    var visit = routes.CreateVisit(intent) with { Origin = new(key, principal.ActorId, activation.Manifest.CanonicalJson) };
                    if (selected is not null)
                        visit = visit with { Submission = selected, Route = visit.Route with { WorkClass = selected.WorkClass } };
                    var allocation = DurableDispatchRoutes.Request(visit);
                    var recorded = await allocator.RecordWorkflowIntentAsync(context.Transaction, allocation, visit.Route.Pending,
                        visit.Route.Priority, visit.Route.Limits, ct).ConfigureAwait(false);
                    if (recorded != IntentStatus.Recorded)
                    {
                        throw new AdmissionRejected(recorded == IntentStatus.PendingOverloaded ? JobStartFailure.Full : JobStartFailure.Conflict);
                    }

                    var wake = new DurableAdmissionMessage(intent.Address);
                    var admitted = await dispatcher.AdmitCoreAsync(context, wake, null, ct, visit with { PendingReserved = true }).ConfigureAwait(false);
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
                    if (effect is not null && await effect(context.Transaction, producerReceipt, ct).ConfigureAwait(false) is { } rejected)
                    {
                        throw new AdmissionRejected(rejected);
                    }

                    await context.Outbox.SendAsync(wake).ConfigureAwait(false);
                    await context.ObserveWriteAsync("standalone-admission", ct).ConfigureAwait(false);
                    return new JobStartResult.Accepted(producerReceipt, false);
                }, cancellationToken).ConfigureAwait(false);
        }
        catch (UnregisteredDependencyException)
        {
            return new JobStartResult.Rejected(JobStartFailure.InvalidRequest);
        }
        catch (AdmissionRejected reject)
        {
            return reject.Result;
        }
    }

    /// <inheritdoc />
    public async ValueTask<JobStartResult> RecoverAsync(RemoteJobPrincipal principal, JobStartKeyV1 key, CancellationToken cancellationToken)
    {
        if (await this.DenialAsync(principal, key.Job, JobStartOperation.Read, cancellationToken).ConfigureAwait(false) is { } denied)
        {
            return denied;
        }

        var id = DeliveryId(principal.TenantId, "job", key.Job, key.DeliveryKey);
        await using var session = documents.QuerySession();
        var visit = await session.LoadAsync<WorkflowVisitDocument>(id, cancellationToken).ConfigureAwait(false);
        if (visit?.Origin?.Key != key || visit.Visit.Intent.Run.Tenant != principal.TenantId)
        {
            return new JobStartResult.Rejected(JobStartFailure.NotFound);
        }

        await using var connection = await database.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var tx = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        return await this.ReplayAsync(tx, visit, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<JobStatusV1?> GetStatusAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, CancellationToken cancellationToken)
    {
        if (await this.DenialAsync(principal, job, JobStartOperation.Read, cancellationToken).ConfigureAwait(false) is not null)
        {
            return null;
        }

        await using var session = documents.QuerySession();
        await using var connection = await database.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var tx = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        var id = await PostgresAllocator.FindRetainedInvocationAsync(tx, principal.TenantId, workId, cancellationToken).ConfigureAwait(false);
        var visit = id is { } invocation ? await session.LoadAsync<WorkflowVisitDocument>(invocation, cancellationToken).ConfigureAwait(false) : null;
        if (visit?.Origin?.Key.Job != job || visit.Visit.Intent.Run.Tenant != principal.TenantId || visit.Visit.WorkId != workId)
        {
            return null;
        }

        var status = await allocator.FindStatusAsync(tx, visit.Visit.Intent, visit.Route.Pool, cancellationToken).ConfigureAwait(false);
        return status is null ? null : DurableRemoteJobAdmission.Status(status, ProducerReceipt(visit, status.Receipt));
    }

    /// <inheritdoc />
    public async ValueTask<JobResultV1?> GetResultAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, CancellationToken cancellationToken)
    {
        var status = await this.GetStatusAsync(principal, job, workId, cancellationToken).ConfigureAwait(false);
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
        await using var session = documents.QuerySession();
        var stored = await session.LoadAsync<WorkflowResultDocument>(id, cancellationToken).ConfigureAwait(false);
        var evidence = await session.LoadAsync<WorkflowInferenceEvidenceDocument>(id, cancellationToken).ConfigureAwait(false);
        if (kind == OutcomeKindV1.Succeeded && stored is null && evidence?.Artifact is null)
        {
            return null;
        }

        return new(1, job, principal.TenantId, receipt.InvocationId, receipt.WorkId, receipt.Generation,
            status.Revision, kind.Value, stored?.Schema, stored is null ? default : JsonSerializer.Deserialize<JsonElement>(stored.Json),
            evidence?.Artifact?.Reference);
    }

    // The allocator addresses its visit by its internal operation. Producers recover by the original delivery key.
    private static ReceiptV1 ProducerReceipt(WorkflowVisitDocument visit, AllocationReceipt receipt)
    {
        var key = visit.Origin!.Key;
        return DurableRemoteJobAdmission.Receipt(key.Job, visit.Visit.Intent, receipt) with { OperationKey = key.DeliveryKey };
    }

    private async Task<JobStartResult> ReplayAsync(NpgsqlTransaction tx, WorkflowVisitDocument visit, CancellationToken ct)
    {
        var intent = visit.Visit.Intent;
        var receipt = await allocator.FindReceiptAsync(tx, intent.Run.Tenant, intent.Run.Scope, visit.Route.Pool, intent.OperationKey, ct).ConfigureAwait(false);
        return receipt is null ? new JobStartResult.Rejected(JobStartFailure.Expired) :
            new JobStartResult.Accepted(ProducerReceipt(visit, receipt), true);
    }

    private async ValueTask<JobStartResult.Rejected?> DenialAsync(RemoteJobPrincipal principal, JobKeyV1 job, JobStartOperation operation, CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(principal?.TenantId) || string.IsNullOrWhiteSpace(principal.ActorId))
        {
            return new(JobStartFailure.Unauthenticated);
        }

        return await policy.AuthorizeAsync(principal, job, operation, ct).ConfigureAwait(false) switch
        {
            JobStartAccess.Allowed => null,
            JobStartAccess.Forbidden => new(JobStartFailure.Forbidden),
            _ => new(JobStartFailure.NotFound),
        };
    }

    private sealed class AdmissionRejected(JobStartResult.Rejected result) : Exception
    {
        public AdmissionRejected(JobStartFailure reason) : this(new JobStartResult.Rejected(reason)) { }

        public JobStartResult.Rejected Result { get; } = result;
    }
}
