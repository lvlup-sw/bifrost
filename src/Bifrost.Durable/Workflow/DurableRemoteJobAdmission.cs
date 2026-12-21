using System.Data;
using System.Text.Json;
using System.Text;

using Bifrost.Contracts;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

/// <summary>Checks a producer's current authority to submit or inspect a particular persisted workflow visit.</summary>
public interface IRemoteWorkflowVisitAccess
{
    /// <summary>Checks the authenticated actor and job against the tenant, scope and generation.</summary>
    ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, bool submit, CancellationToken cancellationToken);
}

/// <summary>Admits an authorized typed request inside a PostgreSQL transaction that the caller owns.</summary>
/// <remarks>
/// Bifrost uses the caller's connection and transaction for every read and write and never commits, rolls back or disposes
/// them. The transaction must be read-committed and on the durable store's database. A rollback leaves no receipt, so a
/// retry with the same request is admitted again under the same work identity rules. After the caller commits, call
/// <see cref="CallerTransactionCommit.AfterCommitAsync"/> on the result to deliver messages and wake dispatchers promptly.
/// Hosts protected by an independent recovery session reject this path.
/// </remarks>
public interface IPostgresRemoteJobAdmission
{
    /// <summary>Admits a new job or returns an exact retained admission, staged in the caller's transaction.</summary>
    ValueTask<PostgresRemoteJobAdmission> SubmitAsync(NpgsqlTransaction transaction, RemoteJobPrincipal principal, JobRequestV1 request,
        CancellationToken cancellationToken = default);
}

/// <summary>The admission decision staged in a caller-owned transaction and its post-commit delivery.</summary>
/// <param name="Admission">The disposition and receipt. The receipt becomes durable only when the caller commits.</param>
/// <param name="Commit">Delivery to run after the caller's commit succeeds.</param>
public sealed record PostgresRemoteJobAdmission(RemoteJobAdmission Admission, CallerTransactionCommit Commit);

/// <summary>Registers remote dispatch for requests issued by the same durable workflow store.</summary>
public static partial class DurableRemoteJobRegistration
{
    /// <summary>Connects the carrier-independent ports to the dispatcher, retained receipts and work status.</summary>
    /// <remarks>The dispatcher host must also register its <see cref="IRemoteWorkflowVisitAccess"/> policy.</remarks>
    public static IServiceCollection AddBifrostDurableRemoteJobAdmission(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddScoped(provider => new DurableRemoteJobAdmission(
            provider.GetRequiredService<DurableRecordStore>(), DurableWorkflowRegistration.DataSource(provider),
            provider.GetRequiredService<WorkflowActivationCatalog>(), provider.GetRequiredService<PostgresAllocator>(),
            provider.GetRequiredService<DurableDispatcher>(), provider.GetRequiredService<IRemoteWorkflowVisitAccess>(),
            provider.GetService<IRemoteWorkflowSearchAccess>(), provider.GetService<IRemoteWorkflowPoolSearchAccess>(),
            provider.GetService<DurableDispatchRoutes>()));
        services.TryAddScoped<IRemoteJobAdmission>(provider => provider.GetRequiredService<DurableRemoteJobAdmission>());
        services.TryAddScoped<IPostgresRemoteJobAdmission>(provider => provider.GetRequiredService<DurableRemoteJobAdmission>());
        services.TryAddScoped<IRemoteJobStatus>(provider => provider.GetRequiredService<DurableRemoteJobAdmission>());
        services.TryAddScoped<IRemoteJobStatusByWorkId>(provider => provider.GetRequiredService<DurableRemoteJobAdmission>());
        services.TryAddScoped<IRemoteJobOutcomeHistory>(provider => provider.GetRequiredService<DurableRemoteJobAdmission>());
        services.TryAddScoped<IRemoteJobAttemptHistory>(provider => provider.GetRequiredService<DurableRemoteJobAdmission>());
        services.TryAddScoped<IRemoteJobAttemptHistoryV2>(provider => provider.GetRequiredService<DurableRemoteJobAdmission>());
        return services;
    }

    /// <summary>Enables authorized worker launch history for retained, supervised work.</summary>
    public static IServiceCollection AddBifrostDurableWorkerLaunchHistory(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddBifrostDurableRemoteJobAdmission();
        DurableDependencyHistory.Register(services);
        services.TryAddScoped<IRemoteExternalWaitHistory>(provider => provider.GetRequiredService<DurableRemoteJobAdmission>());
        services.TryAddScoped<IDurableExternalWaitHistory>(provider => provider.GetRequiredService<DurableRemoteJobAdmission>());
        services.TryAddScoped<IRemoteJobWorkerLaunchHistory>(provider => provider.GetRequiredService<DurableRemoteJobAdmission>());
        return services;
    }

    /// <summary>Enables retained-work discovery with the application's explicit scope search policy.</summary>
    public static IServiceCollection AddBifrostDurableWorkSearch<TAccess>(this IServiceCollection services)
        where TAccess : class, IRemoteWorkflowSearchAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddBifrostDurableRemoteJobAdmission();
        services.TryAddScoped<IRemoteWorkflowSearchAccess, TAccess>();
        services.TryAddScoped<IRemoteWorkflowWorkSearch>(provider =>
            provider.GetRequiredService<DurableRemoteJobAdmission>());
        return services;
    }
}

internal sealed partial class DurableRemoteJobAdmission(DurableRecordStore documents, NpgsqlDataSource database,
    WorkflowActivationCatalog activations, PostgresAllocator allocator, DurableDispatcher dispatcher, IRemoteWorkflowVisitAccess access,
    IRemoteWorkflowSearchAccess? searchAccess, IRemoteWorkflowPoolSearchAccess? poolSearchAccess,
    DurableDispatchRoutes? dispatchRoutes = null)
    : IRemoteJobAdmission, IPostgresRemoteJobAdmission, IRemoteJobStatus, IRemoteJobStatusByWorkId,
        IRemoteJobOutcomeHistory, IRemoteJobAttemptHistory, IRemoteJobAttemptHistoryV2, IRemoteWorkflowWorkSearch, IRemoteWorkflowPoolWorkSearch
{
    public ValueTask<RemoteJobAdmission> SubmitAsync(
        RemoteJobPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken = default) =>
        this.HandleAsync(principal, request, submit: true, cancellationToken);

    public ValueTask<RemoteJobAdmission> FindReceiptAsync(
        RemoteJobPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken = default) =>
        this.HandleAsync(principal, request, submit: false, cancellationToken);

    public async ValueTask<PostgresRemoteJobAdmission> SubmitAsync(
        NpgsqlTransaction transaction, RemoteJobPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        var (admission, commit) = await this.HandleCoreAsync(principal, request, submit: true, transaction, cancellationToken);
        return new(admission, commit);
    }

    public async ValueTask<JobStatusV1?> FindStatusAsync(
        RemoteJobPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken = default)
    {
        var visit = await this.ResolveVisitAsync(principal, request, submit: false, cancellationToken);
        if (visit is null)
        {
            return await this.TryFindKernelStatusByRequestAsync(principal, request, cancellationToken);
        }

        if (!Matches(visit.Visit.Intent, request))
        {
            return null;
        }

        var status = await this.ReadStatusAsync(visit, cancellationToken);
        return status is null ? null : Status(status, Receipt(request, status.Receipt));
    }

    public async ValueTask<JobStatusV1?> FindStatusByWorkIdAsync(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, CancellationToken cancellationToken = default)
    {
        var visit = await this.ResolveWorkAsync(principal, job, workId, cancellationToken);
        if (visit is null)
        {
            return await this.TryFindKernelStatusByWorkIdAsync(principal, job, workId, cancellationToken);
        }

        var status = await this.ReadStatusAsync(visit, cancellationToken);
        return status?.Receipt.WorkId == workId ? Status(status, Receipt(job, visit.Visit.Intent, status.Receipt)) : null;
    }

    public async ValueTask<JobOutcomeHistoryV1?> FindOutcomeHistoryAsync(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, long after, int limit, CancellationToken cancellationToken = default)
    {
        if (!JobOutcomeHistoryPaging.IsValid(after, limit))
        {
            throw new ArgumentOutOfRangeException(nameof(limit), "The outcome history requires a bounded page and a valid revision cursor.");
        }

        var visit = await this.ResolveWorkAsync(principal, job, workId, cancellationToken);
        if (visit is null)
        {
            return await this.TryFindKernelOutcomeHistoryAsync(principal, job, workId, after, cancellationToken);
        }

        var intent = visit.Visit.Intent;
        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        var page = await PostgresAllocator.FindOutcomeHistoryAsync(transaction, visit.AllocatorIntent, visit.Route.Pool, workId, after, limit, cancellationToken);
        return page is null ? null : new(1, Receipt(job, intent, page.Receipt),
            [.. page.Entries.Select(item => new JobOutcomeHistoryEntryV1(item.Revision, ToWireOutcome(item.Kind), item.RecordedAt))],
            page.NextAfter);
    }

    public async ValueTask<JobAttemptHistoryV1?> FindAttemptHistoryAsync(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, long after, int limit, CancellationToken cancellationToken = default)
    {
        var history = await this.ReadAttemptHistoryAsync(principal, job, workId, after, limit, includeFinished: false, cancellationToken);
        return history is not { } found ? null : new(1, found.Receipt,
            [.. found.Page.Entries.Select(item => new JobAttemptEventV1(item.Sequence, item.Attempt,
                item.Kind == 1 ? JobAttemptEventKindV1.Claimed : JobAttemptEventKindV1.Expired, item.RecordedAt))],
            found.Page.NextAfter);
    }

    public async ValueTask<JobAttemptHistoryV2?> FindAttemptHistoryV2Async(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, long after, int limit, CancellationToken cancellationToken = default)
    {
        var history = await this.ReadAttemptHistoryAsync(principal, job, workId, after, limit, includeFinished: true, cancellationToken);
        return history is not { } found ? null : new(2, found.Receipt,
            [.. found.Page.Entries.Select(item => new JobAttemptEventV2(item.Sequence, item.Attempt, item.Kind switch
            {
                1 => JobAttemptEventKindV2.Claimed,
                2 => JobAttemptEventKindV2.Expired,
                3 => JobAttemptEventKindV2.Finished,
                _ => throw new InvalidOperationException("The allocator returned an unknown attempt event."),
            }, item.RecordedAt, item.OutcomeRevision))], found.Page.NextAfter);
    }

    private async Task<(ReceiptV1 Receipt, AllocationAttemptHistory Page)?> ReadAttemptHistoryAsync(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, long after, int limit, bool includeFinished, CancellationToken cancellationToken)
    {
        if (!JobOutcomeHistoryPaging.IsValid(after, limit))
        {
            throw new ArgumentOutOfRangeException(nameof(limit), "Attempt history requires a bounded page and sequence cursor.");
        }

        var visit = await this.ResolveWorkAsync(principal, job, workId, cancellationToken);
        if (visit is null)
        {
            return await this.TryReadKernelAttemptHistoryAsync(principal, job, workId, after, limit, includeFinished, cancellationToken);
        }

        var intent = visit.Visit.Intent;
        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        var page = visit.IsKernelProjection
            ? await EmbeddedWorkflowKernelStore.ReadCarrierAttemptHistoryAsync(transaction, visit.AllocatorIntent, visit.Route.Pool, workId,
                after, limit, includeFinished, cancellationToken)
            : await PostgresAllocator.FindAttemptHistoryAsync(transaction, visit.AllocatorIntent, visit.Route.Pool, workId, after, limit,
                includeFinished, cancellationToken);
        return page is null ? null : (Receipt(job, intent, page.Receipt), page);
    }

    private async Task<WorkflowVisitDocument?> ResolveWorkAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, CancellationToken cancellationToken,
        bool anyVersion = false)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(job);
        if (workId == Guid.Empty || job.Service != activations.Current.Manifest.Service)
        {
            return null;
        }

        var invocation = await this.FindInvocationAsync(principal.TenantId, workId, cancellationToken);
        if (invocation is not { } id)
        {
            return null;
        }

        return await this.ResolveLinkedVisitAsync(principal, job, workId, id, cancellationToken, anyVersion);
    }

    private async Task<WorkflowVisitDocument?> ResolveLinkedVisitAsync(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, Guid invocationId, CancellationToken cancellationToken, bool anyVersion = false)
    {
        var visit = await this.LoadVisitAsync(principal.TenantId, invocationId, cancellationToken);
        return visit is { Visit: { WorkId: var linked, Intent: var intent } } && linked == workId &&
            intent.Job.Name == job.Job && (anyVersion || intent.Job.Version == job.Version) &&
            await this.AllowsVisitAsync(principal, intent, submit: false, cancellationToken)
            ? visit : null;
    }

    internal static OutcomeKindV1 ToWireOutcome(AllocationOutcomeKind outcome) => outcome switch
    {
        AllocationOutcomeKind.Succeeded => OutcomeKindV1.Succeeded,
        AllocationOutcomeKind.Failed => OutcomeKindV1.Failed,
        AllocationOutcomeKind.Cancelled => OutcomeKindV1.Cancelled,
        AllocationOutcomeKind.ReviewRequired => OutcomeKindV1.ReviewRequired,
        AllocationOutcomeKind.Superseded => OutcomeKindV1.Superseded,
        _ => throw new InvalidOperationException("The allocator returned an unknown outcome."),
    };

    internal static ReceiptV1 Receipt(JobKeyV1 job, DispatchIntent intent, AllocationReceipt receipt) =>
        new(1, job, intent.Run.Tenant, intent.InvocationId.ToString("N"), intent.OperationKey,
            receipt.WorkId.ToString("N"), intent.Run.Generation, receipt.AdmittedAt, intent.AdmissionDeadline);

    internal static JobStatusV1 Status(AllocationStatusSnapshot status, ReceiptV1 receipt)
    {
        var state = status.Outcome switch
        {
            AllocationOutcomeKind.Succeeded => JobStateV1.Succeeded,
            AllocationOutcomeKind.Failed => JobStateV1.Failed,
            AllocationOutcomeKind.Cancelled => JobStateV1.Cancelled,
            AllocationOutcomeKind.ReviewRequired => JobStateV1.ReviewRequired,
            AllocationOutcomeKind.Superseded => JobStateV1.Superseded,
            null when status.SupervisorWaiting is null => JobStateV1.Unclassified,
            null when status.SupervisorWaiting is true => JobStateV1.Waiting,
            null when status.RetryDue is true => JobStateV1.RetryDue,
            null when status.RetryDue is false => JobStateV1.RetryScheduled,
            null => status.HasLiveLease ? JobStateV1.Running : JobStateV1.Pending,
            _ => throw new InvalidOperationException("The allocator returned an unknown outcome."),
        };
        return new(1, receipt, state, status.Revision);
    }

    private async ValueTask<RemoteJobAdmission> HandleAsync(
        RemoteJobPrincipal principal, JobRequestV1 request, bool submit, CancellationToken cancellationToken) =>
        (await this.HandleCoreAsync(principal, request, submit, null, cancellationToken)).Admission;

    private async ValueTask<(RemoteJobAdmission Admission, CallerTransactionCommit Commit)> HandleCoreAsync(
        RemoteJobPrincipal principal, JobRequestV1 request, bool submit, NpgsqlTransaction? caller, CancellationToken cancellationToken)
    {
        var none = CallerTransactionCommit.None;
        var visit = await this.ResolveVisitAsync(principal, request, submit, cancellationToken, caller);
        if (visit is null)
        {
            return (new(RemoteJobAdmissionDisposition.NotFound), none);
        }

        var intent = visit.Visit.Intent;
        if (!Matches(intent, request))
        {
            return (new(RemoteJobAdmissionDisposition.Conflict), none);
        }

        var (receipt, eligible) = await this.ReadAsync(visit, cancellationToken, caller);
        if (receipt is not null)
        {
            return (Result(RemoteJobAdmissionDisposition.Existing, request, receipt), none);
        }

        if (!submit)
        {
            return (new(RemoteJobAdmissionDisposition.NotFound), none);
        }

        if (!eligible)
        {
            return (new(RemoteJobAdmissionDisposition.Full), none);
        }

        var message = new DurableAdmissionMessage(intent.Address, visit.WakeAt, visit.WakeToken);
        var (decision, commit) = caller is null
            ? (await dispatcher.AdmitAsync(message, cancellationToken: cancellationToken), none)
            : await dispatcher.AdmitInTransactionAsync(caller, message, cancellationToken);
        return (Map(decision, request), commit);
    }

    private static RemoteJobAdmission Map(AdmissionResult decision, JobRequestV1 request) =>
        decision.Status switch
        {
            AdmissionStatus.Accepted => Result(RemoteJobAdmissionDisposition.Admitted, request, decision.Receipt!),
            AdmissionStatus.Duplicate => Result(RemoteJobAdmissionDisposition.Existing, request, decision.Receipt!),
            AdmissionStatus.Expired => new(RemoteJobAdmissionDisposition.DeadlineElapsed),
            AdmissionStatus.ReplayWindowTooLong => new(RemoteJobAdmissionDisposition.ReplayWindowTooLong),
            AdmissionStatus.Superseded or AdmissionStatus.Pruned or AdmissionStatus.Conflict => new(RemoteJobAdmissionDisposition.Conflict),
            AdmissionStatus.Full or AdmissionStatus.PendingOverloaded => new(RemoteJobAdmissionDisposition.Full),
            _ => new(RemoteJobAdmissionDisposition.NotFound),
        };

    private async Task<WorkflowVisitDocument?> ResolveVisitAsync(
        RemoteJobPrincipal principal, JobRequestV1 request, bool submit, CancellationToken cancellationToken, NpgsqlTransaction? caller = null)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(request);
        if (request.SchemaVersion != 1 || principal.TenantId != request.TenantId || request.Job.Service != activations.Current.Manifest.Service ||
            !Guid.TryParseExact(request.InvocationId, "N", out Guid invocationId) || invocationId == Guid.Empty)
        {
            return null;
        }

        var visit = await this.LoadVisitAsync(principal.TenantId, invocationId, cancellationToken, caller);
        return visit is { Origin: null, Visit.Intent: var intent } && await this.AllowsVisitAsync(principal, intent, submit, cancellationToken)
            ? visit : null;
    }

    private async ValueTask<bool> AllowsVisitAsync(RemoteJobPrincipal principal, DispatchIntent intent, bool submit, CancellationToken cancellationToken) =>
        intent.Run.Tenant == principal.TenantId && await access.AllowsAsync(principal, intent, submit, cancellationToken);

    private async Task<WorkflowVisitDocument?> LoadVisitAsync(string tenant, Guid invocationId, CancellationToken cancellationToken, NpgsqlTransaction? caller = null)
    {
        await using var session = caller is null ? documents.QuerySession() : documents.QuerySession(caller);
        return await ReadRetainedVisitAsync(documents, activations, dispatchRoutes, session, tenant, invocationId, caller, cancellationToken);
    }

    internal static async Task<WorkflowVisitDocument?> ReadRetainedVisitAsync(
        DurableRecordStore store, WorkflowActivationCatalog catalog, DurableDispatchRoutes? routes, DurableRecordSession session,
        string tenant, Guid invocationId, NpgsqlTransaction? caller, CancellationToken cancellationToken)
    {
        var stored = await session.LoadAsync<WorkflowVisitDocument>(invocationId, cancellationToken);
        if (stored is not null || routes is null)
        {
            return stored;
        }

        var work = await EmbeddedWorkflowKernelStore.TryResolveKernelWorkByInvocationIdAsync(
            store.DataSource, store.SchemaName, tenant, invocationId, cancellationToken);
        if (work is null || DurableCoordinator.ReconstructKernelIntentStatic(catalog, work) is not { } intent ||
            intent.InvocationId != invocationId || intent.Run.Tenant != tenant)
        {
            return null;
        }

        var dispatch = await EmbeddedWorkflowKernelStore.ReadDispatchVisitAsync(store, work, intent, cancellationToken);
        return await EmbeddedWorkflowKernelStore.ReadCarrierViewAsync(store, routes, work, dispatch, caller, cancellationToken);
    }

    private async Task<Guid?> FindInvocationAsync(string tenant, Guid workId, CancellationToken cancellationToken)
    {
        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        return await PostgresAllocator.FindRetainedInvocationAsync(transaction, tenant, workId, cancellationToken);
    }

    private async Task<AllocationStatusSnapshot?> ReadStatusAsync(WorkflowVisitDocument visit, CancellationToken cancellationToken)
    {
        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        return await allocator.FindStatusAsync(transaction, visit.AllocatorIntent, visit.Route.Pool, cancellationToken);
    }

    private static bool Matches(DispatchIntent intent, JobRequestV1 request) =>
        intent.Job.Name == request.Job.Job && intent.Job.Version == request.Job.Version &&
        intent.Run.Generation == request.Generation && intent.OperationKey == request.OperationKey &&
        intent.InputSchema == request.InputSchema && intent.AdmissionDeadline == request.AdmissionDeadline &&
        request.Input.ValueKind != JsonValueKind.Undefined &&
        intent.InputBytes.AsSpan().SequenceEqual(Encoding.UTF8.GetBytes(request.Input.GetRawText()));

    private async Task<(AllocationReceipt? Receipt, bool Eligible)> ReadAsync(WorkflowVisitDocument visit, CancellationToken cancellationToken,
        NpgsqlTransaction? caller = null)
    {
        if (caller is not null)
        {
            return await this.ReadAsync(visit, caller, cancellationToken);
        }

        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        return await this.ReadAsync(visit, transaction, cancellationToken);
    }

    private async Task<(AllocationReceipt? Receipt, bool Eligible)> ReadAsync(WorkflowVisitDocument visit, NpgsqlTransaction transaction,
        CancellationToken cancellationToken)
    {
        var intent = visit.Visit.Intent;
        var connection = transaction.Connection!;
        var receipt = await allocator.FindReceiptAsync(transaction, intent.Run.Tenant, intent.Run.Scope, visit.Route.Pool,
            visit.AllocatorIntent.OperationKey, cancellationToken);
        if (receipt is not null && receipt.InvocationId != intent.InvocationId)
        {
            throw new InvalidOperationException("The retained receipt belongs to a different persisted workflow visit.");
        }

        bool eligible = true;
        if (receipt is null && visit.WakeAt is { } due)
        {
            await using var clock = new NpgsqlCommand("SELECT clock_timestamp() >= $1", connection, transaction);
            clock.Parameters.AddWithValue(due.ToUniversalTime());
            eligible = await clock.ExecuteScalarAsync(cancellationToken) is true;
        }

        return (receipt, eligible);
    }

    private static RemoteJobAdmission Result(RemoteJobAdmissionDisposition disposition, JobRequestV1 request, AllocationReceipt receipt) =>
        new(disposition, Receipt(request, receipt));

    private static ReceiptV1 Receipt(JobRequestV1 request, AllocationReceipt receipt) =>
        new(1, request.Job, request.TenantId, request.InvocationId, request.OperationKey,
            receipt.WorkId.ToString("N"), request.Generation, receipt.AdmittedAt, request.AdmissionDeadline);
}
