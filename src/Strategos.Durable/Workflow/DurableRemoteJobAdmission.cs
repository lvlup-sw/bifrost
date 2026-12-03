using System.Data;
using System.Text.Json;
using System.Text;

using Bifrost.Contracts;

using Marten;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Npgsql;

using Strategos.Durable.Allocation;
using Strategos.Execution;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow;

/// <summary>Checks a producer's current authority to submit or inspect a particular persisted workflow visit.</summary>
public interface IRemoteWorkflowVisitAccess
{
    /// <summary>Checks the authenticated actor and job against the tenant, scope and generation.</summary>
    ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, bool submit, CancellationToken cancellationToken);
}

/// <summary>Registers remote dispatch for requests issued by the same durable workflow store.</summary>
public static class DurableRemoteJobRegistration
{
    /// <summary>Connects the carrier-independent admission port to the existing dispatcher and receipts.</summary>
    /// <remarks>The dispatcher host must also register its <see cref="IRemoteWorkflowVisitAccess"/> policy.</remarks>
    public static IServiceCollection AddStrategosDurableRemoteJobAdmission(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddScoped<IRemoteJobAdmission>(provider => new DurableRemoteJobAdmission(
            provider.GetRequiredService<IDocumentStore>(), DurableWorkflowRegistration.DataSource(provider),
            provider.GetRequiredService<WorkflowActivationCatalog>(), provider.GetRequiredService<PostgresAllocator>(),
            provider.GetRequiredService<DurableDispatcher>(), provider.GetRequiredService<IRemoteWorkflowVisitAccess>()));
        return services;
    }
}

internal sealed class DurableRemoteJobAdmission(IDocumentStore documents, NpgsqlDataSource database,
    WorkflowActivationCatalog activations, PostgresAllocator allocator, DurableDispatcher dispatcher, IRemoteWorkflowVisitAccess access)
    : IRemoteJobAdmission
{
    public ValueTask<RemoteJobAdmission> SubmitAsync(
        RemoteJobPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken = default) =>
        this.HandleAsync(principal, request, submit: true, cancellationToken);

    public ValueTask<RemoteJobAdmission> FindReceiptAsync(
        RemoteJobPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken = default) =>
        this.HandleAsync(principal, request, submit: false, cancellationToken);

    private async ValueTask<RemoteJobAdmission> HandleAsync(
        RemoteJobPrincipal principal, JobRequestV1 request, bool submit, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(request);
        if (request.SchemaVersion != 1 || principal.TenantId != request.TenantId || request.Job.Service != activations.Current.Manifest.Service ||
            !Guid.TryParseExact(request.InvocationId, "N", out Guid invocationId) || invocationId == Guid.Empty)
        {
            return new(RemoteJobAdmissionDisposition.NotFound);
        }

        await using var session = documents.QuerySession();
        var visit = await session.LoadAsync<WorkflowVisitDocument>(invocationId, ct).ConfigureAwait(false);
        if (visit is null || visit.Visit.Intent is not { } intent || intent.Run.Tenant != principal.TenantId ||
            !await access.AllowsAsync(principal, intent, submit, ct).ConfigureAwait(false))
        {
            return new(RemoteJobAdmissionDisposition.NotFound);
        }

        if (intent.Job.Name != request.Job.Job || intent.Job.Version != request.Job.Version ||
            intent.Run.Generation != request.Generation || intent.OperationKey != request.OperationKey ||
            intent.InputSchema != request.InputSchema || intent.AdmissionDeadline != request.AdmissionDeadline ||
            request.Input.ValueKind == JsonValueKind.Undefined ||
            !intent.InputBytes.AsSpan().SequenceEqual(Encoding.UTF8.GetBytes(request.Input.GetRawText())))
        {
            return new(RemoteJobAdmissionDisposition.Conflict);
        }

        var (receipt, eligible) = await this.ReadAsync(visit, ct).ConfigureAwait(false);
        if (receipt is not null)
        {
            return Result(RemoteJobAdmissionDisposition.Existing, request, receipt);
        }

        if (!submit)
        {
            return new(RemoteJobAdmissionDisposition.NotFound);
        }

        if (!eligible)
        {
            return new(RemoteJobAdmissionDisposition.Full);
        }

        var decision = await dispatcher.AdmitAsync(new DurableAdmissionMessage(intent.Address, visit.WakeAt, visit.WakeToken),
            cancellationToken: ct).ConfigureAwait(false);
        return decision.Status switch
        {
            AdmissionStatus.Accepted => Result(RemoteJobAdmissionDisposition.Admitted, request, decision.Receipt!),
            AdmissionStatus.Duplicate => Result(RemoteJobAdmissionDisposition.Existing, request, decision.Receipt!),
            AdmissionStatus.Expired => new(RemoteJobAdmissionDisposition.DeadlineElapsed),
            AdmissionStatus.Superseded or AdmissionStatus.Pruned or AdmissionStatus.Conflict => new(RemoteJobAdmissionDisposition.Conflict),
            AdmissionStatus.Full or AdmissionStatus.PendingOverloaded => new(RemoteJobAdmissionDisposition.Full),
            _ => new(RemoteJobAdmissionDisposition.NotFound),
        };
    }

    private async Task<(AllocationReceipt? Receipt, bool Eligible)> ReadAsync(WorkflowVisitDocument visit, CancellationToken ct)
    {
        var intent = visit.Visit.Intent;
        await using var connection = await database.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct).ConfigureAwait(false);
        var receipt = await allocator.FindReceiptAsync(transaction, intent.Run.Tenant, intent.Run.Scope, visit.Route.Pool,
            intent.OperationKey, ct).ConfigureAwait(false);
        if (receipt is not null && receipt.InvocationId != intent.InvocationId)
        {
            throw new InvalidOperationException("The retained receipt belongs to a different persisted workflow visit.");
        }

        bool eligible = true;
        if (receipt is null && visit.WakeAt is { } due)
        {
            await using var clock = new NpgsqlCommand("SELECT clock_timestamp() >= $1", connection, transaction);
            clock.Parameters.AddWithValue(due.ToUniversalTime());
            eligible = await clock.ExecuteScalarAsync(ct).ConfigureAwait(false) is true;
        }

        return (receipt, eligible);
    }

    private static RemoteJobAdmission Result(RemoteJobAdmissionDisposition disposition, JobRequestV1 request, AllocationReceipt receipt) =>
        new(disposition, new ReceiptV1(1, request.Job, request.TenantId, request.InvocationId, request.OperationKey,
            receipt.WorkId.ToString("N"), request.Generation, receipt.AdmittedAt, request.AdmissionDeadline));
}
