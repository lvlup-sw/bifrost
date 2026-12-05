using System.Security.Cryptography;

using Bifrost.Contracts;
using Marten;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services.Compilation;

namespace Strategos.Durable.Workflow;

/// <summary>Source fields copied from the original writer at the approved, frozen handoff.</summary>
public sealed record HistoricalWorkIdentity(string Tenant, RetainedBifrostWork Work, long Revision, string JobType,
    int SchemaVersion, string RequestId, Guid? ParentWorkId, Guid? RootWorkId, string PayloadSha256);

/// <summary>The native receipt and immutable worker authority explicitly recorded by the host that completed the transfer.</summary>
public sealed record ImportedWorkHandoff(HistoricalWorkIdentity Historical, JobKeyV1 Job, DispatchAddress Address,
    Guid WorkId, string GraphDigest, string ActivationId, ActivatedJobExecutable Executable, string InputSchema,
    string ResultSchema, DateTimeOffset Deadline, string NativePool, Guid? EffectId);

/// <summary>Grants use of one frozen, verified source-to-native handoff for a stop decision.</summary>
public interface IImportedWorkStopAccess
{
    /// <summary>Verifies the current grant for the actor, original source, native target and stop decision.</summary>
    ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, ImportedWorkHandoff handoff, Guid decision, string reason, CancellationToken ct);
}

/// <summary>Stops only a native receipt explicitly recorded at an approved historical handoff.</summary>
public sealed class DurableImportedWorkStop : IImportedWorkStop
{
    private readonly IReadOnlyDictionary<(string Tenant, RetainedBifrostWork Work), ImportedWorkHandoff> bindings;
    private readonly RetainedBifrostJournal archive;
    private readonly IImportedWorkStopAccess access;
    private readonly DurableRemoteJobAdmission admissions;
    private readonly WorkflowTransactions transactions;
    private readonly IRemoteWorkflowWorkStopAccess nativeAccess;

    internal DurableImportedWorkStop(IReadOnlyDictionary<(string Tenant, RetainedBifrostWork Work), ImportedWorkHandoff> bindings,
        RetainedBifrostJournal archive, IImportedWorkStopAccess access, DurableRemoteJobAdmission admissions,
        WorkflowTransactions transactions, IRemoteWorkflowWorkStopAccess nativeAccess) =>
        (this.bindings, this.archive, this.access, this.admissions, this.transactions, this.nativeAccess) =
            (bindings, archive, access, admissions, transactions, nativeAccess);

    /// <summary>Rechecks the archived identity and both operator grants. The original database remains read-only.</summary>
    public async ValueTask<RemoteJobWorkStop> RequestStopAsync(RemoteJobPrincipal principal, RetainedBifrostWork original,
        long sourceRevision, long nativeRevision, Guid decision, string reason, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(original);
        if (!this.bindings.TryGetValue((principal.TenantId, original), out var handoff) ||
            !await this.access.AllowsAsync(principal, handoff, decision, reason, ct).ConfigureAwait(false))
            return new(RemoteJobWorkStopStatus.NotFound);
        var frozen = await this.archive.ReadHandoffIdentityAsync(principal, original, ct).ConfigureAwait(false);
        if (frozen is null) return new(RemoteJobWorkStopStatus.NotFound);
        if (frozen != handoff.Historical || sourceRevision != frozen.Revision) return new(RemoteJobWorkStopStatus.Conflict);
        var authority = new HandoffStopAccess(this.nativeAccess, this.access, handoff);
        return await this.admissions.RequestWorkStopAsync(this.transactions, authority, principal, handoff.Job,
            handoff.WorkId, decision, nativeRevision, reason, ct, handoff).ConfigureAwait(false);
    }

    private sealed class HandoffStopAccess(IRemoteWorkflowWorkStopAccess native, IImportedWorkStopAccess original, ImportedWorkHandoff handoff)
        : IRemoteWorkflowWorkStopAccess
    {
        public async ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, Guid decisionId, string reason, CancellationToken ct) =>
            await original.AllowsAsync(principal, handoff, decisionId, reason, ct).ConfigureAwait(false) &&
            await native.AllowsAsync(principal, intent, decisionId, reason, ct).ConfigureAwait(false);
    }
}

/// <summary>Binds an operator's immutable handoff manifest for an already fenced source writer.</summary>
public static class DurableImportedWorkStopRegistration
{
    /// <summary>Registers the host's approved manifest. Each original identity and native target must be unique.</summary>
    public static IServiceCollection AddDurableImportedWorkStop<TAccess>(this IServiceCollection services,
        Func<IServiceProvider, IEnumerable<ImportedWorkHandoff>> loadApproved) where TAccess : class, IImportedWorkStopAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(loadApproved);
        services.AddSingleton(provider => new Manifest(Validate(loadApproved(provider))));
        services.TryAddScoped<IImportedWorkStopAccess, TAccess>();
        services.AddScoped(provider => new DurableImportedWorkStop(provider.GetRequiredService<Manifest>().Bindings,
            provider.GetRequiredService<RetainedBifrostJournal>(), provider.GetRequiredService<IImportedWorkStopAccess>(),
            provider.GetRequiredService<DurableRemoteJobAdmission>(), provider.GetRequiredService<WorkflowTransactions>(),
            provider.GetRequiredService<IRemoteWorkflowWorkStopAccess>()));
        services.AddScoped<IImportedWorkStop>(provider => provider.GetRequiredService<DurableImportedWorkStop>());
        return services;
    }

    private sealed record Manifest(IReadOnlyDictionary<(string Tenant, RetainedBifrostWork Work), ImportedWorkHandoff> Bindings);

    private static IReadOnlyDictionary<(string Tenant, RetainedBifrostWork Work), ImportedWorkHandoff> Validate(IEnumerable<ImportedWorkHandoff> approved)
    {
        var bindings = approved.ToDictionary(x => (x.Historical.Tenant, x.Historical.Work));
        if (bindings.Values.Any(x => x.Address.Tenant != x.Historical.Tenant || x.Address.InvocationId == Guid.Empty ||
            x.WorkId == Guid.Empty || x.Historical.Work.WorkId == Guid.Empty || x.Historical.Revision < 1 ||
            x.Historical.SchemaVersion < 1 || string.IsNullOrWhiteSpace(x.NativePool)) ||
            bindings.Values.Select(x => (x.Address.Tenant, x.WorkId)).Distinct().Count() != bindings.Count)
            throw new ArgumentException("A handoff must identify one distinct native receipt within its original tenant.", nameof(approved));
        return bindings;
    }
}

public sealed partial class RetainedBifrostJournal
{
    internal async ValueTask<HistoricalWorkIdentity?> ReadHandoffIdentityAsync(RemoteJobPrincipal principal, RetainedBifrostWork work, CancellationToken ct)
    {
        if (!await this.AllowsAsync(principal, work, true, ct).ConfigureAwait(false)) return null;
        await using var query = this.source.CreateCommand($"""
            SELECT revision, job_type, schema_version, request_id, parent_work_id, root_work_id,
                encode(sha256(convert_to(COALESCE(payload_text, payload::text), 'UTF8')), 'hex')
            FROM "{this.schema}".work WHERE pool COLLATE pg_catalog."C" = $1 AND tenant COLLATE pg_catalog."C" = $2 AND work_id = $3
            """);
        Bind(query, principal, work);
        await using var row = await query.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await row.ReadAsync(ct).ConfigureAwait(false) || await row.IsDBNullAsync(1, ct).ConfigureAwait(false) || await row.IsDBNullAsync(3, ct).ConfigureAwait(false) || await row.IsDBNullAsync(6, ct).ConfigureAwait(false)) return null;
        return new(principal.TenantId, work, row.GetInt64(0), row.GetString(1), row.GetInt32(2), row.GetString(3),
            await row.IsDBNullAsync(4, ct).ConfigureAwait(false) ? null : row.GetGuid(4), await row.IsDBNullAsync(5, ct).ConfigureAwait(false) ? null : row.GetGuid(5), row.GetString(6));
    }
}

internal sealed partial class DurableRemoteJobAdmission
{
    private static async Task<bool> MatchesHandoffAsync(WorkflowTransactionContext context, WorkflowVisitDocument visit,
        ImportedWorkHandoff binding, CancellationToken ct)
    {
        var intent = visit.Visit.Intent;
        if (intent.Address != binding.Address || visit.Visit.WorkId != binding.WorkId || visit.Route.Pool != binding.NativePool ||
            intent.Run.GraphDigest != binding.GraphDigest || intent.Run.ActivationId != binding.ActivationId ||
            intent.Executable != binding.Executable || intent.InputSchema != binding.InputSchema || intent.ResultSchema != binding.ResultSchema ||
            intent.AdmissionDeadline != binding.Deadline || binding.Historical.PayloadSha256 != Convert.ToHexStringLower(SHA256.HashData(intent.InputBytes.AsSpan())))
            return false;
        var last = await context.Documents.Query<WorkflowSupervisorLaunch>().Where(x => x.WorkId == binding.WorkId)
            .OrderByDescending(x => x.Number).FirstOrDefaultAsync(ct).ConfigureAwait(false);
        return (last?.Request.EffectId ?? visit.InheritedEffectId) == binding.EffectId;
    }
}
