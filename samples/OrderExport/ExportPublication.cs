using System.Text.Json;

using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Marten;

using Npgsql;

using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Effects;
using Strategos.Execution.Continuation;
using Strategos.Services;

namespace Strategos.Samples.OrderExport;

internal enum PublicationDisposition
{
    Superseded,
    Waiting,
    Paused,
    Advisory,
    Created,
    Existing,
    Reconcile,
}

internal sealed record PublicationResult(PublicationDisposition Disposition, string? Path = null, string? Sha256 = null);

internal sealed class ExportPublication(
    ExportGenerationFence fence, IDocumentStore documents, string candidates,
    ExportFileDestination destination, WorkflowEffectJournal effects, IServiceScopeFactory scopes)
{
    internal Task<WorkflowStartResult> StartAsync(WorkflowRunIdentity run, ExportState initial, CancellationToken ct) =>
        this.StartAsync(run, initial, OrderExportDefinition.Workflows.ExportBatchV2, ct);

    internal Task<WorkflowStartResult> StartAsync(WorkflowRunIdentity run, PrepareExportState initial, CancellationToken ct) =>
        this.StartAsync(run, initial, OrderExportDefinition.Workflows.PrepareExportV2, ct);

    private Task<WorkflowStartResult> StartAsync<T>(WorkflowRunIdentity run, T initial, WorkflowHandle<T> handle, CancellationToken ct) =>
        fence.ExecuteAsync(run.Tenant, run.Scope, async (_, token) =>
        {
            await using var scope = scopes.CreateAsyncScope();
            var authority = scope.ServiceProvider.GetRequiredService<ExportProducer>();
            authority.AuthorizeRun(run);
            return await scope.ServiceProvider.GetRequiredService<IWorkflowClient>()
                .StartWorkflowAsync(handle, initial, authority.Delivery, token);
        }, ct);

    // An uncertain send stays in the journal until the exact destination can prove its result.
    internal Task<PublicationResult> PublishAsync(WorkflowRunIdentity run, bool paused, bool advisory, CancellationToken ct) =>
        fence.ExecuteAsync(run.Tenant, run.Scope, async (connection, token) =>
        {
            await using var active = new NpgsqlCommand(
                """
                SELECT generation FROM strategos_allocation.generation
                WHERE tenant = $1 AND scope = $2
                """, connection);
            active.Parameters.AddWithValue(run.Tenant);
            active.Parameters.AddWithValue(run.Scope);
            if (await active.ExecuteScalarAsync(token) is not long generation || generation != run.Generation)
            {
                return new PublicationResult(PublicationDisposition.Superseded);
            }

            if (await this.ReadPublicationAsync(run, token) is not { } publication)
            {
                return new PublicationResult(PublicationDisposition.Waiting);
            }

            if (paused)
            {
                return new PublicationResult(PublicationDisposition.Paused);
            }

            try
            {
                var artifact = publication.Output.Artifact;
                var bytes = await File.ReadAllBytesAsync(LocalExportWorker.FilePath(candidates, artifact.Location), token);
                string digest = LocalExportWorker.Digest(bytes);
                if (artifact.Sha256 != digest || bytes.LongLength != artifact.Length)
                {
                    return new PublicationResult(PublicationDisposition.Reconcile);
                }

                return advisory
                    ? new PublicationResult(PublicationDisposition.Advisory, Sha256: digest)
                    : await this.PublishVerifiedAsync(publication, bytes, token).ConfigureAwait(false);
            }
            catch (Exception error) when (error is IOException or ExportDestinationConflictException)
            {
                return new PublicationResult(PublicationDisposition.Reconcile);
            }
        }, ct);

    // A file with no authorized case is not evidence of an Order Export send.
    private async Task<PublicationResult> PublishVerifiedAsync(PinnedPublication publication, byte[] bytes, CancellationToken ct)
    {
        var (anchor, _, receipt, intent) = publication;
        if (await effects.ReadPublicationCaseAsync(anchor, intent.Key, ct).ConfigureAwait(false) is { } existing)
        {
            return await this.ObserveFileAsync(publication, existing, ct).ConfigureAwait(false)
                ? this.Published(publication, created: false)
                : new(PublicationDisposition.Reconcile);
        }

        if (await destination.ReadAsync(receipt.RelativePath, ct).ConfigureAwait(false) is not null)
        {
            return new(PublicationDisposition.Reconcile);
        }

        var grant = await effects.AuthorizePublicationAsync(anchor, intent, ct).ConfigureAwait(false);
        if (grant is { Disposition: WorkflowEffectDisposition.BlockedByPriorPublication, Case: { } prior } &&
            await this.ObservePriorAsync(anchor.Run, prior, ct).ConfigureAwait(false))
        {
            grant = await effects.AuthorizePublicationAsync(anchor, intent, ct).ConfigureAwait(false);
        }

        if (grant is not { Disposition: WorkflowEffectDisposition.SendAuthorized, Case: { } authorized })
        {
            return new(PublicationDisposition.Reconcile);
        }

        var created = await destination.CreateAsync(receipt.RelativePath, bytes, ct).ConfigureAwait(false);
        return await this.ObserveFileAsync(publication, authorized, ct).ConfigureAwait(false)
            ? this.Published(publication, created)
            : new(PublicationDisposition.Reconcile);
    }

    private async Task<bool> ObservePriorAsync(WorkflowRunIdentity run, WorkflowEffectCase prior, CancellationToken ct)
    {
        var anchor = await effects.ReadPublicationAnchorAsync(prior.Address, prior.Id, ct).ConfigureAwait(false);
        return anchor is not null && anchor.Run.Tenant == run.Tenant && anchor.Run.Scope == run.Scope &&
            anchor.Run.Generation < run.Generation &&
            await this.ReadPublicationAsync(anchor.Run, ct).ConfigureAwait(false) is { } publication &&
            publication.Anchor == anchor && await this.ObserveFileAsync(publication, prior, ct).ConfigureAwait(false);
    }

    private async Task<bool> ObserveFileAsync(PinnedPublication publication, WorkflowEffectCase record, CancellationToken ct)
    {
        if (record.Intent != publication.Intent ||
            await destination.ReadAsync(publication.Receipt.RelativePath, ct).ConfigureAwait(false) != publication.Receipt)
        {
            return false;
        }

        var proof = new WorkflowEffectObservation.Applied(publication.Receipt.Proof);
        if (record.Observation is WorkflowEffectObservation.Applied existing)
        {
            return existing == proof;
        }

        var recorded = await effects.ObservePublicationAsync(publication.Anchor, record.Id, record.Revision, proof, ct).ConfigureAwait(false);
        return recorded.Case?.Observation == proof;
    }

    private async Task<PinnedPublication?> ReadPublicationAsync(WorkflowRunIdentity run, CancellationToken ct)
    {
        await using var session = documents.QuerySession();
        var work = await session.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(run), ct);
        if (work is null || work.Run with { ActivationId = run.ActivationId } != run ||
            (run.ActivationId is not null && work.Run.ActivationId != run.ActivationId) ||
            (run.Workflow == OrderExportDefinition.Preparation
                ? work.State.Deserialize(ExportJson.Default.PrepareExportState)?.Export
                : work.State.Deserialize(ExportJson.Default.ExportState)) is not { Result: { } output } state ||
            await effects.ReadPublicationAnchorAsync(work.Run, ct).ConfigureAwait(false) is not { } anchor ||
            work.Revision != anchor.WorkflowRevision)
        {
            return null;
        }

        if (output.Artifact.MediaType != "text/csv" || output.Source != state.Source || output.Rows != state.Rows.Length ||
            !ExportSourceSnapshot.Matches(state.Source, state.Rows) ||
            !output.Artifact.Location.StartsWith(new OperationKey(run.Tenant).Value + "/", StringComparison.Ordinal) ||
            output.EffectId == Guid.Empty)
        {
            throw new InvalidOperationException("The committed export does not identify the pinned source and tenant artifact.");
        }

        var item = output.EffectId.ToString("N");
        var receipt = new ExportFileReceipt(ExportFileDestination.RelativePath(anchor.Outcome.Address, item),
            output.Artifact.Length, output.Artifact.Sha256);
        var intent = new WorkflowEffectIntent(new(anchor.Outcome.Address.InvocationId, item),
            destination.Identity, receipt.Fingerprint, TimeSpan.Zero);
        return new(anchor, output, receipt, intent);
    }

    private PublicationResult Published(PinnedPublication publication, bool created) =>
        new(created ? PublicationDisposition.Created : PublicationDisposition.Existing,
            destination.PathFor(publication.Receipt.RelativePath), publication.Receipt.Sha256);

    private sealed record PinnedPublication(
        WorkflowPublicationAnchor Anchor, ExportResult Output, ExportFileReceipt Receipt, WorkflowEffectIntent Intent);
}
