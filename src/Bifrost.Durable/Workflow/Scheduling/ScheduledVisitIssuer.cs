using System.Text.Json;
using Bifrost.Contracts;
using Marten;
using Marten.Services;
using Npgsql;
using Strategos.Durable.Allocation;
using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services.Scheduling;

namespace Strategos.Durable.Workflow.Scheduling;

/// <summary>Joins a compiled occurrence's execution visit to its scheduler-owned PostgreSQL transaction.</summary>
internal sealed class ScheduledVisitIssuer(IDocumentStore documents, WorkflowActivationCatalog activations,
    DurableDispatchRoutes routes, DurableProducerCatalog catalog, IEnumerable<RemoteJobInput> inputs,
    IEnumerable<IReadOnlyDictionary<string, PostgresScheduleBindings>> installedBindings)
{
    private readonly Dictionary<JobKeyV1, RemoteJobInput> inputs = inputs.ToDictionary(input => input.Job);

    private readonly IReadOnlyDictionary<string, PostgresScheduleBindings>? installed = installedBindings.SingleOrDefault();

    internal PostgresScheduleBindings.Binding? Find(WorkflowOccurrence occurrence) =>
        installed is not null && installed.TryGetValue(occurrence.GraphDigest, out var deployment) ? deployment.Resolve(occurrence) : null;

    internal bool Recognizes(WorkflowOccurrence occurrence, PostgresScheduleBindings.Binding binding) =>
        ReferenceEquals(Find(occurrence), binding);

    internal IDocumentSession Open(NpgsqlTransaction tx) =>
        documents.LightweightSession(SessionOptions.ForTransaction(tx, shouldAutoCommit: false));

    internal async Task<WorkflowVisitDocument?> PrepareAsync(IDocumentSession session, NpgsqlTransaction tx, WorkflowOccurrence occurrence,
        PostgresScheduleBindings.Binding binding, Guid id, CancellationToken ct)
    {
        var scope = PostgresWorkflowScheduleJournal.GetRecoveryScope(occurrence.Scope);
        var origin = new ScheduledOrigin(occurrence.Scope.Key, occurrence.Generation, occurrence.RejectOnFull);
        var job = new JobKeyV1(occurrence.Scope.Service, occurrence.Job.Name, occurrence.Job.Version);
        var requested = new JobStartKeyV1(1, job, occurrence.Id);
        var address = new DispatchAddress(scope.Tenant, scope.Scope, occurrence.Generation, id);
        var prior = await session.LoadAsync<WorkflowVisitDocument>(id, ct).ConfigureAwait(false);
        if (prior is not null)
        {
            return prior.Origin?.Key == requested && prior.Origin.Schedule == origin && prior.Visit.Intent.Address == address &&
                prior.Visit.Intent.Run.GraphDigest == occurrence.GraphDigest ? prior : null;
        }

        // Old scheduled delivery kept its immutable raw request even when capacity prevented admission.
        // Adopt only a never-issued row belonging to this occurrence. A work ID or unknown prior lease
        // prevents creating a fresh worker entitlement for a possibly running external effect.
        if (await PostgresAllocator.LockGenerationAsync(tx, scope.Tenant, scope.Scope, ct).ConfigureAwait(false) != occurrence.Generation) return null;
        string? oldPayload = null;
        await using (var legacy = new NpgsqlCommand("""
            SELECT payload, scope=$3 AND generation=$4 AND operation_key=$5 AND pool=$6 AND deadline=$7
                AND work_id IS NULL AND ever_leased IS FALSE AND first_grant_after IS NULL AND pruned_at IS NULL
                AND lease_id IS NULL AND external_recheck_at IS NULL AND outcome_kind IS NULL
                AND request_fingerprint=sha256(convert_to(payload,'UTF8'))
            FROM strategos_allocation.intent WHERE tenant=$1 AND invocation_id=$2 FOR UPDATE
            """, tx.Connection, tx))
        {
            legacy.Parameters.AddWithValue(scope.Tenant);
            legacy.Parameters.AddWithValue(id);
            legacy.Parameters.AddWithValue(scope.Scope);
            legacy.Parameters.AddWithValue(occurrence.Generation);
            legacy.Parameters.AddWithValue(occurrence.Id);
            legacy.Parameters.AddWithValue(binding.Route.Pool);
            legacy.Parameters.AddWithValue(occurrence.AdmissionDeadline.ToUniversalTime());
            await using var row = await legacy.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await row.ReadAsync(ct).ConfigureAwait(false))
            {
                if (await row.IsDBNullAsync(0, ct).ConfigureAwait(false) || await row.IsDBNullAsync(1, ct).ConfigureAwait(false) || !row.GetBoolean(1)) return null;
                oldPayload = row.GetString(0);
            }
        }

        var activation = activations.Current;
        var compiled = catalog.Find(activation, job);
        var route = routes.Find(occurrence.GraphDigest, occurrence.Job);
        if (activation.Manifest.GraphDigest != occurrence.GraphDigest || compiled is null || route is null ||
            route.Pool != binding.Route.Pool || route.Limits != binding.Route.Limits || route.Pending != binding.Route.Pending ||
            route.Priority != binding.Route.Priority || compiled.InputSchema != binding.Projection.Output ||
            !this.inputs.TryGetValue(job, out var input)) return null;

        var payload = oldPayload is null ? binding.Projection.Project(occurrence.Projection) : JsonSerializer.Deserialize<JsonElement>(oldPayload);
        var wire = new JobRequestV1(1, job, scope.Tenant, id.ToString("N"), occurrence.Id, occurrence.Generation,
            compiled.InputSchema, payload, occurrence.AdmissionDeadline);
        if (!input.Accepts(wire)) return null;
        var bytes = oldPayload is null ? JsonSerializer.SerializeToUtf8Bytes(payload) : System.Text.Encoding.UTF8.GetBytes(oldPayload);
        var selected = routes.SelectSubmission(occurrence.GraphDigest, occurrence.Job, compiled.ResultSchema, bytes);
        if (oldPayload is not null && selected is not null) return null;
        var retry = route.StandaloneRetry;
        var deadline = occurrence.AdmissionDeadline;
        if (selected is not null)
        {
            if (!selected.IsValid(retry)) return null;
            if (selected.Deadline is { } cutoff && cutoff < deadline) deadline = DurableDispatchRoutes.CeilingMicrosecond(cutoff);
            selected = selected with { Deadline = deadline };
            if (selected.MaximumFailures is { } max) retry = new(max, retry?.Delay ?? TimeSpan.Zero);
        }

        var run = new WorkflowRunIdentity(scope.Tenant, scope.Scope, occurrence.Generation, new("schedule", 1), occurrence.GraphDigest)
        {
            ActivationId = activation.Manifest.Identity,
        };
        var intent = new DispatchIntent(run, "schedule", id, id, occurrence.Job, compiled.InputSchema, compiled.ResultSchema,
            occurrence.Id, deadline, [.. bytes]) { Executable = activation.Manifest.GetExecutable(occurrence.Job), AuthoredRetry = retry };
        var visit = routes.CreateVisit(intent) with
        {
            Origin = new(requested, $"schedule:{occurrence.Scope.Key}", activation.Manifest.CanonicalJson) { Schedule = origin },
            Submission = selected,
        };
        return selected is null ? visit : visit with { Route = visit.Route with { WorkClass = selected.WorkClass } };
    }
}
