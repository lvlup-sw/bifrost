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

        // A historical raw allocation has no certified executable or effect provenance.
        await using var exists = new NpgsqlCommand("SELECT EXISTS(SELECT FROM strategos_allocation.intent WHERE tenant=$1 AND invocation_id=$2)", tx.Connection, tx);
        exists.Parameters.AddWithValue(scope.Tenant);
        exists.Parameters.AddWithValue(id);
        if (await exists.ExecuteScalarAsync(ct).ConfigureAwait(false) is true) return null;

        var activation = activations.Current;
        var compiled = catalog.Find(activation, job);
        var route = routes.Find(occurrence.GraphDigest, occurrence.Job);
        if (activation.Manifest.GraphDigest != occurrence.GraphDigest || compiled is null || route is null ||
            route.Pool != binding.Route.Pool || route.Limits != binding.Route.Limits || route.Pending != binding.Route.Pending ||
            route.Priority != binding.Route.Priority || compiled.InputSchema != binding.Projection.Output ||
            !this.inputs.TryGetValue(job, out var input)) return null;

        var payload = binding.Projection.Project(occurrence.Projection);
        var wire = new JobRequestV1(1, job, scope.Tenant, id.ToString("N"), occurrence.Id, occurrence.Generation,
            compiled.InputSchema, payload, occurrence.AdmissionDeadline);
        if (!input.Accepts(wire)) return null;
        var bytes = JsonSerializer.SerializeToUtf8Bytes(payload);
        var selected = routes.SelectSubmission(occurrence.GraphDigest, occurrence.Job, compiled.ResultSchema, bytes);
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
