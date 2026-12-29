using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services.Scheduling;
using Npgsql;

namespace Bifrost.Durable.Workflow.Scheduling;

/// <summary>Joins a compiled occurrence's execution visit to its scheduler-owned PostgreSQL transaction.</summary>
internal sealed class ScheduledVisitIssuer(VisitAndResultStore documents, WorkflowActivationCatalog activations,
    DurableDispatchRoutes routes, DurableProducerCatalog catalog, IEnumerable<RemoteJobInput> inputs,
    IEnumerable<IReadOnlyDictionary<string, PostgresScheduleBindings>> installedBindings)
{
    private readonly Dictionary<JobKeyV1, RemoteJobInput> inputs = inputs.ToDictionary(input => input.Job);

    private readonly IReadOnlyDictionary<string, PostgresScheduleBindings>? installed = installedBindings.SingleOrDefault();

    /// <summary>
    /// Projects a new input only when there is no recorded input to replay. The projection is a function of the program, so a
    /// fault fails the same way on each try: it is a fault before a run exists (DR-5), and the occurrence is settled as
    /// failed with the evidence instead of being offered again.
    /// </summary>
    /// <param name="binding">The binding of the occurrence.</param>
    /// <param name="occurrence">The occurrence.</param>
    /// <param name="input">The projected input, or the default value when the projection failed.</param>
    /// <returns>Null when the projection succeeded, or the outcome of the failure.</returns>
    internal static WorkflowKernel.DecisionFailureOutcome? Materialize(
        PostgresScheduleBindings.Binding binding, WorkflowOccurrence occurrence, out JsonElement input)
    {
        try
        {
            input = binding.Projection.Materialize(occurrence);
            return null;
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            input = default;
            return WorkflowKernel.DecisionFailureOutcome.NoRun(WorkflowKernel.DecisionFailure.Of(
                error, WorkflowKernel.DecisionInputKind.Job, occurrence.Job.Name, occurrence.Id));
        }
    }

    internal PostgresScheduleBindings.Binding? Find(WorkflowOccurrence occurrence)
    {
        if (installed is null || !installed.TryGetValue(occurrence.GraphDigest, out var deployment))
        {
            return null;
        }

        return deployment.Resolve(occurrence) is { Route: not null } job ? job : null;
    }

    internal void ValidatePolicy(WorkflowSchedule schedule)
    {
        var route = routes.Find(schedule.GraphDigest, schedule.Definition.Job);
        if (route is null || installed is null || !installed.ContainsKey(schedule.GraphDigest) ||
            schedule.AttemptRetry?.MaxAttempts > (route.StandaloneRetry?.MaxAttempts ?? 1))
        {
            throw new ArgumentException("A calendar needs an installed job route and cannot raise its standalone retry ceiling.", nameof(schedule));
        }
    }

    internal bool Recognizes(WorkflowOccurrence occurrence, PostgresScheduleBindings.Binding binding) =>
        ReferenceEquals(Find(occurrence), binding);

    internal VisitAndResultSession Open(NpgsqlTransaction tx) =>
        documents.LightweightSession(tx);

    // Old scheduled delivery kept its immutable raw request even when capacity prevented admission.
    // Adopt only a never-issued row belonging to this occurrence. A work ID or unknown prior lease
    // prevents creating a fresh worker entitlement for a possibly running external effect.
    // A digest-only rebind moves a pending occurrence to the new graph after a full pool deferred it,
    // so its saved visit names the old graph. That visit is replaced, never rewritten: the same
    // never-issued proof must hold, and the replacement keeps the recorded payload, so the identity
    // and the pinned input stay as they were. Issued work under the old graph is never replaced.
    internal async Task<(WorkflowVisitDocument? Visit, WorkflowKernel.DecisionFailureOutcome? Failure)> PrepareAsync(
        VisitAndResultSession session, NpgsqlTransaction tx, WorkflowOccurrence occurrence,
        PostgresScheduleBindings.Binding binding, Guid id, CancellationToken cancellationToken)
    {
        var scope = PostgresWorkflowScheduleJournal.GetRecoveryScope(occurrence.Scope);
        var origin = new ScheduledOrigin(occurrence.Scope.Key, occurrence.Generation, occurrence.RejectOnFull);
        var job = new JobKeyV1(occurrence.Scope.Service, occurrence.Job.Name, occurrence.Job.Version);
        var requested = new JobStartKeyV1(1, job, occurrence.Id);
        var address = new DispatchAddress(scope.Tenant, scope.Scope, occurrence.Generation, id);
        var prior = await session.LoadAsync<WorkflowVisitDocument>(id, cancellationToken);
        if (prior is not null)
        {
            if (prior.Origin?.Key != requested || prior.Origin.Schedule != origin || prior.Visit.Intent.Address != address)
            {
                return default;
            }

            if (prior.Visit.Intent.Run.GraphDigest == occurrence.GraphDigest)
            {
                return (prior, null);
            }
        }

        if (await PostgresAllocator.LockGenerationAsync(tx, scope.Tenant, scope.Scope, cancellationToken) != occurrence.Generation)
        {
            return default;
        }

        string? oldPayload = null;
        await using (var legacy = new NpgsqlCommand("""
            SELECT payload, scope=$3 AND generation=$4 AND operation_key=$5 AND pool=$6 AND deadline=$7
                AND work_id IS NULL AND ever_leased IS FALSE AND first_grant_after IS NULL AND pruned_at IS NULL
                AND lease_id IS NULL AND external_recheck_at IS NULL AND outcome_kind IS NULL
                AND request_fingerprint=sha256(convert_to(payload,'UTF8'))
            FROM bifrost_allocation.intent WHERE tenant=$1 AND invocation_id=$2 FOR UPDATE
            """, tx.Connection, tx))
        {
            PgParamBuilder.For(legacy.Parameters)
                .Text(scope.Tenant)
                .Uuid(id)
                .Text(scope.Scope)
                .BigInt(occurrence.Generation)
                .Text(occurrence.Id)
                .Text(binding.Route!.Pool)
                .TimestampTz(occurrence.AdmissionDeadline.ToUniversalTime());
            await using var row = await legacy.ExecuteReaderAsync(cancellationToken);
            if (await row.ReadAsync(cancellationToken))
            {
                var pg = PgRowReader.Over(row);
                if (pg.IsNull(0) || pg.BooleanOrNull(1) != true)
                {
                    return default;
                }

                oldPayload = pg.String(0);
            }
        }

        if (prior is not null && oldPayload is null) return default;
        var activation = activations.Current;
        var compiled = catalog.Find(activation, job);
        var route = routes.Find(occurrence.GraphDigest, occurrence.Job);
        if (activation.Manifest.GraphDigest != occurrence.GraphDigest || compiled is null || route is null ||
            binding.Route is null || route.Pool != binding.Route.Pool || route.Limits != binding.Route.Limits || route.Pending != binding.Route.Pending ||
            route.Priority != binding.Route.Priority || compiled.InputSchema != binding.Projection.Output ||
            !this.inputs.TryGetValue(job, out var input)) return default;

        JsonElement payload;
        if (oldPayload is not null)
        {
            payload = JsonSerializer.Deserialize(oldPayload, DurableDefaultJsonContext.Default.JsonElement);
        }
        else if (Materialize(binding, occurrence, out payload) is { } failure)
        {
            return (null, failure);
        }

        var wire = new JobRequestV1(1, job, scope.Tenant, id.ToString("N"), occurrence.Id, occurrence.Generation,
            compiled.InputSchema, payload, occurrence.AdmissionDeadline);
        if (!input.Accepts(wire)) return default;
        var bytes = oldPayload is null
            ? JsonSerializer.SerializeToUtf8Bytes(payload, DurableDefaultJsonContext.Default.JsonElement)
            : System.Text.Encoding.UTF8.GetBytes(oldPayload);
        var selected = routes.SelectSubmission(occurrence.GraphDigest, occurrence.Job, compiled.ResultSchema, bytes);
        if (oldPayload is not null && selected is not null) return default;
        if (occurrence.AttemptRetry?.MaxAttempts > (route.StandaloneRetry?.MaxAttempts ?? 1)) return default;
        var retry = occurrence.AttemptRetry ?? route.StandaloneRetry;
        var deadline = occurrence.AdmissionDeadline;
        if (selected is not null)
        {
            if (!selected.IsValid(retry)) return default;
            if (selected.Deadline is { } cutoff && cutoff < deadline) deadline = DurableDispatchRoutes.CeilingMicrosecond(cutoff);
            selected = selected with { Deadline = deadline };
            if (selected.MaximumFailures is { } max) retry = new(max, retry?.Delay ?? TimeSpan.Zero);
        }

        var run = new WorkflowRunIdentity(scope.Tenant, scope.Scope, occurrence.Generation, new("schedule", 1), occurrence.GraphDigest)
        {
            ActivationId = activation.Manifest.Identity,
        };
        var intent = new DispatchIntent(run, "schedule", id, id, occurrence.Job, compiled.InputSchema, compiled.ResultSchema,
            occurrence.Id, deadline, [.. bytes])
        {
            Executable = activation.Manifest.GetExecutable(occurrence.Job),
            AuthoredRetry = retry,
            ExecutionTimeout = occurrence.ExecutionTimeout,
        };
        var visit = routes.CreateVisit(intent) with
        {
            Origin = new(requested, $"schedule:{occurrence.Scope.Key}", activation.Manifest.CanonicalJson) { Schedule = origin },
            Submission = selected,
        };
        return (selected is null ? visit : visit with { Route = visit.Route with { WorkClass = selected.WorkClass } }, null);
    }
}
