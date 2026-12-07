// =============================================================================
// <copyright file="LocalScheduleDelivery.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Frozen;
using System.Collections.Immutable;

using Strategos.Services;
using Strategos.Services.Compilation;
using Strategos.Services.Scheduling;

namespace Strategos.Execution.Scheduling;

/// <summary>One typed admission and named occurrence projection for a local schedule.</summary>
public sealed class LocalScheduleBinding
{
    private LocalScheduleBinding(
        string schedule,
        string projection,
        VersionedKey job,
        string schema,
        Func<WorkflowOccurrence, LocalDispatcher, Func<WorkflowOccurrence, (ScheduleSettlement Settlement, Guid? WorkId, string? Reason)>> prepare) =>
        (this.Schedule, this.Projection, this.Job, this.Schema, this.Prepare) = (schedule, projection, job, schema, prepare);

    internal string Schedule { get; }

    internal string Projection { get; }

    internal VersionedKey Job { get; }

    internal string Schema { get; }

    internal Func<WorkflowOccurrence, LocalDispatcher, Func<WorkflowOccurrence, (ScheduleSettlement Settlement, Guid? WorkId, string? Reason)>> Prepare { get; }

    /// <summary>Creates a binding for the exact compiled schedule key, job and named projection.</summary>
    public static LocalScheduleBinding Create<TRequest, TResult>(
        string schedule, string projection, TypedJob<TRequest, TResult> job, Func<ScheduleOccurrence, TRequest> project)
        => Create(schedule, projection, job, PoolWorkClass.Batch, project);

    /// <summary>Creates a local calendar delivery with a host-selected class for admission and ranking.</summary>
    public static LocalScheduleBinding Create<TRequest, TResult>(
        string schedule, string projection, TypedJob<TRequest, TResult> job, PoolWorkClass workClass, Func<ScheduleOccurrence, TRequest> project)
    {
        if (!Enum.IsDefined(workClass))
        {
            throw new ArgumentOutOfRangeException(nameof(workClass));
        }

        _ = new OperationKey(schedule);
        _ = new OperationKey(projection);
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(project);
        return new(schedule, projection, job.Key, job.Input.Id, (occurrence, dispatcher) =>
        {
            Span<byte> guidBytes = stackalloc byte[16];
            _ = Convert.FromHexString(occurrence.Id.AsSpan(0, 32), guidBytes, out _, out _);
            var invocation = new Guid(guidBytes);
            var request = new LocalDispatchRequest<TRequest>(occurrence.Scope.Tenant, invocation, new(occurrence.Id),
                occurrence.AdmissionDeadline, project(occurrence.Projection), workClass)
            {
                Scope = occurrence.Scope.Key,
                Generation = occurrence.Generation,
            };
            return candidate =>
            {
                var admission = dispatcher.TryDispatch(job, request);
                return admission.Outcome switch
                {
                    LocalAdmissionOutcome.Accepted => (ScheduleSettlement.Delivered, admission.Ticket?.WorkId, null),
                    LocalAdmissionOutcome.PoolFull or LocalAdmissionOutcome.TenantFull or LocalAdmissionOutcome.FairnessKeyFull or LocalAdmissionOutcome.WatermarkExceeded
                        when candidate.RejectOnFull =>
                        (ScheduleSettlement.Rejected, null, "Full"),
                    LocalAdmissionOutcome.PoolFull or LocalAdmissionOutcome.TenantFull or LocalAdmissionOutcome.FairnessKeyFull or LocalAdmissionOutcome.WatermarkExceeded or
                        LocalAdmissionOutcome.Stopped =>
                        (ScheduleSettlement.Deferred, null, null),
                    _ => (ScheduleSettlement.Reconcile, null, admission.Outcome.ToString()),
                };
            };
        });
    }
}

/// <summary>The complete set of local deliveries for one compiled dispatcher manifest.</summary>
public sealed class LocalScheduleBindings
{
    private readonly FrozenDictionary<string, (LocalScheduleBinding Binding, ScheduleDefinition Schedule)> resolvedBindings;
    private readonly DispatcherManifest manifest;

    /// <summary>Validates each registered projection and versioned job against the compiled schedules.</summary>
    public LocalScheduleBindings(DispatcherManifest manifest, IEnumerable<LocalScheduleBinding> bindings)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        ArgumentNullException.ThrowIfNull(bindings);
        this.manifest = manifest;
        var bySchedule = bindings.ToFrozenDictionary(binding => binding.Schedule, StringComparer.Ordinal);
        var jobs = manifest.Jobs.ToDictionary(job => job.Key);
        if (manifest.Schedules.Length == 0 || manifest.Schedules.Length != bySchedule.Count ||
            manifest.Schedules.Any(schedule => !bySchedule.TryGetValue(schedule.Key, out var binding) ||
                !jobs.TryGetValue(schedule.Job, out var job) || schedule.Job != binding.Job || job.InputSchema != binding.Schema ||
                schedule.Input is not { InputSchemas: [PlatformSchemas.Occurrence] } projection ||
                projection.Id != binding.Projection || projection.OutputSchema != binding.Schema))
        {
            throw new ArgumentException("The local schedules need one exact typed delivery binding each.", nameof(bindings));
        }

        var pairs = new Dictionary<string, (LocalScheduleBinding Binding, ScheduleDefinition Schedule)>(manifest.Schedules.Length, StringComparer.Ordinal);
        foreach (var schedule in manifest.Schedules)
        {
            pairs[schedule.Key] = (bySchedule[schedule.Key], schedule);
        }

        this.resolvedBindings = pairs.ToFrozenDictionary(StringComparer.Ordinal);
    }

    internal ImmutableArray<BindingReference> Projections => [.. this.manifest.Schedules.Select(schedule => schedule.Input!)];

    internal ImmutableArray<LogicalResource> Resources =>
        [.. this.manifest.Schedules.Select(schedule => new LogicalResource(LogicalResourceKind.Schedule, schedule.Key))];

    internal string Service => this.manifest.Header.ServiceKey;

    internal bool Matches(DispatcherManifest other) =>
        this.manifest.Header.ServiceKey == other.Header.ServiceKey && this.manifest.Header.GraphDigest == other.Header.GraphDigest &&
        this.manifest.Schedules.Length == other.Schedules.Length &&
        this.manifest.Schedules.Zip(other.Schedules).All(pair =>
            pair.First with { Input = null } == pair.Second with { Input = null } &&
            pair.Second.Input is { } otherInput && pair.First.Input is { } input && input.Id == otherInput.Id &&
            input.OutputSchema == otherInput.OutputSchema && input.InputSchemas.SequenceEqual(otherInput.InputSchemas, StringComparer.Ordinal));

    internal LocalScheduleBinding? Resolve(WorkflowOccurrence occurrence)
    {
        if (!string.Equals(occurrence.Scope.Service, this.Service, StringComparison.Ordinal)
            || !string.Equals(occurrence.GraphDigest, this.manifest.Header.GraphDigest, StringComparison.Ordinal)
            || !this.resolvedBindings.TryGetValue(occurrence.Scope.Key, out var entry))
        {
            return null;
        }

        var schedule = entry.Schedule;
        return schedule.Generation == occurrence.Generation
            && schedule.Job == occurrence.Job
            && schedule.Input is { } input
            && string.Equals(occurrence.Input.Id, input.Id, StringComparison.Ordinal)
            && string.Equals(occurrence.Input.OutputSchema, input.OutputSchema, StringComparison.Ordinal)
            && InputSchemasEqual(occurrence.Input.InputSchemas, input.InputSchemas)
                ? entry.Binding
                : null;
    }

    private static bool InputSchemasEqual(ImmutableArray<string> left, ImmutableArray<string> right)
    {
        if (left.Length != right.Length)
        {
            return false;
        }

        for (int i = 0; i < left.Length; i++)
        {
            if (!string.Equals(left[i], right[i], StringComparison.Ordinal))
            {
                return false;
            }
        }

        return true;
    }
}

/// <summary>Delivers due occurrences to a typed local dispatcher through the in-memory journal.</summary>
/// <remarks>State and its duplicate suppression have process lifetime semantics.</remarks>
public sealed class LocalScheduleDelivery(
    InMemoryWorkflowScheduleJournal journal, LocalDispatcher dispatcher, LocalScheduleBindings bindings, TimeProvider? clock = null)
{
    private readonly TimeProvider clock = clock ?? TimeProvider.System;
    private readonly WorkflowScheduleRunner runner = new(journal, clock);

#pragma warning disable CA2213 // SemaphoreSlim without AvailableWaitHandle holds no unmanaged handle
    private readonly SemaphoreSlim pass = new(1, 1);
#pragma warning restore CA2213

    internal TimeProvider Clock => this.clock;

    internal void NotifyHostFault(string errorType) =>
        journal.NotifyHostFault(bindings.Service, errorType, this.clock.GetUtcNow());

    // A finishing handler can trigger another occurrence before it goes idle.
    internal async Task DrainDueAsync(CancellationToken cancellationToken)
    {
        bool more;
        do
        {
            while (await this.RunDueAsync(64, null, cancellationToken).ConfigureAwait(false))
            {
                cancellationToken.ThrowIfCancellationRequested();
            }

            await dispatcher.WaitForIdleAsync(cancellationToken).ConfigureAwait(false);
            more = await this.RunDueAsync(64, null, cancellationToken).ConfigureAwait(false);
        }
        while (more);
    }

    /// <summary>Reconciles and offers a bounded batch for this service.</summary>
    public Task RunDueAsync(int limit, CancellationToken cancellationToken = default) =>
        this.RunDueAsync(limit, null, cancellationToken);

    internal Task RunDueForHostAsync(int limit, LocalScheduleHealth health, CancellationToken cancellationToken) =>
        this.RunDueAsync(limit, health, cancellationToken);

    private async Task<bool> RunDueAsync(int limit, LocalScheduleHealth? health, CancellationToken cancellationToken)
    {
        await this.pass.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            return await this.RunPassAsync(limit, health, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            this.pass.Release();
        }
    }

    private async Task<bool> RunPassAsync(int limit, LocalScheduleHealth? health, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        await this.runner.WakeDueAsync(bindings.Service, limit, cancellationToken).ConfigureAwait(false);
        for (int index = 0; index < limit; index++)
        {
            var claim = await journal.ClaimAsync(bindings.Service, this.clock.GetUtcNow(), TimeSpan.FromSeconds(30), cancellationToken)
                .ConfigureAwait(false);
            if (claim is null)
            {
                return index > 0 || (await journal.ReadDueAsync(bindings.Service, this.clock.GetUtcNow(), 1, cancellationToken)
                    .ConfigureAwait(false)).Count > 0;
            }

            try
            {
                var binding = bindings.Resolve(claim.Occurrence);
                if (binding is null)
                {
                    if (await journal.SettleAsync(claim, ScheduleSettlement.Reconcile, this.clock.GetUtcNow(), cancellationToken: cancellationToken)
                        .ConfigureAwait(false))
                    {
                        health?.RecordOffer(success: false);
                    }

                    continue;
                }

                var offer = binding.Prepare(claim.Occurrence, dispatcher);
                if (journal.OfferLocal(claim, this.clock.GetUtcNow(), TimeSpan.FromSeconds(1), offer, cancellationToken) is { } settlement)
                {
                    health?.RecordOffer(settlement == ScheduleSettlement.Delivered);
                }
            }
            catch (Exception) when (!cancellationToken.IsCancellationRequested)
            {
                health?.RecordOffer(success: false);
                throw;
            }
        }

        return true;
    }
}
