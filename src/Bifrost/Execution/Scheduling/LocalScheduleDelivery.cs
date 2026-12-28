// =============================================================================
// <copyright file="LocalScheduleDelivery.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Collections.Immutable;
using System.ComponentModel;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Collections;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;
using Bifrost.Services.Scheduling;

namespace Bifrost.Execution.Scheduling;

/// <summary>One typed admission and named occurrence projection for a local schedule.</summary>
public sealed class LocalScheduleBinding
{
    private LocalScheduleBinding(
        string schedule,
        string projection,
        VersionedKey job,
        string schema,
        ScheduleTargetKind target,
        Func<WorkflowOccurrence, LocalScheduleTargets, PreparedOffer> prepare) =>
        (this.Schedule, this.Projection, this.Job, this.Schema, this.Target, this.Prepare) = (schedule, projection, job, schema, target, prepare);

    internal string Schedule { get; }

    internal string Projection { get; }

    internal VersionedKey Job { get; }

    internal string Schema { get; }

    internal ScheduleTargetKind Target { get; }

    internal Func<WorkflowOccurrence, LocalScheduleTargets, PreparedOffer> Prepare { get; }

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
        var binding = new JobProjection<TRequest, TResult>(job, project, workClass);
        return new(schedule, projection, job.Key, job.Input.Id, ScheduleTargetKind.Job, binding.Prepare);
    }

    /// <summary>Creates a binding that starts one run of an included workflow per occurrence of the compiled schedule.</summary>
    /// <remarks>
    /// The occurrence is delivered once its run starts on the host's <see cref="LocalWorkflowRunner"/>; the run continues in the background
    /// with scope <c>schedule-{schedule}-{occurrence id}</c>, generation 1 and batch work class.
    /// </remarks>
    public static LocalScheduleBinding CreateWorkflow<TWorkflow, TState>(
        string schedule, string projection, Func<ScheduleOccurrence, TState> project, JsonTypeInfo<TState> state)
        where TWorkflow : IWorkflow<TState>
    {
        _ = new OperationKey(schedule);
        _ = new OperationKey(projection);
        ArgumentNullException.ThrowIfNull(project);
        ArgumentNullException.ThrowIfNull(state);
        var target = new WorkflowTarget<TWorkflow, TState>();
        var workflow = new VersionedKey(target.Key, target.Version);
        var binding = new WorkflowProjection<TState>(workflow, project, state);
        return new(schedule, projection, workflow, target.InputSchema, ScheduleTargetKind.Workflow, binding.Prepare);
    }

    /// <summary>The projection runs before taking the journal lock. Only a live claim may submit the prepared offer.</summary>
    internal abstract class PreparedOffer
    {
        internal abstract (ScheduleSettlement Settlement, Guid? WorkId, string? Reason) Submit(WorkflowOccurrence candidate);
    }

    private sealed class JobProjection<TRequest, TResult>(
        TypedJob<TRequest, TResult> job, Func<ScheduleOccurrence, TRequest> project, PoolWorkClass workClass)
    {
        internal PreparedOffer Prepare(WorkflowOccurrence occurrence, LocalScheduleTargets targets)
        {
            var request = new LocalDispatchRequest<TRequest>(
                occurrence.Scope.Tenant, Invocation(occurrence), new(occurrence.Id),
                occurrence.AdmissionDeadline, project(occurrence.Projection), workClass)
            {
                Scope = occurrence.Scope.Key,
                Generation = occurrence.Generation,
            };
            return new JobOffer<TRequest, TResult>(targets, job, request);
        }
    }

    private sealed class JobOffer<TRequest, TResult>(
        LocalScheduleTargets targets, TypedJob<TRequest, TResult> job, LocalDispatchRequest<TRequest> request) : PreparedOffer
    {
        internal override (ScheduleSettlement Settlement, Guid? WorkId, string? Reason) Submit(WorkflowOccurrence candidate)
        {
            var admission = targets.Dispatcher.TryDispatch(job, request);
            if (admission.Ticket is { } ticket)
            {
                targets.Track(candidate, ticket.Completion);
            }

            return admission.Outcome switch
            {
                LocalAdmissionOutcome.Accepted => (ScheduleSettlement.Delivered, admission.Ticket?.WorkId, null),
                LocalAdmissionOutcome.PoolFull or LocalAdmissionOutcome.TenantFull or LocalAdmissionOutcome.FairnessKeyFull or
                    LocalAdmissionOutcome.WatermarkExceeded when candidate.RejectOnFull =>
                    (ScheduleSettlement.Rejected, null, "Full"),
                LocalAdmissionOutcome.PoolFull or LocalAdmissionOutcome.TenantFull or LocalAdmissionOutcome.FairnessKeyFull or
                    LocalAdmissionOutcome.WatermarkExceeded or LocalAdmissionOutcome.Stopped =>
                    (ScheduleSettlement.Deferred, null, null),
                _ => (ScheduleSettlement.Reconcile, null, admission.Outcome.ToString()),
            };
        }
    }

    private sealed class WorkflowProjection<TState>(
        VersionedKey workflow, Func<ScheduleOccurrence, TState> project, JsonTypeInfo<TState> state)
    {
        internal PreparedOffer Prepare(WorkflowOccurrence occurrence, LocalScheduleTargets targets) =>
            new WorkflowOffer(targets, workflow, JsonSerializer.SerializeToElement(project(occurrence.Projection), state));
    }

    private sealed class WorkflowOffer(LocalScheduleTargets targets, VersionedKey workflow, JsonElement initial) : PreparedOffer
    {
        internal override (ScheduleSettlement Settlement, Guid? WorkId, string? Reason) Submit(WorkflowOccurrence candidate) =>
            targets.StartWorkflow(workflow, candidate, initial);
    }

    internal static Guid Invocation(WorkflowOccurrence occurrence)
    {
        Span<byte> guidBytes = stackalloc byte[16];
        _ = Convert.FromHexString(occurrence.Id.AsSpan(0, 32), guidBytes, out _, out _);
        return new Guid(guidBytes);
    }
}

/// <summary>The local destinations a schedule occurrence can reach: the dispatcher, and the workflow runner when a schedule starts workflows.</summary>
internal sealed class LocalScheduleTargets(LocalDispatcher dispatcher, LocalWorkflowRunner? workflows, InMemoryWorkflowScheduleJournal journal)
{
    internal LocalDispatcher Dispatcher => dispatcher;

    internal void Track(WorkflowOccurrence occurrence, Task task) => journal.TrackExecution(occurrence, task);

    internal (ScheduleSettlement Settlement, Guid? WorkId, string? Reason) StartWorkflow(
        VersionedKey workflow, WorkflowOccurrence occurrence, JsonElement initial)
    {
        if (workflows is null)
        {
            return (ScheduleSettlement.Reconcile, null, "NoWorkflowRunner");
        }

        var scope = new LocalWorkflowScope
        {
            Tenant = occurrence.Scope.Tenant,
            Scope = $"schedule-{occurrence.Scope.Key}-{occurrence.Id}",
        };
        var run = dispatcher.StartScheduledWorkflow(workflows, workflow, scope, initial);
        this.Track(occurrence, run);
        return (ScheduleSettlement.Delivered, null, null);
    }
}

/// <summary>The complete set of local deliveries for one compiled dispatcher manifest.</summary>
public sealed class LocalScheduleBindings
{
    private static readonly ConcurrentDictionary<string, ImmutableArray<Func<CompiledService, JsonSerializerOptions?, LocalScheduleBindings>>> Generated =
        new(StringComparer.Ordinal);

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
            manifest.Schedules.Any((bySchedule, jobs), static (state, schedule) => !state.bySchedule.TryGetValue(schedule.Key, out var binding) ||
                schedule.Target != binding.Target || schedule.Job != binding.Job ||
                (schedule.Target == ScheduleTargetKind.Job && (!state.jobs.TryGetValue(schedule.Job, out var job) || job.InputSchema != binding.Schema)) ||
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

    /// <summary>Records the generated bindings of a service catalog. Generated code calls this from its module initializer.</summary>
    /// <param name="service">The compiled service key.</param>
    /// <param name="create">Creates the bindings for a compiled service of that catalog.</param>
    [EditorBrowsable(EditorBrowsableState.Never)]
    public static void RegisterGenerated(string service, Func<CompiledService, JsonSerializerOptions?, LocalScheduleBindings> create)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(service);
        ArgumentNullException.ThrowIfNull(create);
        Generated.AddOrUpdate(service, static (_, factory) => [factory], static (_, existing, factory) => existing.Add(factory), create);
    }

    // The generated bindings of the catalog that compiled this service, or null when its assembly registered none.
    // A factory that throws ArgumentException belongs to another catalog with the same service key, so the search goes on.
    internal static LocalScheduleBindings? CreateGenerated(CompiledService compiled, JsonSerializerOptions? serializers)
    {
        if (compiled.Dispatcher.Schedules.IsDefaultOrEmpty || !Generated.TryGetValue(compiled.Dispatcher.Header.ServiceKey, out var factories))
        {
            return null;
        }

        foreach (var create in factories)
        {
            LocalScheduleBindings candidate;
            try
            {
                candidate = create(compiled, serializers);
            }
            catch (ArgumentException) when (factories.Length > 1)
            {
                continue;
            }

            if (candidate.Matches(compiled.Dispatcher))
            {
                return candidate;
            }
        }

        return null;
    }

    internal ImmutableArray<BindingReference> Projections => [.. this.manifest.Schedules.Select(schedule => schedule.Input!)];

    internal ImmutableArray<LogicalResource> Resources =>
        [.. this.manifest.Schedules.Select(schedule => new LogicalResource(LogicalResourceKind.Schedule, schedule.Key))];

    internal string Service => this.manifest.Header.ServiceKey;

    internal bool StartsWorkflows => this.manifest.Schedules.Any(schedule => schedule.Target == ScheduleTargetKind.Workflow);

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
        return schedule.Generation <= occurrence.Generation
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

/// <summary>Delivers due occurrences to a typed local dispatcher, or to a local workflow runner, through the in-memory journal.</summary>
/// <remarks>State and its duplicate suppression have process lifetime semantics.</remarks>
public sealed class LocalScheduleDelivery
{
    private readonly InMemoryWorkflowScheduleJournal journal;
    private readonly LocalDispatcher dispatcher;
    private readonly LocalScheduleBindings bindings;
    private readonly TimeProvider clock;
    private readonly WorkflowScheduleRunner runner;
    private readonly LocalScheduleTargets targets;

    /// <summary>Delivers job schedules to the dispatcher and starts workflow schedules on the runner.</summary>
    /// <param name="journal">The in-memory schedule journal.</param>
    /// <param name="dispatcher">The local dispatcher that admits scheduled jobs.</param>
    /// <param name="bindings">The typed delivery of each compiled schedule.</param>
    /// <param name="clock">The host clock; the system clock when omitted.</param>
    /// <param name="workflows">The runner that starts scheduled workflows. Required when a schedule targets a workflow.</param>
    public LocalScheduleDelivery(InMemoryWorkflowScheduleJournal journal, LocalDispatcher dispatcher, LocalScheduleBindings bindings,
        TimeProvider? clock = null, LocalWorkflowRunner? workflows = null)
    {
        ArgumentNullException.ThrowIfNull(journal);
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(bindings);
        if (workflows is null && bindings.StartsWorkflows)
        {
            throw new InvalidOperationException("A schedule that starts a workflow needs a registered LocalWorkflowRunner.");
        }

        this.journal = journal;
        this.dispatcher = dispatcher;
        this.bindings = bindings;
        this.clock = clock ?? TimeProvider.System;
        this.runner = new(journal, this.clock);
        this.targets = new(dispatcher, workflows, journal);
    }

    internal TimeProvider Clock => this.clock;

    internal void NotifyHostFault(string errorType) =>
        this.journal.NotifyHostFault(this.bindings.Service, errorType, this.clock.GetUtcNow());

    // A finishing handler can trigger another occurrence before it goes idle.
    internal async Task DrainDueAsync(CancellationToken cancellationToken)
    {
        bool more;
        do
        {
            while (await this.RunDueAsync(64, null, cancellationToken))
            {
                cancellationToken.ThrowIfCancellationRequested();
            }

            await this.dispatcher.WhenScheduledRunsCompleteAsync().WaitAsync(cancellationToken);
            await this.dispatcher.WaitForIdleAsync(cancellationToken);
            more = await this.RunDueAsync(64, null, cancellationToken);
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
        using var pass = await this.dispatcher.EnterDeliveryAsync(this, cancellationToken);
        return await this.RunPassAsync(limit, health, cancellationToken);
    }

    private async Task<bool> RunPassAsync(int limit, LocalScheduleHealth? health, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        await this.runner.WakeDueAsync(this.bindings.Service, limit, cancellationToken);
        for (int index = 0; index < limit; index++)
        {
            var claim = await this.journal.ClaimAsync(this.bindings.Service, this.clock.GetUtcNow(), TimeSpan.FromSeconds(30), cancellationToken);
            if (claim is null)
            {
                return index > 0 || (await this.journal.ReadDueAsync(this.bindings.Service, this.clock.GetUtcNow(), 1, cancellationToken)).Count > 0;
            }

            await this.DeliverClaimAsync(claim, health, cancellationToken);
        }

        return true;
    }

    private async Task DeliverClaimAsync(ScheduleDeliveryClaim claim, LocalScheduleHealth? health, CancellationToken cancellationToken)
    {
        try
        {
            await this.DeliverClaimCoreAsync(claim, health, cancellationToken);
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            health?.RecordOffer(success: false);
            throw;
        }
    }

    private async Task DeliverClaimCoreAsync(ScheduleDeliveryClaim claim, LocalScheduleHealth? health, CancellationToken cancellationToken)
    {
        var binding = this.bindings.Resolve(claim.Occurrence);
        if (binding is null)
        {
            if (await this.journal.SettleAsync(claim, ScheduleSettlement.Reconcile, this.clock.GetUtcNow(), cancellationToken: cancellationToken))
            {
                health?.RecordOffer(success: false);
            }

            return;
        }

        var offer = binding.Prepare(claim.Occurrence, this.targets);
        var result = this.journal.OfferLocal(claim, this.clock.GetUtcNow(), TimeSpan.FromSeconds(1),
            offer, static (prepared, candidate) => prepared.Submit(candidate), cancellationToken);
        if (result is { } settlement)
        {
            health?.RecordOffer(settlement == ScheduleSettlement.Delivered);
        }
    }
}
