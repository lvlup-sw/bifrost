// -----------------------------------------------------------------------
// <copyright file="ContinuationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Immutable;
using System.Text;
using System.Text.Json;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Testing;

namespace Bifrost.Services.Tests.Continuation;

/// <summary>Exercises real compiled dispatch transitions with transaction-controlled storage.</summary>
public sealed class ContinuationTests
{
    private const string StateSchema = "export.state.v1";
    private const string InputSchema = "export.request.v1";
    private const string ResultSchema = "export.result.v1";
    private static readonly DateTimeOffset InitialTime = new(2028, 2, 29, 12, 0, 0, TimeSpan.Zero);

    [Test]
    public async Task IndexedDispatchRejectsOversizedStoredScopeBeforeStaging()
    {
        var (_, planner, run) = Compile(new FixtureBindings());
        var state = new ExportState(0, "batch-a", InitialTime);
        var intent = planner.Prepare(run, "send", Guid.NewGuid(), JsonSerializer.SerializeToElement(state));
        var stored = intent with { Run = run with { Scope = new string('é', 257) } };
        var observed = Observation(stored, state, revision: 4);
        var store = new ControlledStore(new ExecutionHarness(InitialTime), observed);
        var outcome = observed.CommittedOutcome ?? throw new InvalidOperationException("Missing committed outcome.");
        await Assert.ThrowsAsync<ArgumentException>(() => ResumeAndCommit(planner, store, outcome.Notification));
        await Assert.That(store.NextIntents).IsEmpty();
    }

    /// <summary>Retains request bytes on retries and gives a loop iteration a new invocation.</summary>
    /// <returns>A task representing the fixture.</returns>
    [Test]
    public async Task PreserveRequestAcrossRedeliveryAndUseNewVisitAfterLoop()
    {
        var bindings = new FixtureBindings();
        var (table, planner, run) = Compile(bindings);
        var harness = new ExecutionHarness(InitialTime);
        var state = new ExportState(0, "batch-a", harness.Clock.GetUtcNow().AddMinutes(5));
        var initial = planner.Prepare(run, "send", Guid.NewGuid(), JsonSerializer.SerializeToElement(state));
        var requests = new ControlledDelivery<DispatchIntent>();
        var original = requests.Send(Restore(initial));
        harness.Clock.Advance(TimeSpan.FromMinutes(10));
        requests.Redeliver(original);

        for (int retry = 0; retry < 2; retry++)
        {
            var retryIntent = requests.Take().Body;
            await Assert.That(retryIntent.InvocationId).IsEqualTo(initial.InvocationId);
            await Assert.That(retryIntent.OperationKey).IsEqualTo("export:send:0");
            await Assert.That(retryIntent.AdmissionDeadline).IsEqualTo(state.Deadline);
            await Assert.That(retryIntent.InputBytes.SequenceEqual(initial.InputBytes)).IsTrue();
        }

        await Assert.That(bindings.RequestProjections).IsEqualTo(1);
        var first = Observation(initial, state, revision: 5);
        var store = new ControlledStore(harness, first);
        var firstCommitted = await ResumeAndCommit(planner, store, first.CommittedOutcome!.Notification);
        var next = firstCommitted.Mutation!.NextIntent!;
        await Assert.That(next.Node).IsEqualTo("followup");
        await Assert.That(next.InvocationId).IsNotEqualTo(initial.InvocationId);
        await Assert.That(next.OperationKey).IsEqualTo("export:followup:1");
        await Assert.That(Encoding.UTF8.GetString(next.InputBytes.AsSpan())).Contains("batch-a");
        await Assert.That(store.NextIntents.Length).IsEqualTo(1);
        await Assert.That(store.NextIntents[0]).IsEqualTo(next);

        var second = Observation(next, firstCommitted.Mutation.State.Deserialize<ExportState>()!, revision: 8);
        store.Replace(second);
        var toLoop = await ResumeAndCommit(planner, store, second.CommittedOutcome!.Notification);
        await Assert.That(toLoop.Mutation!.NextNode).IsEqualTo("loop");
        await Assert.That(toLoop.Mutation.NextIntent).IsNull();
        await Assert.That(store.ReadSuccessor()).IsEqualTo(("loop", toLoop.Mutation.NextCursorId));
        var iterate = table.SelectLoop("loop", 0,
            binding => bindings.Invoke(binding, [toLoop.Mutation.State]).GetBoolean());
        await Assert.That(iterate.Target).IsEqualTo("send");

        var repeated = planner.Prepare(run, iterate.Target!, toLoop.Mutation.NextCursorId!.Value, toLoop.Mutation.State);
        await Assert.That(repeated.Node).IsEqualTo(initial.Node);
        await Assert.That(repeated.InvocationId).IsNotEqualTo(initial.InvocationId);
        await Assert.That(repeated.CursorId).IsNotEqualTo(initial.CursorId);
        await Assert.That(repeated.OperationKey).IsEqualTo("export:send:2");
        await Assert.That(table.SelectLoop("loop", 2, _ => throw new InvalidOperationException()).Target).IsEqualTo("done");
    }

    /// <summary>Exercises stale, duplicate and overlapping deliveries around a single compare-and-stage.</summary>
    /// <returns>A task representing the fixture.</returns>
    [Test]
    public async Task SelectExactlyOneLatestRevisionUnderDuplicateAndReorderedDelivery()
    {
        var (_, planner, run) = Compile(new FixtureBindings());
        var harness = new ExecutionHarness(InitialTime);
        var state = new ExportState(0, "batch-a", InitialTime);
        var intent = planner.Prepare(run, "send", Guid.NewGuid(), JsonSerializer.SerializeToElement(state));
        var latest = Observation(intent, state, revision: 12);
        var store = new ControlledStore(harness, latest);
        var current = latest.CommittedOutcome!.Notification;
        var queue = new ControlledDelivery<OutcomeNotification>();
        var old = queue.Send(current with { Revision = 7 });
        var delivered = queue.Send(current);
        queue.Redeliver(delivered);
        queue.Redeliver(old);

        var wrongWork = planner.Plan(current with { WorkId = Guid.NewGuid() }, latest);
        await Assert.That(wrongWork.Disposition).IsEqualTo(ContinuationDisposition.Reconcile);
        var wrongTenant = planner.Plan(current with { Address = current.Address with { Tenant = "tenant-b" } }, latest);
        await Assert.That(wrongTenant.Disposition).IsEqualTo(ContinuationDisposition.Reconcile);
        var future = planner.Plan(current with { Revision = 13 }, latest);
        await Assert.That(future.Disposition).IsEqualTo(ContinuationDisposition.Reconcile);
        var stale = await ResumeAndCommit(planner, store, queue.Take().Body);
        await Assert.That(stale.Disposition).IsEqualTo(ContinuationDisposition.Ignored);

        await using var winner = store.Begin();
        var selected = await planner.ResumeAsync(queue.Take().Body, winner);
        await Assert.That(selected.Disposition).IsEqualTo(ContinuationDisposition.Selected);
        await using var contender = store.Begin();
        var pending = planner.ResumeAsync(queue.Take().Body, contender).AsTask();
        await Assert.That(pending.IsCompleted).IsFalse();
        await winner.CommitAsync();
        var conflict = await pending;
        await Assert.That(conflict.Disposition).IsEqualTo(ContinuationDisposition.Conflict);
        await Assert.That(store.NextIntents.Length).IsEqualTo(1);
        await Assert.That(store.Read().Visit.Phase).IsEqualTo(DispatchPhase.Completed);
        await Assert.That(store.Read().Visit.LastOutcomeRevision).IsEqualTo(12);

        await Assert.That((await ResumeAndCommit(planner, store, queue.Take().Body)).Disposition)
            .IsEqualTo(ContinuationDisposition.Ignored);
        await Assert.That((await ResumeAndCommit(planner, store, current)).Disposition)
            .IsEqualTo(ContinuationDisposition.Ignored);
        await Assert.That(store.NextIntents.Length).IsEqualTo(1);
    }

    /// <summary>Suspends for review without consuming a visit and honors a later committed cancellation.</summary>
    /// <returns>A task representing the fixture.</returns>
    [Test]
    public async Task ReviewTracksWatermarkAndCancellationUsesOnlyCommittedOutcome()
    {
        var (_, planner, run) = Compile(new FixtureBindings());
        var state = new ExportState(0, "batch-a", InitialTime);
        var intent = planner.Prepare(run, "send", Guid.NewGuid(), JsonSerializer.SerializeToElement(state));
        var current = Observation(intent, state, revision: 4, EdgeKind.ReviewRequired);
        current = current with { Visit = current.Visit with { CancellationRequested = true } };
        var store = new ControlledStore(new ExecutionHarness(InitialTime), current);
        var review = current.CommittedOutcome!.Notification;

        var unrecorded = planner.Plan(review, current with { CommittedOutcome = null });
        await Assert.That(unrecorded.Disposition).IsEqualTo(ContinuationDisposition.Reconcile);
        await Assert.That(store.Read().Visit.Phase).IsEqualTo(DispatchPhase.AwaitingOutcome);

        var suspended = await ResumeAndCommit(planner, store, review);
        await Assert.That(suspended.Mutation!.After.Phase).IsEqualTo(DispatchPhase.AwaitingReview);
        await Assert.That(suspended.Mutation.After.LastOutcomeRevision).IsEqualTo(4);
        await Assert.That(suspended.Mutation.After.Intent.InvocationId).IsEqualTo(intent.InvocationId);
        await Assert.That(suspended.Mutation.State.Deserialize<ExportState>()!.Status).IsEqualTo("review:ambiguous");

        var replay = await ResumeAndCommit(planner, store, review);
        await Assert.That(replay.Disposition).IsEqualTo(ContinuationDisposition.Ignored);
        var cancelled = review with { Revision = 8 };
        store.Replace(store.Read() with
        {
            CurrentWorkRevision = cancelled.Revision,
            CommittedOutcome = new CommittedDispatchOutcome(cancelled, EdgeKind.Cancelled, Detail: "operator"),
        });
        var resolved = await ResumeAndCommit(planner, store, cancelled);
        await Assert.That(resolved.Mutation!.After.Phase).IsEqualTo(DispatchPhase.Completed);
        await Assert.That(resolved.Mutation.After.LastOutcomeRevision).IsEqualTo(8);
        await Assert.That(resolved.Mutation.State.Deserialize<ExportState>()!.Status).IsEqualTo("cancelled:operator");
        await Assert.That(store.NextIntents.Length).IsEqualTo(0);
    }

    /// <summary>Requires committed result bytes and handles the authoritative outcome after a cancellation request.</summary>
    /// <returns>A task representing the fixture.</returns>
    [Test]
    public async Task CommittedSuccessCanWinPendingCancellationWithRequiredResult()
    {
        var (_, planner, run) = Compile(new FixtureBindings());
        var state = new ExportState(0, "batch-a", InitialTime);
        var intent = planner.Prepare(run, "send", Guid.NewGuid(), JsonSerializer.SerializeToElement(state));
        var observed = Observation(intent, state, revision: 4);
        observed = observed with { Visit = observed.Visit with { CancellationRequested = true } };
        var committed = observed.CommittedOutcome!;
        var store = new ControlledStore(new ExecutionHarness(InitialTime), observed with
        {
            CommittedOutcome = committed with { Result = default },
        });

        var missing = await ResumeAndCommit(planner, store, committed.Notification);
        await Assert.That(missing.Disposition).IsEqualTo(ContinuationDisposition.Reconcile);
        await Assert.That(store.NextIntents).IsEmpty();
        await Assert.That(store.Read().Visit.LastOutcomeRevision).IsEqualTo(0);

        store.Replace(observed);
        var success = await ResumeAndCommit(planner, store, committed.Notification);
        await Assert.That(success.Disposition).IsEqualTo(ContinuationDisposition.Selected);
        await Assert.That(store.NextIntents.Single().Node).IsEqualTo("followup");
        await Assert.That(store.Read().State.Deserialize<ExportState>()!.Status).IsEqualTo("written");
    }

    /// <summary>Uses an explicit review edge once without treating a later operator action as the same visit.</summary>
    /// <returns>A task representing the fixture.</returns>
    [Test]
    public async Task ExplicitReviewEdgeConsumesOriginalVisit()
    {
        var (_, planner, run) = Compile(new FixtureBindings(), explicitReview: true);
        var state = new ExportState(0, "batch-a", InitialTime);
        var intent = planner.Prepare(run, "send", Guid.NewGuid(), JsonSerializer.SerializeToElement(state));
        var current = Observation(intent, state, revision: 4, EdgeKind.ReviewRequired);
        var store = new ControlledStore(new ExecutionHarness(InitialTime), current);
        var review = await ResumeAndCommit(planner, store, current.CommittedOutcome!.Notification);
        await Assert.That(review.Mutation!.After.Phase).IsEqualTo(DispatchPhase.Completed);
        await Assert.That(review.Mutation.NextNode).IsEqualTo("approve-review");
        var late = current.CommittedOutcome.Notification with { Revision = 9 };
        store.Replace(store.Read() with
        {
            CurrentWorkRevision = late.Revision,
            CommittedOutcome = new CommittedDispatchOutcome(late, EdgeKind.Cancelled),
        });
        await Assert.That((await ResumeAndCommit(planner, store, late)).Disposition)
            .IsEqualTo(ContinuationDisposition.Ignored);
    }

    /// <summary>Rejects superseded generations and never reduces an incorrectly typed result.</summary>
    /// <returns>A task representing the fixture.</returns>
    [Test]
    public async Task StaleGenerationAndWrongResultCannotAdvance()
    {
        var (_, planner, run) = Compile(new FixtureBindings());
        var state = new ExportState(0, "batch-a", InitialTime);
        var intent = planner.Prepare(run, "send", Guid.NewGuid(), JsonSerializer.SerializeToElement(state));
        var current = Observation(intent, state, revision: 3);
        var notice = current.CommittedOutcome!.Notification;
        var store = new ControlledStore(new ExecutionHarness(InitialTime), current with { ActiveGeneration = run.Generation + 1 });

        await Assert.That((await ResumeAndCommit(planner, store, notice)).Disposition)
            .IsEqualTo(ContinuationDisposition.Superseded);
        await Assert.That(store.NextIntents.Length).IsEqualTo(0);
        store.Replace(current with { CommittedOutcome = current.CommittedOutcome with { ResultSchema = "other.result.v1" } });
        await Assert.That((await ResumeAndCommit(planner, store, notice)).Disposition)
            .IsEqualTo(ContinuationDisposition.Reconcile);
        await Assert.That(store.NextIntents.Length).IsEqualTo(0);
        await Assert.That(store.Read().Visit.LastOutcomeRevision).IsEqualTo(0);
    }

    /// <summary>Interrupts the transaction on both sides of commit and redelivers against persisted state.</summary>
    /// <returns>A task representing the fixture.</returns>
    [Test]
    public async Task RollbackAndRestartKeepStateAndNextIntentAtomic()
    {
        var (_, planner, run) = Compile(new FixtureBindings());
        var harness = new ExecutionHarness(InitialTime);
        var state = new ExportState(0, "batch-a", InitialTime);
        var intent = planner.Prepare(run, "send", Guid.NewGuid(), JsonSerializer.SerializeToElement(state));
        var observation = Observation(intent, state, revision: 3);
        var notice = observation.CommittedOutcome!.Notification;
        var store = new ControlledStore(harness, observation);
        await InterruptCommitAsync(store, planner, notice, harness, TransactionMoment.BeforeCommit);
        await Assert.That(store.Read().Visit.Phase).IsEqualTo(DispatchPhase.AwaitingOutcome);
        await Assert.That(store.NextIntents.Length).IsEqualTo(0);

        await InterruptCommitAsync(store, planner, notice, harness, TransactionMoment.AfterCommit);
        var persisted = store.NextIntents.Single();
        await Assert.That(store.Read().Visit.Phase).IsEqualTo(DispatchPhase.Completed);
        var retry = await ResumeAndCommit(planner, store, notice);
        await Assert.That(retry.Disposition).IsEqualTo(ContinuationDisposition.Ignored);
        await Assert.That(store.NextIntents.Single()).IsEqualTo(persisted);
    }

    private static async Task InterruptCommitAsync(
        ControlledStore store, ContinuationPlanner planner, OutcomeNotification notice, ExecutionHarness harness, TransactionMoment moment)
    {
        var barrier = harness.StopAt(new TransactionCheckpoint(
            ExecutionTransaction.Resume, moment, notice.Address.InvocationId.ToString("N")));
        await using var transaction = store.Begin();
        var planned = await planner.ResumeAsync(notice, transaction);
        await Assert.That(planned.Disposition).IsEqualTo(ContinuationDisposition.Selected);
        var commit = transaction.CommitAsync();
        await barrier.Reached.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(3)));
        barrier.Interrupt();
        try
        {
            await commit;
            throw new InvalidOperationException("The fixture did not interrupt the selected checkpoint.");
        }
        catch (CheckpointInterruptedException exception)
        {
            await Assert.That(exception.Checkpoint.Moment).IsEqualTo(moment);
        }
    }

    private static async Task<ContinuationDecision> ResumeAndCommit(
        ContinuationPlanner planner, ControlledStore store, OutcomeNotification notification)
    {
        await using var transaction = store.Begin();
        var result = await planner.ResumeAsync(notification, transaction);
        await transaction.CommitAsync();
        return result;
    }

    private static ContinuationObservation Observation(
        DispatchIntent intent, ExportState state, long revision, EdgeKind kind = EdgeKind.Success)
    {
        Guid work = Guid.NewGuid();
        var notice = new OutcomeNotification(intent.Address, work, revision);
        var outcome = kind == EdgeKind.Success
            ? new CommittedDispatchOutcome(notice, kind, ResultSchema,
                JsonSerializer.SerializeToElement(new ExportResult("written")))
            : new CommittedDispatchOutcome(notice, kind, FailureCode: "ambiguous");
        return new ContinuationObservation(1, intent.Run.Generation, new(intent, DispatchPhase.AwaitingOutcome, work),
            JsonSerializer.SerializeToElement(state), revision, outcome);
    }

    private static DispatchIntent Restore(DispatchIntent intent) =>
        JsonSerializer.Deserialize<DispatchIntent>(JsonSerializer.SerializeToUtf8Bytes(intent))!;

    private static (WorkflowTransitionTable Table, ContinuationPlanner Planner, WorkflowRunIdentity Run) Compile(
        FixtureBindings bindings, bool explicitReview = false)
    {
        var service = Bifrost.Builders.Service.Create("order-export");
        var pool = service.Pool("exports").PerTenantConcurrency(1);
        var input = new Schema<ExportRequest>(InputSchema);
        var result = new Schema<ExportResult>(ResultSchema);
        var send = service.Job("send", 1, input, result).In(pool).Handler("export.send");
        var followup = service.Job("followup", 1, input, result).In(pool).Handler("export.followup");
        var workflow = service.Workflow("export", 2, new Schema<ExportState>(StateSchema))
            .Dispatch("send", send, dispatch => dispatch
                .Request("export.request", ProjectRequest)
                .Operation("export.send-key", GetSendKey)
                .Deadline("export.deadline", GetDeadline)
                .OnSuccess("export.record", RecordResult, "followup")
                .OnReviewRequired("export.review", RecordReview, explicitReview ? "approve-review" : null)
                .OnCancelled("export.cancel", RecordCancellation))
            .Dispatch("followup", followup, dispatch => dispatch
                .Request("export.request", ProjectRequest)
                .Operation("export.followup-key", GetFollowupKey)
                .Deadline("export.deadline", GetDeadline)
                .OnSuccess("export.record", RecordResult, "loop"))
            .Loop("loop", 2, "export.more", More, "send", "done")
            .End("done");
        if (explicitReview)
        {
            workflow.Approval("approve-review", "reviews.resolve", "followup", "done");
        }

        var compilation = ServiceCompiler.Compile(service.Build());
        var compiled = compilation.Service ?? throw new InvalidOperationException(string.Join("; ", compilation.Diagnostics));
        var table = compiled.Transitions.Single();
        var coordinator = RoleArtifacts.ReadCoordinator(RoleArtifacts.Write(compiled.Coordinator),
            compiled.Coordinator.Header.RoleSchemaVersion, compiled.Digest);
        return (table, new ContinuationPlanner(table, coordinator, bindings),
            new WorkflowRunIdentity("tenant-a", "partition-a", 1, table.Key, compiled.Digest));
    }

    private static ExportRequest ProjectRequest(ExportState state) => new(state.Batch);

    private static OperationKey GetSendKey(ExportState state) => new($"export:send:{state.Sequence}");

    private static OperationKey GetFollowupKey(ExportState state) => new($"export:followup:{state.Sequence}");

    private static DateTimeOffset GetDeadline(ExportState state) => state.Deadline;

    private static ExportState RecordResult(ExportState state, ExportResult result) =>
        state with { Sequence = state.Sequence + 1, Status = result.Status };

    private static ExportState RecordReview(ExportState state, DispatchReviewRequired result) =>
        state with { Status = $"review:{result.Code}" };

    private static ExportState RecordCancellation(ExportState state, DispatchCancellation result) =>
        state with { Status = $"cancelled:{result.Reason}" };

    private static bool More(ExportState state) => state.Sequence < 4;

    private sealed record ExportState(int Sequence, string Batch, DateTimeOffset Deadline, string? Status = null);

    private sealed record ExportRequest(string Batch);

    private sealed record ExportResult(string Status);

    private sealed class FixtureBindings : IContinuationBindings
    {
        private static readonly JsonSerializerOptions DetailsJson = new(JsonSerializerDefaults.Web);
        private static readonly FrozenSignatures Signatures = new();
        private int requestProjections;

        internal int RequestProjections => this.requestProjections;

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments)
        {
            Signatures.Verify(binding, arguments.Length);
            var state = arguments[0].Deserialize<ExportState>()!;
            if (binding.Id == "export.request")
            {
                Interlocked.Increment(ref this.requestProjections);
                return JsonSerializer.SerializeToElement(ProjectRequest(state));
            }

            return binding.Id switch
            {
                "export.send-key" => JsonSerializer.SerializeToElement(GetSendKey(state).Value),
                "export.followup-key" => JsonSerializer.SerializeToElement(GetFollowupKey(state).Value),
                "export.deadline" => JsonSerializer.SerializeToElement(GetDeadline(state)),
                "export.record" => JsonSerializer.SerializeToElement(RecordResult(state, arguments[1].Deserialize<ExportResult>()!)),
                "export.review" => JsonSerializer.SerializeToElement(RecordReview(
                    state, arguments[1].Deserialize<DispatchReviewRequired>(DetailsJson)!)),
                "export.cancel" => JsonSerializer.SerializeToElement(RecordCancellation(
                    state, arguments[1].Deserialize<DispatchCancellation>(DetailsJson)!)),
                "export.more" => JsonSerializer.SerializeToElement(More(state)),
                _ => throw new InvalidOperationException($"Unsupported fixture binding {binding.Id}."),
            };
        }

        private sealed class FrozenSignatures
        {
            private readonly Dictionary<string, (string Output, string[] Input)> references = new(StringComparer.Ordinal)
            {
                ["export.request"] = (InputSchema, [StateSchema]),
                ["export.send-key"] = (PlatformSchemas.OperationKey, [StateSchema]),
                ["export.followup-key"] = (PlatformSchemas.OperationKey, [StateSchema]),
                ["export.deadline"] = (PlatformSchemas.Instant, [StateSchema]),
                ["export.record"] = (StateSchema, [StateSchema, ResultSchema]),
                ["export.review"] = (StateSchema, [StateSchema, PlatformSchemas.ReviewRequired]),
                ["export.cancel"] = (StateSchema, [StateSchema, PlatformSchemas.Cancellation]),
                ["export.more"] = (PlatformSchemas.Boolean, [StateSchema]),
            };

            internal void Verify(BindingReference reference, int count)
            {
                if (!this.references.TryGetValue(reference.Id, out var signature) || reference.OutputSchema != signature.Output
                    || !reference.InputSchemas.SequenceEqual(signature.Input) || count != signature.Input.Length)
                {
                    throw new InvalidOperationException($"Fixture binding {reference.Id} has the wrong signature.");
                }
            }
        }
    }

    private sealed class ControlledStore(ExecutionHarness harness, ContinuationObservation initial)
    {
        private readonly SemaphoreSlim writeLock = new(1, 1);
        private Snapshot snapshot = new(initial, [], null, null);

        internal ImmutableArray<DispatchIntent> NextIntents => Volatile.Read(ref this.snapshot).NextIntents;

        internal ContinuationObservation Read() => Volatile.Read(ref this.snapshot).Observation;

        internal void Replace(ContinuationObservation value) =>
            ImmutableInterlocked.Update(ref this.snapshot, prior => prior with { Observation = value });

        internal (string? Node, Guid? Cursor) ReadSuccessor()
        {
            var current = Volatile.Read(ref this.snapshot);
            return (current.NextNode, current.NextCursor);
        }

        internal Transaction Begin() => new(this, harness);

        internal sealed class Transaction(ControlledStore store, ExecutionHarness harness) : IContinuationTransaction, IAsyncDisposable
        {
            private ContinuationMutation? staged;
            private ContinuationObservation? expected;

            public ValueTask<ContinuationObservation?> ObserveAsync(
                OutcomeNotification notification, CancellationToken cancellationToken) =>
                ValueTask.FromResult<ContinuationObservation?>(store.Read());

            public async ValueTask<bool> TryStageAsync(
                ContinuationObservation observation, ContinuationMutation mutation, CancellationToken cancellationToken)
            {
                await store.writeLock.WaitAsync(cancellationToken);
                if (!ReferenceEquals(store.Read(), observation))
                {
                    store.writeLock.Release();
                    return false;
                }

                this.expected = observation;
                this.staged = mutation;
                return true;
            }

            public ValueTask DisposeAsync()
            {
                if (this.staged is not null)
                {
                    this.staged = null;
                    store.writeLock.Release();
                }

                return ValueTask.CompletedTask;
            }

            internal async Task CommitAsync()
            {
                if (this.staged is not { } next)
                {
                    return;
                }

                var id = next.Before.Intent.InvocationId.ToString("N");
                await harness.ReachAsync(new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.BeforeCommit, id));
                var result = this.expected! with
                {
                    WorkflowRevision = this.expected!.WorkflowRevision + 1,
                    Visit = next.After,
                    State = next.State,
                };
                var successors = next.NextIntent is { } intent ? store.NextIntents.Add(intent) : store.NextIntents;
                Volatile.Write(ref store.snapshot, new Snapshot(result, successors, next.NextNode, next.NextCursorId));

                this.staged = null;
                store.writeLock.Release();
                await harness.ReachAsync(new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.AfterCommit, id));
            }
        }

        private sealed record Snapshot(
            ContinuationObservation Observation, ImmutableArray<DispatchIntent> NextIntents, string? NextNode, Guid? NextCursor);
    }
}
