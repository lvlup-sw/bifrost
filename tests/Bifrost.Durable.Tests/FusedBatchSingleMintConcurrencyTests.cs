// =============================================================================
// <copyright file="FusedBatchSingleMintConcurrencyTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Verifies exclusive <see cref="PoolExecutionOwner"/> partitioning, single-mint linear
/// <see cref="StepDispatchToken"/> enforcement via <see cref="PoolGrantRegistry"/>, and zero
/// duplicate handler entries under concurrent fused-step handoffs and reclaim sweeps (PR 0.2, #770 Rank 1).
/// </summary>
public sealed class FusedBatchSingleMintConcurrencyTests
{
    private const string Schema = "urn:bifrost:test:single-mint";

    [Test]
    public async Task PoolGrantRegistry_EnforcesSingleMintMonotonicHighWaterAndYieldRecheck()
    {
        var registry = new PoolGrantRegistry();
        var runId = Guid.NewGuid();
        var lease1 = Guid.NewGuid();
        int minted = 0;

        await Task.WhenAll(Enumerable.Range(0, 32).Select(_ => Task.Run(() =>
        {
            using var token = registry.TryActivate(runId, revision: 1, attempt: 1, lease1);
            if (!token.IsValid)
            {
                return;
            }

            Interlocked.Increment(ref minted);
        })));

        await Assert.That(minted).IsEqualTo(1);
        await Assert.That(registry.ActiveCount).IsEqualTo(0);
        await Assert.That(registry.DuplicateRejections).IsEqualTo(31L);

        using (var replayLease = registry.TryActivate(runId, revision: 1, attempt: 1, lease1))
        {
            await Assert.That(replayLease.IsValid).IsFalse();
        }

        var leaseReclaim = Guid.NewGuid();
        using (var reclaimToken = registry.TryActivate(runId, revision: 1, attempt: 1, leaseReclaim))
        {
            await Assert.That(reclaimToken.IsValid).IsTrue();
        }

        using (var replayReclaim = registry.TryActivate(runId, revision: 1, attempt: 1, leaseReclaim))
        {
            await Assert.That(replayReclaim.IsValid).IsFalse();
        }

        using (var staleRev = registry.TryActivate(runId, revision: 0, attempt: 2, Guid.NewGuid()))
        {
            await Assert.That(staleRev.IsValid).IsFalse();
        }

        using (var staleLease = registry.TryActivate(runId, revision: 2, attempt: 1, lease1))
        {
            await Assert.That(staleLease.IsValid).IsFalse();
        }

        var leaseRetry = Guid.NewGuid();
        using (var retryToken = registry.TryActivate(runId, revision: 1, attempt: 2, leaseRetry))
        {
            await Assert.That(retryToken.IsValid).IsTrue();
            using var overlapping = registry.TryActivate(runId, revision: 2, attempt: 1, Guid.NewGuid());
            await Assert.That(overlapping.IsValid).IsFalse();
        }

        using (var staleAttempt = registry.TryActivate(runId, revision: 1, attempt: 1, Guid.NewGuid()))
        {
            await Assert.That(staleAttempt.IsValid).IsFalse();
        }

        var leaseYield1 = Guid.NewGuid();
        using (var yieldToken = registry.TryActivate(runId, revision: 2, attempt: 1, leaseYield1))
        {
            await Assert.That(yieldToken.IsValid).IsTrue();
            yieldToken.MarkYielded();
        }

        using (var replayYieldLease = registry.TryActivate(runId, revision: 2, attempt: 1, leaseYield1))
        {
            await Assert.That(replayYieldLease.IsValid).IsFalse();
        }

        var leaseYield2 = Guid.NewGuid();
        using (var resumedToken = registry.TryActivate(runId, revision: 2, attempt: 1, leaseYield2))
        {
            await Assert.That(resumedToken.IsValid).IsTrue();
        }

        await Assert.That(registry.ActiveCount).IsEqualTo(0);
    }

    [Test]
    public async Task PoolGrantRegistry_RejectsInvalidOrMismatchedTokenOnExecute()
    {
        var registry = new PoolGrantRegistry();
        var executor = new StubStepExecutor();
        var request = CreateRequest(Guid.NewGuid());
        StepDispatchToken empty = default;

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            registry.ExecuteAsync(executor, request, in empty, CancellationToken.None).AsTask());

        var otherLease = Guid.NewGuid();
        using var mismatched = registry.TryActivate(Guid.NewGuid(), revision: 1, attempt: 1, otherLease);
        await Assert.That(mismatched.IsValid).IsTrue();
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            registry.ExecuteAsync(executor, request, in mismatched, CancellationToken.None).AsTask());

        using var matching = registry.TryActivate(Guid.NewGuid(), revision: 1, attempt: 1, request.LeaseId);
        await Assert.That(matching.IsValid).IsTrue();
        var outcome = await registry.ExecuteAsync(executor, request, in matching, CancellationToken.None);
        await Assert.That(outcome.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
        await Assert.That(executor.Calls).IsEqualTo(1);
    }

    [Test]
    public async Task ResolvePoolOwners_PartitionsEveryPhysicalPoolExclusively()
    {
        var compiled = CompileMultiPoolService();
        var jobs = compiled.Dispatcher.Jobs.ToDictionary(static j => j.Key.Name, StringComparer.Ordinal);
        var routes = new DurableDispatchRoutes(
            [compiled.Dispatcher],
            [
                new DurableJobRoute(compiled.Digest, jobs["plain"].Key, "pool-direct", new AllocationLimits { Pool = 16, PerTenant = 8 }),
                new DurableJobRoute(compiled.Digest, jobs["fifo"].Key, "pool-carried", new AllocationLimits { Pool = 16, PerTenant = 8, FirstInFirstOut = true }),
                new DurableJobRoute(compiled.Digest, jobs["spent"].Key, "pool-supervised", new AllocationLimits { Pool = 16, PerTenant = 8 }) { LaunchSpend = 1 },
            ]);
        var activations = CreateActivations(compiled);
        var graphs = new HashSet<string>(StringComparer.Ordinal) { compiled.Digest };

        var kernelOwners = routes.ResolvePoolOwners(
            graphs,
            customLaunchers: null,
            recoveryEnabled: false,
            activations: activations,
            customEffectReconciler: false,
            kernelTimedRetries: true,
            kernelEnabled: true,
            hasStandaloneJobs: false);

        await Assert.That(kernelOwners["pool-direct"]).IsTypeOf<PoolExecutionOwner.KernelDirect>();
        await Assert.That(kernelOwners["pool-carried"]).IsTypeOf<PoolExecutionOwner.KernelCarried>();
        await Assert.That(kernelOwners["pool-supervised"]).IsTypeOf<PoolExecutionOwner.Supervised>();

        var standaloneOwners = routes.ResolvePoolOwners(
            graphs,
            customLaunchers: null,
            recoveryEnabled: false,
            activations: activations,
            customEffectReconciler: false,
            kernelTimedRetries: true,
            kernelEnabled: true,
            hasStandaloneJobs: true);

        await Assert.That(standaloneOwners["pool-direct"]).IsTypeOf<PoolExecutionOwner.LegacyDocument>();
        await Assert.That(standaloneOwners["pool-carried"]).IsTypeOf<PoolExecutionOwner.LegacyDocument>();
        await Assert.That(standaloneOwners["pool-supervised"]).IsTypeOf<PoolExecutionOwner.Supervised>();

        var noKernelOwners = routes.ResolvePoolOwners(
            graphs,
            customLaunchers: null,
            recoveryEnabled: false,
            activations: activations,
            customEffectReconciler: false,
            kernelTimedRetries: true,
            kernelEnabled: false,
            hasStandaloneJobs: false);

        await Assert.That(noKernelOwners["pool-direct"]).IsTypeOf<PoolExecutionOwner.LegacyDocument>();
        await Assert.That(noKernelOwners["pool-carried"]).IsTypeOf<PoolExecutionOwner.LegacyDocument>();
        await Assert.That(noKernelOwners["pool-supervised"]).IsTypeOf<PoolExecutionOwner.Supervised>();
    }

    [Test]
    public async Task ResolvePoolOwners_DowngradesMixedGraphsWithNonCarriedSupervisedPools()
    {
        var compiled = CompileMultiPoolService();
        var jobs = compiled.Dispatcher.Jobs.ToDictionary(static j => j.Key.Name, StringComparer.Ordinal);
        var routes = new DurableDispatchRoutes(
            [compiled.Dispatcher],
            [
                new DurableJobRoute(compiled.Digest, jobs["plain"].Key, "pool-direct", new AllocationLimits { Pool = 16, PerTenant = 8 }),
                new DurableJobRoute(compiled.Digest, jobs["fifo"].Key, "pool-carried", new AllocationLimits { Pool = 16, PerTenant = 8, FirstInFirstOut = true }),
                new DurableJobRoute(compiled.Digest, jobs["spent"].Key, "pool-supervised", new AllocationLimits { Pool = 16, PerTenant = 8 })
                {
                    LaunchSpend = 1,
                    HandlerReentryPolicy = "reentry-v1",
                },
            ]);
        var activations = CreateActivations(compiled);
        var graphs = new HashSet<string>(StringComparer.Ordinal) { compiled.Digest };

        var owners = routes.ResolvePoolOwners(
            graphs,
            customLaunchers: null,
            recoveryEnabled: false,
            activations: activations,
            customEffectReconciler: false,
            kernelTimedRetries: true,
            kernelEnabled: true,
            hasStandaloneJobs: false);

        await Assert.That(owners["pool-direct"]).IsTypeOf<PoolExecutionOwner.LegacyDocument>();
        await Assert.That(owners["pool-carried"]).IsTypeOf<PoolExecutionOwner.LegacyDocument>();
        await Assert.That(owners["pool-supervised"]).IsTypeOf<PoolExecutionOwner.Supervised>();
    }

    [Test]
    public async Task ToReviewDecision_PreservesCarriedRecordsWithoutLeakingAttemptedTerminalSettlement()
    {
        string childScope = $"{DurableCoordinator.ChildScopePrefix}{Guid.CreateVersion7():N}";
        var childRun = new WorkflowRunIdentity("t-review", childScope, 1, new VersionedKey("child-flow", 1), new string('a', 64));
        using var stateDoc = System.Text.Json.JsonDocument.Parse("{\"v\":1}");
        var completedChild = new DurableCoordinator.EmbeddedKernelTransition(
            expectedRunRevision: 1,
            childRun,
            new WorkflowActivationInputs(DateTimeOffset.UtcNow, "{}"),
            ingressActor: null,
            workClass: null,
            status: "Succeeded",
            state: stateDoc.RootElement.Clone(),
            loopIterations: System.Collections.Immutable.ImmutableDictionary<string, int>.Empty,
            nextCursorId: null,
            nextIntent: null,
            deterministicRunId: null,
            originJson: null,
            terminalEndNode: "finish");
        var priorCarried = WorkflowKernel.KernelSideRecord.TerminalMessage(
            Guid.CreateVersion7(),
            1,
            "prior",
            Schema,
            new string('b', 64),
            new string('c', 64),
            "{}");
        completedChild.Carry([priorCarried]);

        var attemptedSides = completedChild.SideRecords!;
        await Assert.That(attemptedSides.Any(static r => r.IsSettlement)).IsTrue();
        await Assert.That(attemptedSides.Contains(priorCarried)).IsTrue();

        var review = completedChild.ToReviewDecision(
            expectedRevision: 1,
            runOriginJson: null,
            WorkflowKernel.DecisionFailure.Of(
                new InvalidOperationException("projection boom"),
                WorkflowKernel.DecisionInputKind.Position,
                "finish",
                "terminal-projection:2"),
            DateTimeOffset.UtcNow);

        await Assert.That(review.Status).IsEqualTo("ReviewRequired");
        var reviewSides = review.SideRecords!;
        await Assert.That(reviewSides.Contains(priorCarried)).IsTrue();
        await Assert.That(reviewSides.Any(static r => r.IsSettlement)).IsFalse();
        await Assert.That(reviewSides.Count).IsEqualTo(2);
    }

    private static CompiledService CompileMultiPoolService()
    {
        var definition = Service.Create("pool-ownership-test");
        var number = new Schema<int>(Schema);
        var plainPool = definition.Pool("plain");
        var fifoPool = definition.Pool("fifo").OrderBy(PoolOrdering.FirstInFirstOut);
        var spentPool = definition.Pool("spent");

        var plainJob = definition.Job("plain", 1, number, number).In(plainPool).Handler("test.plain");
        var fifoJob = definition.Job("fifo", 1, number, number).In(fifoPool).Handler("test.fifo");
        var spentJob = definition.Job("spent", 1, number, number).In(spentPool).Handler("test.spent");

        definition.Workflow("flow", 1, number)
            .Dispatch("s1", plainJob, static d => d.Request("r1", Project).Deadline("d1", Deadline).OnSuccess("red1", Reduce, "s2"))
            .Dispatch("s2", fifoJob, static d => d.Request("r2", Project).Deadline("d2", Deadline).OnSuccess("red2", Reduce, "s3"))
            .Dispatch("s3", spentJob, static d => d.Request("r3", Project).Deadline("d3", Deadline).OnSuccess("red3", Reduce, "done"))
            .End("done");

        return ServiceCompiler.Compile(definition.Build()).Service
            ?? throw new InvalidOperationException("Failed to compile multi-pool test service.");
    }

    private static int Project(int state) => state;

    private static DateTimeOffset Deadline(int state) => DateTimeOffset.UtcNow.AddMinutes(5);

    private static int Reduce(int state, int result) => result;

    private static WorkflowActivationCatalog CreateActivations(CompiledService compiled)
    {
        var bindings = new StubBindings(compiled.Coordinator);
        var manifest = ActivationManifest.Create(
            compiled.Coordinator,
            compiled.Worker,
            bindings.ArtifactDigest,
            bindings.Bindings,
            bindings.Readers,
            [.. compiled.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, compiled.Digest, compiled.Digest, compiled.Digest, compiled.Digest))],
            System.Text.Json.JsonSerializer.SerializeToElement(new { env = "test" }));
        return new WorkflowActivationCatalog(new WorkflowActivation(manifest, compiled.Coordinator, bindings), []);
    }

    private sealed class StubBindings(CoordinatorManifest coordinator) : IActivatedContinuationBindings
    {
        public string ArtifactDigest => new('c', 64);

        public System.Collections.Immutable.ImmutableArray<ActivationComponent> Bindings { get; } =
            [.. RoleArtifacts.Requirements(coordinator).Bindings.Select(binding => new ActivationComponent(binding.Id, new string('b', 64)))];

        public System.Collections.Immutable.ImmutableArray<ActivationComponent> Readers { get; } =
            [.. RoleArtifacts.Requirements(coordinator).SchemaIds.Select(schema => new ActivationComponent(schema, new string('d', 64)))];

        public System.Text.Json.JsonElement Invoke(
            BindingReference binding,
            System.Collections.Immutable.ImmutableArray<System.Text.Json.JsonElement> args,
            WorkflowActivationContext context) => args[0];
    }

    private static StepExecutionRequest CreateRequest(Guid leaseId) => new()
    {
        Address = new DispatchAddress("t1", "s1", 1, Guid.NewGuid()),
        WorkId = Guid.NewGuid(),
        LeaseId = leaseId,
        AttemptId = Guid.NewGuid(),
        EffectId = Guid.NewGuid(),
        ActivationId = "act-1",
        GraphDigest = new string('a', 64),
        Executable = new ActivatedJobExecutable(new VersionedKey("job", 1), "handler", "a", "b", "c", "d"),
        OperationKey = "op-1",
        InputSchema = Schema,
        InputUtf8 = "{}"u8.ToArray(),
        ResultSchema = Schema,
        ExecutionDeadline = DateTimeOffset.UtcNow.AddMinutes(1),
    };

    private sealed class StubStepExecutor : IStepExecutor
    {
        private int calls;

        public int Calls => Volatile.Read(ref this.calls);

        public ValueTask<StepExecutionOutcome> ExecuteAsync(StepExecutionRequest request, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref this.calls);
            return ValueTask.FromResult(new StepExecutionOutcome
            {
                Outcome = new AllocationOutcome(AllocationOutcomeKind.Succeeded),
            });
        }
    }
}
