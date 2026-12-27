using System.Reflection;
using System.Runtime.CompilerServices;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

public sealed class LocalPoolP15Tests
{
    [Test]
    public async Task PublicSurface_OnlyClosesWorkflowResultsOnNet11AndNeverExposesUnions()
    {
        var exported = typeof(LocalDispatcher).Assembly.GetExportedTypes();
        var unions = exported.Where(t => HasMetadata(t, "System.Runtime.CompilerServices.UnionAttribute"));
        var closed = exported.Where(t => HasMetadata(t, "System.Runtime.CompilerServices.IsClosedTypeAttribute"));
#if NET11_0_OR_GREATER
        Type[] expected = [typeof(WorkflowStartResult<>), typeof(WorkflowCancellationResult<>), typeof(DispatchOutcome<>)];
#else
        Type[] expected = [];
#endif
        await Assert.That(unions.ToArray()).IsEmpty();
        await Assert.That(closed.ToArray()).IsEquivalentTo(expected);
    }

    private static bool HasMetadata(Type type, string attribute) =>
        type.GetCustomAttributesData().Any(a => a.AttributeType.FullName == attribute);

#if NET11_0_OR_GREATER
    [Test]
    public async Task Net11_LocalPoolAndFastPoolEngine_EmitInternalUnionMetadata()
    {
        const string poolTypeName = "Bifrost.Execution.LocalPool";
        var poolType = typeof(LocalDispatcher).Assembly.GetType(poolTypeName)
            ?? throw new TypeLoadException($"Could not load {poolTypeName}.");
        var workTurnType = poolType.GetNestedType("WorkTurn", BindingFlags.NonPublic)
            ?? throw new MissingMemberException(poolType.FullName, "WorkTurn");
        var directType = poolType.GetNestedType("DirectTenantResult", BindingFlags.NonPublic)
            ?? throw new MissingMemberException(poolType.FullName, "DirectTenantResult");
        var reserveType = poolType.GetNestedType("TenantReserveResult", BindingFlags.NonPublic)
            ?? throw new MissingMemberException(poolType.FullName, "TenantReserveResult");
        var engineType = poolType.GetNestedType("FastPoolEngine", BindingFlags.NonPublic)
            ?? throw new MissingMemberException(poolType.FullName, "FastPoolEngine");
        var popType = engineType.GetNestedType("PopAttemptResult", BindingFlags.NonPublic)
            ?? throw new MissingMemberException(engineType.FullName, "PopAttemptResult");

        await Assert.That(HasUnionAttribute(workTurnType)).IsTrue();
        await Assert.That(HasUnionAttribute(directType)).IsTrue();
        await Assert.That(HasUnionAttribute(reserveType)).IsTrue();
        await Assert.That(HasUnionAttribute(popType)).IsTrue();
        await Assert.That(workTurnType.IsPublic).IsFalse();
        await Assert.That(directType.IsPublic).IsFalse();
        await Assert.That(reserveType.IsPublic).IsFalse();
        await Assert.That(popType.IsPublic).IsFalse();
    }

    private static bool HasUnionAttribute(Type type) =>
        type.GetCustomAttributesData().Any(a => a.AttributeType == typeof(UnionAttribute));
#endif

    [Test]
    [Arguments(PoolOrdering.FirstInFirstOut)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority)]
    public async Task FastPoolEngine_ExercisesTenantCompactionBusyReserveAndFullRejections(PoolOrdering ordering)
    {
        var builder = Service.Create("p15-pool");
        var intSchema = new Schema<int>("p15.int");
        var pool = builder.Pool("fast")
            .OrderBy(ordering)
            .PendingCapacity(32, 1, 32)
            .PerTenantConcurrency(1);
        var jobDecl = builder.Job("work", 1, intSchema, intSchema).In(pool).Handler("p15.work");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(builder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");

        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var blockingHandlerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "p15.work", async (_, input, ct) =>
        {
            if (input < 0)
            {
                blockingHandlerEntered.TrySetResult();
                await gate.Task.WaitAsync(ct);
            }

            return input + 1;
        }).Build();

        var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
        {
            ["fast"] = new() { Pending = 32, PendingPerTenant = 2, Concurrency = 2, InteractiveBoost = ordering == PoolOrdering.FirstInFirstOut ? TimeSpan.Zero : TimeSpan.FromSeconds(5) },
        };

        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        for (int i = 0; i < 80; i++)
        {
            var res = dispatcher.TryDispatchValue(job, new LocalDispatchRequest<int>($"tenant-{i}", Guid.NewGuid(), new($"op-{i}"), deadline, i));
            await Assert.That(res.Accepted).IsTrue();
            int val = await res.Ticket.Completion;
            await Assert.That(val).IsEqualTo(i + 1);
        }

        var reused = dispatcher.TryDispatchValue(job, new LocalDispatchRequest<int>("tenant-0", Guid.NewGuid(), new("op-reused"), deadline, 10));
        await Assert.That(reused.Accepted).IsTrue();
        await Assert.That(await reused.Ticket.Completion).IsEqualTo(11);

        var active = dispatcher.TryDispatchValue(job, new LocalDispatchRequest<int>("busy-t", Guid.NewGuid(), new("op-hold"), deadline, -1));
        await Assert.That(active.Accepted).IsTrue();

        try
        {
            await blockingHandlerEntered.Task.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(30)));

            var p1 = dispatcher.TryDispatchValue(job, new LocalDispatchRequest<int>("busy-t", Guid.NewGuid(), new("op-p1"), deadline, 1));
            var p2 = dispatcher.TryDispatchValue(job, new LocalDispatchRequest<int>("busy-t", Guid.NewGuid(), new("op-p2"), deadline, 2));
            var full = dispatcher.TryDispatchValue(job, new LocalDispatchRequest<int>("busy-t", Guid.NewGuid(), new("op-full"), deadline, 3));

            await Assert.That(p1.Accepted).IsTrue();
            await Assert.That(p2.Accepted).IsTrue();
            await Assert.That(full.Outcome).IsEqualTo(LocalAdmissionOutcome.TenantFull);

            gate.TrySetResult();
            await Assert.That(await active.Ticket.Completion).IsEqualTo(0);
            await Assert.That(await p1.Ticket.Completion).IsEqualTo(2);
            await Assert.That(await p2.Ticket.Completion).IsEqualTo(3);
        }
        finally
        {
            gate.TrySetResult();
        }
    }
}
