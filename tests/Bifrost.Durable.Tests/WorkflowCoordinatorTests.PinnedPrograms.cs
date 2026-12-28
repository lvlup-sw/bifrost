using System.Text.Json;
using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Bifrost.Durable.Tests;

/// <summary>
/// The embedded host resolves a pinned run through the one program resolver (task 3.11): a run pinned to an older
/// activation resumes on that activation after a newer one is current, and a host that does not hold the pinned
/// activation never runs the run on its current one.
/// </summary>
public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>
    /// A run starts on version 1 and waits for a signal. A fresh host whose current activation is version 2 and that
    /// retains version 1 delivers the signal in two exchanges, the snapshot read and the apply, and the run follows the
    /// graph of version 1.
    /// </summary>
    /// <remarks>
    /// The counted data source is separate from the host's pool. Check its schema at startup, as the host does,
    /// without loading the run. Both the signal probe and the decision must use this source.
    /// The two versions differ after the signal: version 1 goes to its dispatch, version 2 ends the run. A host that took
    /// its current activation in place of the pinned one ends the run, and the test fails. The test reads the committed
    /// checkpoint of the signal, which stays in the store when the host runs the next step at once: version 1 records it at
    /// its dispatch <c>work</c> with the state 12, and version 2 has no such node. It does not read the live position of
    /// the run, which the step that follows can change. The host then runs the dispatch of version 1 to its end with the
    /// result 24: it hosts the worker and the routes of version 1 beside its own, as a host that retains a version must.
    /// Control: a fresh host that does not retain version 1 refuses the delivery, writes nothing, and the run keeps waiting
    /// at its signal.
    /// </remarks>
    [Test]
    public async Task AFreshEmbeddedHostResumesAPinnedVersionInTwoRoundTripsAfterANewerOneIsActive()
    {
        string schema = "kpp" + Guid.NewGuid().ToString("N")[..16];
        string tenant = Guid.NewGuid().ToString("N");
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "caller" };
        var handle = new WorkflowHandle<int>("kernel-wait-protocol", "signal-then-work", 1, Schema);
        var v1 = WaitProtocolService();
        var v2 = WaitProtocolServiceEndingAtTheSignal();
        await Assert.That(v2.Digest).IsNotEqualTo(v1.Digest);
        WorkflowRunIdentity run;

        try
        {
            await using (var first = await PinnedProgramHostAsync(v1, schema, retained: null))
            {
                var client = new DurableWorkflowClient(first.Coordinator, new WaitProtocolStartPolicy(), principal, JsonSerializerOptions.Web);
                run = IdentityFromReceipt(AcceptedReceipt(await client.StartWorkflowAsync(handle, 5, "pinned")));
                var started = (await first.ReadRunOrKernelAsync(run))!;
                await Assert.That(started.NextNode).IsEqualTo("wait-sig");
                await Assert.That(started.Run.GraphDigest).IsEqualTo(v1.Digest);
            }

            var signal = new WorkflowSignal { Name = "sig.go", PayloadSchema = Schema, DeliveryKey = "pinned-1" };
            await using (var unaware = await PinnedProgramHostAsync(v2, schema, retained: null))
            {
                await HandleCountedCoordinatorAsync(run, signal, unaware);
            }

            await using var second = await PinnedProgramHostAsync(v2, schema, retained: FixtureActivation(v1, WaitProtocolBinding), retainedService: v1);
            var counted = await CountedCoordinatorAsync(second);
            await using var countedSource = counted.Source;
            await Assert.That(await EmbeddedWorkflowKernelStore.IsWorkflowSchemaPresentAsync(
                countedSource.DataSource, CancellationToken.None)).IsTrue();
            long before = countedSource.Exchanges;
            var delivered = await counted.Coordinator.DeliverSignalAsync(run, signal, Json(7), "caller");
            long exchanges = countedSource.Exchanges - before;

            await Assert.That(delivered.Status).IsEqualTo(DurableSignalDeliveryStatus.Consumed);
            await Assert.That(exchanges).IsEqualTo(2L).Because(string.Join('\n', countedSource.Log.Skip((int)before)));
            await Assert.That(countedSource.Count("apply_wait_inputs_v1(")).IsEqualTo(2L);
            await Assert.That(delivered.NextIntent?.Node).IsEqualTo("work");
            var resumed = (await second.ReadRunOrKernelAsync(run))!;
            await Assert.That(resumed.Run.GraphDigest).IsEqualTo(v1.Digest);
            await Assert.That((long)(await second.ExecuteEffectFixtureSqlAsync(
                """
                SELECT count(*)
                FROM bifrost_server.workflow_checkpoint AS c
                JOIN bifrost_server.workflow_run AS wr ON wr.run_id = c.run_id
                WHERE wr.tenant = $1 AND wr.scope = $2 AND c.node_key = 'work' AND c.state_envelope = '12'::jsonb
                """,
                run.Tenant,
                run.Scope))!).IsEqualTo(1L);
            await second.WaitForAsync("pinned v1 dispatch settles", async () =>
            {
                var snap = await second.ReadRunOrKernelAsync(run);
                return snap?.TerminalOutcome is not null ? snap.Id : null;
            });
            var settled = (await second.ReadRunOrKernelAsync(run))!;
            await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(settled.State.GetInt32()).IsEqualTo(24);
            await Assert.That(settled.Run.GraphDigest).IsEqualTo(v1.Digest);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }

        static async ValueTask HandleCountedCoordinatorAsync(WorkflowRunIdentity run, WorkflowSignal? signal, Fixture unaware)
        {
            var refused = await CountedCoordinatorAsync(unaware);
            await Assert.That(async () => await refused.Coordinator.DeliverSignalAsync(run, signal, Json(7), "caller"))
                .Throws<InvalidOperationException>();
            var stillWaiting = (await unaware.ReadRunOrKernelAsync(run))!;
            await Assert.That(stillWaiting.NextNode).IsEqualTo("wait-sig");
            await Assert.That(stillWaiting.TerminalOutcome).IsNull();
            await refused.Source.DisposeAsync();
        }
    }

    /// <summary>
    /// A start that repeats the request of a kernel run never plans with the current activation in place of the pinned
    /// one. A host that does not hold the pinned activation finds the run and reconstructs no first dispatch. A host that
    /// retains it reconstructs the same first dispatch that the first host issued.
    /// </summary>
    /// <remarks>
    /// Before task 3.11 the replay fell back to the current activation, and the host without the pinned activation
    /// returned a first dispatch planned with the newer graph: the first assertion on that host fails for it.
    /// </remarks>
    [Test]
    public async Task ARepeatedStartNeverPlansWithTheCurrentActivationInPlaceOfThePinnedOne()
    {
        string schema = "kpr" + Guid.NewGuid().ToString("N")[..16];
        string tenant = Guid.NewGuid().ToString("N");
        var v1 = WaitProtocolService();
        var v2 = WaitProtocolServiceEndingAtTheSignal();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(30));
        var run = new WorkflowRunIdentity(tenant, "replay-" + Guid.NewGuid().ToString("N"), 1, new("work-only", 1), v1.Digest);
        DispatchIntent first;

        try
        {
            await using (var original = await PinnedProgramHostAsync(v1, schema, retained: null))
            {
                first = (await original.Coordinator.StartAsync(run, Json(5), inputs))!;
                await Assert.That(first.Node).IsEqualTo("work");
                await Assert.That((await original.ReadRunOrKernelAsync(run))!.Run.ActivationId).IsNotNull();
            }

            await using (var unaware = await PinnedProgramHostAsync(v2, schema, retained: null))
            {
                await Assert.That(await unaware.Coordinator.StartAsync(run, Json(5), inputs)).IsNull();
            }

            await using var retaining = await PinnedProgramHostAsync(v2, schema, retained: FixtureActivation(v1, WaitProtocolBinding));
            var replayed = await retaining.Coordinator.StartAsync(run, Json(5), inputs);
            await Assert.That(replayed?.InvocationId).IsEqualTo(first.InvocationId);
            await Assert.That(replayed?.Node).IsEqualTo("work");
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <summary>The service of <see cref="WaitProtocolService"/> where <c>signal-then-work</c> ends at its signal.</summary>
    private static CompiledService WaitProtocolServiceEndingAtTheSignal()
    {
        var builder = Service.Create("kernel-wait-protocol");
        var number = new Schema<int>(Schema);
        var pool = builder.Pool("logical");
        var job = builder.Job("execute", 1, number, number).In(pool).Handler("durable.execute");
        builder.Workflow("wait-chain", 1, number)
            .Signal("wait-sig", "sig.go", number, "sig.apply", ApplySignalDelta, signaled: "gate")
            .Approval("gate", WaitProtocolGrant, "nap", "closed")
            .Sleep("nap", TimeSpan.FromMilliseconds(40), "work")
            .Dispatch("work", job, d => d
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "done"))
            .End("done")
            .End("closed");
        builder.Workflow("signal-then-work", 1, number)
            .Signal("wait-sig", "sig.go", number, "sig.apply", ApplySignalDelta, signaled: "finish")
            .End("finish");
        builder.Workflow("work-only", 1, number)
            .Dispatch("work", job, d => d
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "after"))
            .End("after");
        return ServiceCompiler.Compile(builder.Build()).Service!;
    }

    /// <summary>The activation that <see cref="Fixture.StartAsync"/> makes for a service, so another host can retain it.</summary>
    private static WorkflowActivation FixtureActivation(
        CompiledService compiled, Func<BindingReference, System.Collections.Immutable.ImmutableArray<JsonElement>, WorkflowActivationContext, JsonElement> invoke)
    {
        var bindings = new FixtureBindings(compiled.Coordinator, null, invoke);
        var manifest = ActivationManifest.Create(compiled.Coordinator, compiled.Worker, bindings.ArtifactDigest,
            bindings.Bindings, bindings.Readers,
            [.. compiled.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, Digest("worker"), Digest("handler"), Digest("input"), Digest(Schema)))],
            JsonSerializer.SerializeToElement(new { }));
        return new WorkflowActivation(manifest, compiled.Coordinator, bindings);
    }

    /// <summary>
    /// Starts an embedded host of <paramref name="service"/>. A host that retains an older activation and runs its
    /// steps also needs the worker and the routes of that version: <paramref name="retainedService"/> gives them.
    /// </summary>
    private static Task<Fixture> PinnedProgramHostAsync(
        CompiledService service, string schema, WorkflowActivation? retained, CompiledService? retainedService = null) =>
        Fixture.StartAsync(
            service: service,
            retainedService: retainedService,
            providerSchema: schema,
            physicalPool: Pool + schema,
            supervisedLimits: NewSupervisorLimits(),
            polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
            effects: true,
            effectPlan: new FixtureRerunEffectPlan(),
            productionFastPath: true,
            useWorkflowKernel: true,
            retained: retained,
            customBindings: WaitProtocolBinding,
            inProcessWorker: static (value, _, _) => ValueTask.FromResult(value * 2));

    /// <summary>
    /// Makes a coordinator of the host whose own exchanges go to a counted data source, as a fresh host has: its
    /// resolver holds only the compiled activations of the host, and it has no snapshot of the run.
    /// </summary>
    private static Task<(DurableCoordinator Coordinator, ExchangeCounter.CountedSource Source)> CountedCoordinatorAsync(Fixture host)
    {
        var source = ExchangeCounter.Open(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        var services = host.Services;
        var transactions = new WorkflowTransactions(
            source.DataSource, host.Documents, services, services.GetRequiredService<ILogger<WorkflowTransactions>>());
        var coordinator = new DurableCoordinator(
            transactions,
            services.GetRequiredService<PostgresAllocator>(),
            services.GetRequiredService<WorkflowActivationCatalog>(),
            services.GetRequiredService<DurableDispatchRoutes>());
        return Task.FromResult((coordinator, source));
    }
}
