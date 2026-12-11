using System.Text.Json;

using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task VersionSpanningSearchFindsEveryVersionAndAsksAccessPerVersion()
    {
        var access = new VersionSearchAccess();
        string pool = "versions-" + Guid.NewGuid().ToString("N");
        access.PhysicalPool = pool;
        await using var fixture = await Fixture.StartAsync(service: CompileTwoJobVersions(), remoteAccess: access, searchAccess: access,
            poolSearchAccess: access, physicalPool: pool, allocationLimits: new() { Pool = 4, PerTenant = 4 });
        var run = fixture.NewRun();
        var from = DateTimeOffset.UtcNow.AddMinutes(-1);
        var first = (await fixture.Coordinator.StartAsync(run, Json(1), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var resumed = await fixture.Coordinator.ResumeAsync(await CompleteDispatchAsync(fixture, first, succeeded: true, resultValue: 2));
        await fixture.Dispatcher.AdmitAsync(new(resumed.Mutation!.NextIntent!.Address));
        var principal = new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "producer" };
        var job = new JobKeyV1("durable-proof", "execute", 1);
        var query = new WorkflowWorkSearchQuery(job, run.Scope, run.Generation, from, DateTimeOffset.UtcNow.AddMinutes(1));

        var exact = (await fixture.RemoteWorkSearch!.SearchAsync(principal, query))!;
        var spanning = (await fixture.RemoteWorkSearch!.SearchAsync(principal, query with { AllVersions = true }))!;

        await Assert.That(exact.Items.Select(item => item.Receipt.Job.Version)).IsEquivalentTo([1L]);
        await Assert.That(string.Join(",", spanning.Items.Select(item => item.Receipt.Job.Version))).IsEqualTo("1,2");
        await Assert.That(access.Asked.Count(version => version == 2L)).IsEqualTo(1);

        access.Asked.Clear();
        access.Refused = 2;
        var refused = (await fixture.RemoteWorkSearch!.SearchAsync(principal, query with { AllVersions = true }))!;
        await Assert.That(refused.Items.Select(item => item.Receipt.Job.Version)).IsEquivalentTo([1L]);

        access.Refused = null;
        var poolQuery = new WorkflowPoolWorkSearchQuery(job, pool, from, DateTimeOffset.UtcNow.AddMinutes(1));
        var poolExact = (await fixture.RemotePoolWorkSearch!.SearchAsync(principal, poolQuery))!;
        var poolSpanning = (await fixture.RemotePoolWorkSearch!.SearchAsync(principal, poolQuery with { AllVersions = true }))!;
        await Assert.That(poolExact.Items.Count).IsEqualTo(1);
        await Assert.That(poolSpanning.Items.Select(item => item.Receipt.Job.Version).Order().ToArray()).IsEquivalentTo([1L, 2L]);
    }

    [Test]
    public async Task TenantCountsAcceptARetainedJobAndThePoolOnlyReadMatches()
    {
        string pool = "retained-" + Guid.NewGuid().ToString("N");
        var older = Compile(jobName: "legacy");
        var retained = new WorkflowActivation(RetainedActivation(older), older.Coordinator, new FixtureBindings(older.Coordinator));
        var poolAccess = new PoolCountAccess(pool);
        await using var fixture = await Fixture.StartAsync(physicalPool: pool, countAccess: new FixtureCountAccess(pool), retained: retained,
            configureProducer: services =>
            {
                services.AddSingleton<IRemotePoolTenantCountAccess>(poolAccess);
                services.AddBifrostDurablePoolTenantCounts<PoolCountAccess>();
            });
        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(1), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        var principal = new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "producer" };
        await using var scope = fixture.OpenEffectScope();
        var poolCounts = scope.ServiceProvider.GetRequiredService<IRemotePoolTenantCounts>();

        var current = (await fixture.TenantCounts!.ReadAsync(principal, new("durable-proof", "execute", 1), pool))!;
        var legacy = await fixture.TenantCounts!.ReadAsync(principal, new("durable-proof", "legacy", 1), pool);
        var unknown = await fixture.TenantCounts!.ReadAsync(principal, new("durable-proof", "missing", 1), pool);
        var pooled = (await poolCounts.ReadAsync(principal, "durable-proof", pool))!;

        await Assert.That(legacy).IsNotNull();
        await Assert.That(legacy!.AdmittedPending + legacy.ReservedPending).IsEqualTo(current.AdmittedPending + current.ReservedPending);
        await Assert.That(unknown).IsNull();
        await Assert.That(pooled.Service).IsEqualTo("durable-proof");
        await Assert.That(pooled.ReservedPending).IsEqualTo(current.ReservedPending);
        await Assert.That(pooled.AdmittedPending).IsEqualTo(current.AdmittedPending);
        await Assert.That(pooled.Running).IsEqualTo(current.Running);
        await Assert.That(pooled.ReservedPending + pooled.AdmittedPending).IsEqualTo(1L);
        await Assert.That(await poolCounts.ReadAsync(principal, "other-service", pool)).IsNull();
        await Assert.That(await poolCounts.ReadAsync(principal, "durable-proof", "unrouted-" + pool)).IsNull();
        await Assert.That(await poolCounts.ReadAsync(new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "stranger" }, "durable-proof", pool)).IsNull();
    }

    private static ActivationManifest RetainedActivation(CompiledService compiled)
    {
        var bindings = new FixtureBindings(compiled.Coordinator);
        return ActivationManifest.Create(compiled.Coordinator, compiled.Worker, bindings.ArtifactDigest, bindings.Bindings, bindings.Readers,
            [.. compiled.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, Digest("retained" + compiled.Digest),
                Digest("handler" + compiled.Digest), Digest("input"), Digest(Schema)))],
            JsonSerializer.SerializeToElement(new { }));
    }

    private static CompiledService CompileTwoJobVersions()
    {
        var definition = Service.Create("durable-proof");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var older = definition.Job("execute", 1, number, number).In(pool).Handler("durable.execute");
        var newer = definition.Job("execute", 2, number, number).In(pool).Handler("durable.execute.v2");
        definition.Workflow("flow", 1, number)
            .Dispatch("first", older, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "second"))
            .Dispatch("second", newer, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "done"))
            .End("done");
        var compiler = ServiceCompiler.Compile(definition.Build());
        return compiler.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiler.Diagnostics));
    }

    private sealed class VersionSearchAccess : IRemoteWorkflowVisitAccess, IRemoteWorkflowSearchAccess, IRemoteWorkflowPoolSearchAccess
    {
        public string PhysicalPool { get; set; } = string.Empty;

        public long? Refused { get; set; }

        public List<long> Asked { get; } = [];

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, bool submit, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.ActorId == "producer" && principal.TenantId == intent.Run.Tenant);

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, JobKeyV1 job, string scope, long generation, CancellationToken cancellationToken) =>
            this.Allows(principal, job);

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool, CancellationToken cancellationToken) =>
            physicalPool == this.PhysicalPool ? this.Allows(principal, job) : ValueTask.FromResult(false);

        private ValueTask<bool> Allows(RemoteJobPrincipal principal, JobKeyV1 job)
        {
            this.Asked.Add(job.Version);
            return ValueTask.FromResult(principal.ActorId == "producer" && job.Version != this.Refused);
        }
    }

    private sealed class PoolCountAccess(string pool) : IRemotePoolTenantCountAccess
    {
        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, string service, string physicalPool, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.ActorId == "producer" && physicalPool == pool);
    }
}
