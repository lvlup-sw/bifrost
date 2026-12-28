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

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task RetainedWorkerServesBothActivationsWithOneHandler()
    {
        var older = Compile(terminalFirst: true);
        var current = Compile(terminalFirst: true, supervisedRetry: true);
        await Assert.That(current.Digest).IsNotEqualTo(older.Digest);
        var (olderActivation, currentActivation) = (WorkerActivation(older), WorkerActivation(current));
        var seen = new List<JobAttemptContext>();
        await using var provider = BuildRetainedWorker(current, currentActivation, workers => workers
            .Retain(older.Worker, olderActivation, olderActivation.Workers)
            .Bind(ExecuteHandle(current), (_, input, attempt, _) =>
            {
                seen.Add(attempt);
                return ValueTask.FromResult(input + 1);
            }));
        var handlers = provider.GetRequiredService<DurableWorkerHandlers>();

        var fromOlder = await handlers.InvokeAsync(WorkerRequest(older, olderActivation));
        var fromCurrent = await handlers.InvokeAsync(WorkerRequest(current, currentActivation));

        await Assert.That(fromOlder.GetInt32()).IsEqualTo(3);
        await Assert.That(fromCurrent.GetInt32()).IsEqualTo(3);
        await Assert.That(seen[0].ActivationId).IsEqualTo(olderActivation.Identity);
        await Assert.That(seen[0].Executable).IsEqualTo(olderActivation.GetExecutable(older.Worker.Jobs[0].Key));
        await Assert.That(seen[1].ActivationId).IsEqualTo(currentActivation.Identity);
        await Assert.That(seen[1].Executable).IsEqualTo(currentActivation.GetExecutable(current.Worker.Jobs[0].Key));
        await Assert.That(TestValue.Required(seen[1].Executable).ArtifactDigest).IsNotEqualTo(TestValue.Required(seen[0].Executable).ArtifactDigest);
    }

    [Test]
    public async Task RetainedWorkerBindsTheSameJobVersionWithOtherSchemasSeparately()
    {
        const string legacy = "durable.value.v0";
        var older = Compile(terminalFirst: true);
        var current = Compile(terminalFirst: true, supervisedRetry: true);
        var job = older.Worker.Jobs[0];
        var olderRole = older.Worker with
        {
            Jobs = [job with { InputSchema = legacy, ResultSchema = legacy, Handler = job.Handler with { InputSchemas = [legacy], OutputSchema = legacy } }],
        };
        var (olderActivation, currentActivation) = (WorkerActivation(older), WorkerActivation(current));
        var legacyHandle = new JobHandle<int, int>(ExecuteHandle(current).Key, legacy, legacy);
        await using var provider = BuildRetainedWorker(current, currentActivation, workers => workers
            .Retain(olderRole, olderActivation, olderActivation.Workers)
            .Bind(ExecuteHandle(current), (_, input, _, _) => ValueTask.FromResult(input + 1))
            .Bind(legacyHandle, (_, input, _, _) => ValueTask.FromResult(input * 10)));
        var handlers = provider.GetRequiredService<DurableWorkerHandlers>();

        var fromOlder = await handlers.InvokeAsync(WorkerRequest(older, olderActivation) with { InputSchema = legacy, ResultSchema = legacy });
        var fromCurrent = await handlers.InvokeAsync(WorkerRequest(current, currentActivation));

        await Assert.That(fromOlder.GetInt32()).IsEqualTo(20);
        await Assert.That(fromCurrent.GetInt32()).IsEqualTo(3);
    }

    [Test]
    public async Task RetainedWorkerRefusesAnActivationItDoesNotServe()
    {
        var older = Compile(terminalFirst: true);
        var current = Compile(terminalFirst: true, supervisedRetry: true);
        var currentActivation = WorkerActivation(current);
        await using var provider = BuildRetainedWorker(current, currentActivation, workers => workers
            .Bind(ExecuteHandle(current), (_, input, _, _) => ValueTask.FromResult(input)));
        var handlers = provider.GetRequiredService<DurableWorkerHandlers>();

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await handlers.InvokeAsync(WorkerRequest(older, WorkerActivation(older))));
    }

    [Test]
    public async Task RetainedOnlyJobRunsOnlyUnderTheRetainedActivation()
    {
        var older = Compile(terminalFirst: true, jobName: "legacy");
        var current = Compile(terminalFirst: true);
        var (olderActivation, currentActivation) = (WorkerActivation(older), WorkerActivation(current));
        await using var provider = BuildRetainedWorker(current, currentActivation, workers => workers
            .Retain(older.Worker, olderActivation, olderActivation.Workers)
            .Bind(ExecuteHandle(current), (_, input, _, _) => ValueTask.FromResult(input))
            .Bind(ExecuteHandle(older), (_, input, _, _) => ValueTask.FromResult(input * 10)));
        var handlers = provider.GetRequiredService<DurableWorkerHandlers>();

        await Assert.That((await handlers.InvokeAsync(WorkerRequest(older, olderActivation))).GetInt32()).IsEqualTo(20);
        var crossed = WorkerRequest(older, olderActivation) with { ActivationId = currentActivation.Identity };
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await handlers.InvokeAsync(crossed));
    }

    [Test]
    public async Task RetainedRoleWithAnUnboundJobFailsAtStartup()
    {
        var older = Compile(terminalFirst: true, jobName: "legacy");
        var current = Compile(terminalFirst: true);
        var (olderActivation, currentActivation) = (WorkerActivation(older), WorkerActivation(current));

        var failure = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await using var provider = BuildRetainedWorker(current, currentActivation,
                workers => workers.Retain(older.Worker, olderActivation, olderActivation.Workers)
                    .Bind(ExecuteHandle(current), (_, input, _, _) => ValueTask.FromResult(input)));
            provider.GetRequiredService<DurableWorkerHandlers>();
        });

        await Assert.That(failure!.Message).Contains("legacy@1");
        await Assert.That(failure.Message).Contains(olderActivation.Identity);
    }

    [Test]
    public async Task RetainRefusesARoleItCannotServe()
    {
        var older = Compile(terminalFirst: true);
        var current = Compile(terminalFirst: true, supervisedRetry: true);
        var (olderActivation, currentActivation) = (WorkerActivation(older), WorkerActivation(current));
        var services = new ServiceCollection();
        var workers = services.AddBifrostDurableWorker(current.Worker, currentActivation, currentActivation.Workers, FixtureFairnessJson.Default.Options);
        var otherDefinition = Service.Create("other-service");
        var number = new Schema<int>(Schema);
        otherDefinition.Job("execute", 1, number, number).In(otherDefinition.Pool("logical")).Handler("durable.execute");
        var other = ServiceCompiler.Compile(otherDefinition.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");

        await Assert.ThrowsAsync<ArgumentException>(() => Task.FromResult(workers.Retain(other.Worker, WorkerActivation(other), WorkerActivation(other).Workers)));
        await Assert.ThrowsAsync<ArgumentException>(() => Task.FromResult(workers.Retain(older.Worker, currentActivation, currentActivation.Workers)));
        await Assert.ThrowsAsync<ArgumentException>(() => Task.FromResult(workers.Retain(current.Worker, currentActivation, currentActivation.Workers)));
        workers.Retain(older.Worker, olderActivation, olderActivation.Workers);
        await Assert.ThrowsAsync<ArgumentException>(() => Task.FromResult(workers.Retain(older.Worker, olderActivation, olderActivation.Workers)));
    }

    [Test]
    public async Task InProcessWorkerFinishesARunOfARetainedActivationAfterTheGraphChanges()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        var schema = "r" + Guid.NewGuid().ToString("N");
        var older = Compile(terminalFirst: true);
        var current = Compile(terminalFirst: true, supervisedRetry: true);
        WorkflowActivation retained;
        DispatchIntent intent;
        Guid work;
        await using (var original = await Fixture.StartAsync(service: older, providerSchema: schema, supervisedLimits: NewSupervisorLimits(),
            terminalFirst: true, effects: true, effectPlan: new FixtureRerunEffectPlan(), inProcessWorker: (input, _, _) => ValueTask.FromResult(input)))
        {
            using var scope = original.OpenEffectScope();
            retained = scope.ServiceProvider.GetRequiredService<WorkflowActivationCatalog>().Current;
            intent = await original.StageDispatchAsync(original.NewRun(), Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct, actor: "producer");
            work = ((await original.Dispatcher.AdmitAsync(new(intent.Address), cancellationToken: ct)).Receipt ?? throw new InvalidOperationException("Expected non-null value.")).WorkId;
        }

        var seen = new TaskCompletionSource<JobAttemptContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var upgraded = await Fixture.StartAsync(service: current, retained: retained, retainedService: older, providerSchema: schema,
            supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true, effectPlan: new FixtureRerunEffectPlan(),
            inProcessWorker: (input, attempt, _) =>
            {
                seen.TrySetResult(attempt);
                return ValueTask.FromResult(input + 25);
            });
        var claim = (await upgraded.Supervisor.ClaimAsync(intent.Address, work, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        var disposition = (await upgraded.Supervisor.AdvanceAsync(claim, ct)).Disposition;
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                if (disposition != SupervisorDisposition.Waiting) return true;
                disposition = (await upgraded.Supervisor.AdvanceAsync(claim, token)).Disposition;
                return disposition != SupervisorDisposition.Waiting;
            },
            TimeSpan.FromMinutes(1),
            ct);

        var attempt = await seen.Task.WaitAsync(ct);
        await Assert.That(disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That(attempt.ActivationId).IsEqualTo(retained.Manifest.Identity);
        var outcome = (await upgraded.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(outcome.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
    }

    private static ActivationManifest WorkerActivation(CompiledService compiled)
    {
        var bindings = new FixtureBindings(compiled.Coordinator);
        return ActivationManifest.Create(compiled.Coordinator, compiled.Worker, bindings.ArtifactDigest, bindings.Bindings, bindings.Readers,
            [.. compiled.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, Digest("worker" + compiled.Digest), Digest("handler" + compiled.Digest), Digest("input"), Digest(Schema)))],
            JsonSerializer.SerializeToElement(new { }));
    }

    private static JobHandle<int, int> ExecuteHandle(CompiledService compiled)
    {
        var job = compiled.Worker.Jobs[0].Key;
        return new(new(compiled.Worker.Header.ServiceKey, job.Name, job.Version), Schema, Schema);
    }

    /// <summary>The caller disposes the provider after the last call. The handlers open a scope of it for each call.</summary>
    private static ServiceProvider BuildRetainedWorker(CompiledService current, ActivationManifest activation,
        Action<DurableWorkerHandlerBuilder> bind)
    {
        var services = new ServiceCollection();
        bind(services.AddBifrostDurableWorker(current.Worker, activation, activation.Workers, FixtureFairnessJson.Default.Options));
        return services.BuildServiceProvider();
    }

    private static IsolatedWorkerRequest WorkerRequest(CompiledService compiled, ActivationManifest activation)
    {
        var job = compiled.Worker.Jobs[0];
        return new IsolatedWorkerRequest(Guid.NewGuid(), new DispatchAddress("tenant-test", "scope", 1, Guid.NewGuid()), Guid.NewGuid(),
            activation.Identity, activation.GetExecutable(job.Key), job.InputSchema, job.ResultSchema, Json(2),
            DateTimeOffset.UtcNow.AddMinutes(5), 0)
        {
            WorkId = Guid.NewGuid(),
            OperationKey = "operation",
        };
    }
}
