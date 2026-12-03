using System.Text.Json;

using Marten;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Execution.Continuation;
using Strategos.Services;
using Strategos.Services.Compilation;

using Wolverine;

namespace Strategos.Samples.OrderExport;

internal static class ExportVerification
{
    private const string Tenant = "example-orders";
    private const string Scope = "warehouse-west";
    private static readonly TimeSpan PollInterval = TimeSpan.FromMilliseconds(100);

    internal static async Task RunAsync(CompiledService compiled, string connection, CancellationToken cancellationToken)
    {
        var scratch = Directory.CreateTempSubdirectory("strategos-order-export-");
        try
        {
            await VerifyAsync(compiled, connection, scratch.FullName, cancellationToken);
        }
        finally
        {
            scratch.Delete(recursive: true);
        }
    }

    private static async Task VerifyAsync(CompiledService graph, string connection, string scratch, CancellationToken ct)
    {
        var worker = graph.Worker.Jobs.Single();
        var requirements = RoleArtifacts.Requirements(graph.Coordinator);
        string artifactDigest = LocalExportWorker.Digest(await File.ReadAllBytesAsync(typeof(ExportVerification).Assembly.Location, ct));
        var bindings = new ExportBindings(requirements, artifactDigest);
        var activation = ActivationManifest.Create(graph.Coordinator, graph.Worker, artifactDigest,
            bindings.Bindings, bindings.Readers,
            [new(worker.Key, worker.Handler.Id, artifactDigest, artifactDigest, artifactDigest, artifactDigest)],
            JsonSerializer.SerializeToElement(new { environment = "source-verification" }));
        var catalog = new WorkflowActivationCatalog(new WorkflowActivation(activation, graph.Coordinator, bindings));
        var runSuffix = Guid.NewGuid().ToString("N");
        string schema = "s" + runSuffix;
        string pool = OrderExportDefinition.Pool + ":" + runSuffix;
        string candidates = Path.Combine(scratch, "candidates");
        string destination = Path.Combine(scratch, "destination");
        var runner = new LocalExportWorker(candidates, activation);
        using var host = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
        {
            options.Services.AddSingleton(catalog);
            options.Services.AddSingleton<IDurableResultReader>(new ExportResultReader(artifactDigest));
            options.Services.AddSingleton(new DurableDispatchRoutes([graph.Dispatcher], [new(graph.Digest, worker.Key, pool, new(1, 1))]));
            options.Services.AddSingleton<IIsolatedWorkerLauncher>(runner);
            options.Services.AddSingleton<IWorkerArtifactVerifier>(runner);
            options.Services.AddSingleton<IWorkerEffectReconciler>(runner);
            options.Services.AddSingleton(new SupervisorLimits(pool, 1, 1, 8, 2, 1,
                TimeSpan.FromMinutes(1), TimeSpan.FromSeconds(20), TimeSpan.FromMinutes(2)));
            options.UseStrategosDurableWorkflow(connection, schema + "docs", schema + "messages", schema + "queues",
                Check(requirements), Check(RoleArtifacts.Requirements(graph.Dispatcher)));
            options.UseStrategosWorkflowSupervisor();
        }).Build();
        await host.Services.MigrateStrategosWorkflowStorageAsync(ct);
        await host.StartAsync(ct);
        try
        {
            await using var scope = host.Services.CreateAsyncScope();
            var services = scope.ServiceProvider;
            var documents = services.GetRequiredService<IDocumentStore>();
            var coordinator = services.GetRequiredService<DurableCoordinator>();
            var supervisor = services.GetRequiredService<AttemptSupervisor>();
            runner.Supervisor = supervisor;
            await using var source = NpgsqlDataSource.Create(connection);
            var publisher = new ExportPublication(source, documents, candidates, destination);
            await VerifyFlowAsync(graph, runSuffix, coordinator, supervisor, runner, publisher, documents, host.Services, destination, ct);
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    private static async Task VerifyFlowAsync(CompiledService graph, string scopeSuffix, DurableCoordinator coordinator,
        AttemptSupervisor supervisor, LocalExportWorker runner, ExportPublication publisher, IDocumentStore documents,
        IServiceProvider services, string destination, CancellationToken ct)
    {
        var oldRun = new WorkflowRunIdentity(Tenant, Scope + ":" + scopeSuffix, 1, OrderExportDefinition.Workflow, graph.Digest);
        var newRun = oldRun with { Generation = 2 };
        var captured = DateTimeOffset.UtcNow;
        var deadline = captured.AddMinutes(2);
        var activationInputs = new WorkflowActivationInputs(captured, "{}");
        var original = await publisher.StartAsync(coordinator, oldRun, new("batch-a", 1, deadline, [new("order-old", 1)]),
            activationInputs, ct) ?? throw new InvalidOperationException("Original order export did not dispatch.");
        var originalWork = await WaitForWorkAsync(documents, original.InvocationId, ct);
        var oldClaim = await supervisor.ClaimAsync(original.Address, originalWork, ct)
            ?? throw new InvalidOperationException("Original receipt was not claimed.");
        var oldLaunch = await supervisor.AdvanceAsync(oldClaim, ct);
        Require(oldLaunch is { LaunchId: not null, Disposition: SupervisorDisposition.Waiting } && runner.Starts == 1,
            "Original worker was not active under the only CPU slot.");

        var state = new ExportState("batch-a", 2, deadline, [new("order-z", 5), new("order-a", 2)]);
        var current = await publisher.StartAsync(coordinator, newRun, state, activationInputs, ct)
            ?? throw new InvalidOperationException("New generation did not commit under saturation.");
        var replay = await publisher.StartAsync(coordinator, newRun, state, activationInputs, ct);
        Require(replay?.InvocationId == current.InvocationId && replay.OperationKey == current.OperationKey &&
                replay.AdmissionDeadline == current.AdmissionDeadline && replay.InputBytes.SequenceEqual(current.InputBytes) && runner.Starts == 1,
            "Exact ingress replay changed the active request or launched more work.");
        try
        {
            var changedSource = state with { Rows = [new("order-a", 200)] };
            await publisher.StartAsync(coordinator, newRun, changedSource, activationInputs, ct);
            throw new InvalidOperationException("Replaying the same export generation accepted a changed source snapshot.");
        }
        catch (InvalidOperationException error) when (error.Message == "This workflow generation already has different immutable input.")
        {
            // The coordinator retained the first source snapshot. The exact original rows are verified at publication.
        }

        runner.Complete(oldLaunch.LaunchId!.Value);
        Require((await supervisor.AdvanceAsync(oldClaim, ct)).Disposition == SupervisorDisposition.LeaseLost &&
                (await publisher.PublishAsync(oldRun, paused: false, advisory: false, ct)).Disposition == PublicationDisposition.Superseded &&
                await supervisor.SweepRetiredAsync(1, ct) == 1,
            "A superseded worker still had publication or execution authority.");

        var currentWork = await WaitForWorkAsync(documents, current.InvocationId, ct);
        var claim = await supervisor.ClaimAsync(current.Address, currentWork, ct)
            ?? throw new InvalidOperationException("Current receipt was not claimed.");
        runner.DropNextStart = true;
        var uncertain = await supervisor.AdvanceAsync(claim, ct);
        Require(uncertain is { LaunchId: not null, Disposition: SupervisorDisposition.Waiting } && runner.Starts == 2,
            "The controlled provider did not retain the lost launch response.");
        runner.Complete(uncertain.LaunchId!.Value);
        await using var replacement = services.CreateAsyncScope();
        var finished = await replacement.ServiceProvider.GetRequiredService<AttemptSupervisor>().AdvanceAsync(claim, ct);
        Require(finished.Disposition == SupervisorDisposition.Committed && finished.LaunchId == uncertain.LaunchId && runner.Starts == 2,
            "A replacement supervisor failed to recover the single launch.");
        var result = await WaitForResultAsync(documents, newRun, ct);
        var paused = await publisher.PublishAsync(newRun, paused: true, advisory: false, ct);
        var advisory = await publisher.PublishAsync(newRun, paused: false, advisory: true, ct);
        Require(paused.Disposition == PublicationDisposition.Paused && advisory.Disposition == PublicationDisposition.Advisory &&
                advisory.Sha256 == result.Artifact.Sha256 && !Directory.Exists(destination),
            "Paused or advisory publication wrote a CSV.");
        var published = await publisher.PublishAsync(newRun, paused: false, advisory: false, ct);
        var repeated = await publisher.PublishAsync(newRun, paused: false, advisory: false, ct);
        string csv = await File.ReadAllTextAsync(published.Path!, ct);
        Require(published.Disposition == PublicationDisposition.Created && repeated.Disposition == PublicationDisposition.Existing &&
                repeated.Path == published.Path && published.Sha256 == repeated.Sha256 &&
                csv == "order,quantity\norder-a,2\norder-z,5\n" && Directory.GetFiles(destination, "*.csv", SearchOption.AllDirectories).Length == 1,
            "The eligible publication or exact replay produced the wrong CSV.");
        await File.WriteAllTextAsync(published.Path!, "different", ct);
        try
        {
            await publisher.PublishAsync(newRun, paused: false, advisory: false, ct);
            throw new InvalidOperationException("Publication accepted substituted bytes at the existing effect address.");
        }
        catch (InvalidOperationException error) when (error.Message == "The immutable destination has different bytes for the same identity.")
        {
            Console.WriteLine("Order export verified supersession, launch recovery, pause, advisory, replay and immutable conflict.");
        }
    }

    private static HostActivationCheck Check(RoleRequirements requirements) =>
        new(requirements, new HostRegistration(HostExecutionMode.Durable, requirements.Bindings, requirements.SchemaIds,
            requirements.Header.RequiredCapabilities, requirements.Resources), requirements.Header.Role,
            requirements.Header.GraphDigest, HostConfigurationSource.CSharp("OrderExportDefinition.cs", 1));

    private static async Task<Guid> WaitForWorkAsync(IDocumentStore store, Guid id, CancellationToken ct)
    {
        while (true)
        {
            await using var session = store.QuerySession();
            var visit = await session.LoadAsync<WorkflowVisitDocument>(id, ct);
            if (visit?.Visit.WorkId is { } work)
            {
                return work;
            }

            await Task.Delay(PollInterval, ct);
        }
    }

    private static async Task<ExportResult> WaitForResultAsync(IDocumentStore store, WorkflowRunIdentity run, CancellationToken ct)
    {
        while (true)
        {
            await using var session = store.QuerySession();
            var document = await session.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(run), ct);
            if (document?.State.Deserialize(ExportJson.Default.ExportState)?.Result is { } result)
            {
                return result;
            }

            await Task.Delay(PollInterval, ct);
        }
    }

    private static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidOperationException(message);
        }
    }

    private sealed class ExportResultReader(string artifactDigest) : IDurableResultReader
    {
        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            schema == OrderExportDefinition.ResultSchema && readerDigest == artifactDigest &&
            result.Deserialize(ExportJson.Default.ExportResult) is { EffectId: var effect } && effect != Guid.Empty;
    }
}
