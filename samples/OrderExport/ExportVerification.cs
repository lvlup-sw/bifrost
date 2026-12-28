using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Text.Json;

using Bifrost.Contracts;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Samples.OrderExport;

internal static partial class ExportVerification
{
    private const string Tenant = "example-orders";
    private const string Scope = "warehouse-west";
    private static readonly TimeSpan PollInterval = TimeSpan.FromMilliseconds(100);

    internal static async Task RunAsync(CompiledService compiled, string connection, CancellationToken cancellationToken)
    {
        var scratch = Directory.CreateTempSubdirectory("bifrost-order-export-");
        try
        {
            await VerifyAsync(compiled, connection, scratch.FullName, 1, cancellationToken);
            await VerifyAsync(compiled, connection, scratch.FullName, 2, cancellationToken);
        }
        finally
        {
            scratch.Delete(recursive: true);
        }
    }

    private static async Task VerifyAsync(CompiledService graph, string connection, string scratch, int slots, CancellationToken ct)
    {
        string artifactDigest = LocalExportWorker.Digest(await File.ReadAllBytesAsync(typeof(ExportVerification).Assembly.Location, ct));
        var bindings = new OrderExportDefinitionContinuationBindings(ExportJson.Default.Options).Activate(graph.Coordinator, artifactDigest);
        var activation = ActivationManifest.Create(graph.Coordinator, graph.Worker, artifactDigest,
            bindings.Bindings, bindings.Readers,
            graph.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, artifactDigest, artifactDigest, artifactDigest, artifactDigest)),
            JsonSerializer.SerializeToElement(new { environment = "source-verification" }));
        var catalog = new WorkflowActivationCatalog(new WorkflowActivation(activation, graph.Coordinator, bindings));
        var runSuffix = Guid.NewGuid().ToString("N");
        string schema = "s" + runSuffix;
        string pool = OrderExportDefinition.Pool + ":" + runSuffix;
        string candidates = Path.Combine(scratch, "candidates");
        string destinationPath = Path.Combine(scratch, "destination");
        var fault = new PublicationFault();
        var destination = new ExportFileDestination(destinationPath, "order-export-fixture", fault.AfterWriteAsync);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
        var fence = new ExportGenerationFence(source);
        var artifacts = new ExportArtifacts(Path.Combine(scratch, "rendered"));
        using var host = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).ConfigureServices(services =>
        {
            services.AddSingleton(catalog);
            ExportProducer.Register(services);
            services.AddSingleton<IDurableResultReader>(new ExportResultReader(artifactDigest));
            ExportWorkers.Register(services, graph.Worker, activation, artifacts);
            services.AddSingleton(new DurableDispatchRoutes([graph.Dispatcher], graph.Dispatcher.Jobs.Select(
                job => new DurableJobRoute(graph.Digest, job.Key, pool, new() { Pool = slots, PerTenant = slots }))));
            services.AddSingleton(provider => new LocalExportWorker(candidates, activation, fence, artifacts,
                provider.GetRequiredService<DurableWorkerHandlers>()));
            services.AddSingleton<IIsolatedWorkerLauncher>(provider => provider.GetRequiredService<LocalExportWorker>());
            services.AddSingleton<IWorkerArtifactVerifier>(provider => provider.GetRequiredService<LocalExportWorker>());
            services.AddSingleton<IWorkerEffectReconciler>(provider => provider.GetRequiredService<LocalExportWorker>());
            services.AddSingleton(new SupervisorLimits { Budget = pool, CpuSlots = slots, ProviderPermits = slots, SpendLimit = 12, LaunchSpend = 2, WaitSlots = 1, ExternalWait = TimeSpan.FromMinutes(1), HeartbeatLease = TimeSpan.FromSeconds(20), ExecutionTimeout = TimeSpan.FromMinutes(2) });
            services.AddBifrostDurableWorkflow(connection, new DurableWorkflowSchemas { Documents = schema + "docs", Messages = schema + "messages", Queues = schema + "queues" },
                Check(RoleArtifacts.Requirements(graph.Coordinator)), Check(RoleArtifacts.Requirements(graph.Dispatcher)));
            services.AddBifrostWorkflowSupervisor();
            services.AddBifrostWorkflowEffects([destination.Protection(Tenant)]);
        }).Build();
        await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
        await host.Services.MigrateBifrostWorkflowEffectsAsync(ct);
        await host.StartAsync(ct);
        try
        {
            await using var scope = host.Services.CreateAsyncScope();
            var services = scope.ServiceProvider;
            var runtime = new ExportRuntime(
                new WorkflowHistoryReader(services.GetRequiredService<VisitAndResultStore>()),
                services.GetRequiredService<DurableDispatcher>(), pool);
            var supervisor = services.GetRequiredService<AttemptSupervisor>();
            var runner = services.GetRequiredService<LocalExportWorker>();
            runner.Supervisor = supervisor;
            var effects = services.GetRequiredService<WorkflowEffectJournal>();
            var publisher = new ExportPublication(fence, runtime.History, candidates, destination, effects, services.GetRequiredService<IServiceScopeFactory>());
            string sourcePath = Path.Combine(scratch, "source.json");
            if (slots == 2)
            {
                await VerifyConcurrentStartsAsync(graph, runSuffix, supervisor, runner, publisher, runtime, sourcePath, ct);
                return;
            }

            await VerifyFlowAsync(graph, runSuffix, supervisor, runner, publisher, runtime,
                host.Services, sourcePath, destination, destinationPath, effects, fault, ct);
            await VerifyPreparationPathsAsync(graph, runSuffix, services.GetRequiredService<DurableCoordinator>(), supervisor, runner,
                publisher, runtime, sourcePath, candidates, destinationPath, ct);
            await VerifyCandidateFenceAsync(graph, runSuffix, supervisor, runner, publisher, runtime,
                sourcePath, candidates, ct);
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    private sealed record IssuedExport(WorkflowStartReceipt Receipt, string InitialState);

    private sealed record ExportRuntime(WorkflowHistoryReader History, DurableDispatcher Dispatcher, string Pool)
    {
        public async Task<(SupervisedClaim Claim, DispatchIntent Intent)> ClaimAsync(Guid invocation, CancellationToken ct)
        {
            var grant = await this.Dispatcher.TryClaimNextAsync(this.Pool, ct)
                ?? throw new InvalidOperationException("There was no eligible export in the pool.");
            Require(grant.Claim.Address.InvocationId == invocation && grant.Intent.Address == grant.Claim.Address,
                "The supervisor claimed a different export from the committed invocation.");
            return grant;
        }

        public async Task<SupervisedClaim> ClaimExportAsync(IssuedExport issued, CancellationToken ct)
        {
            var firstInvocation = issued.Receipt.FirstInvocation
                ?? throw new InvalidOperationException("Issued export receipt requires a first invocation.");
            var (claim, intent) = await this.ClaimAsync(firstInvocation, ct);
            var state = JsonSerializer.Deserialize(issued.InitialState, ExportJson.Default.ExportState)
                ?? throw new InvalidOperationException("Issued export InitialState deserialized to null.");
            var expected = JsonSerializer.SerializeToElement(OrderExportDefinition.Request(state), ExportJson.Default.ExportRequest);
            using var actual = JsonDocument.Parse(intent.InputBytes.AsMemory());
            Require(intent.OperationKey == OrderExportDefinition.Operation(state).Value &&
                intent.AdmissionDeadline == state.AdmissionDeadline && JsonElement.DeepEquals(actual.RootElement, expected),
                "The worker input, operation key or deadline changed between ingress and grant.");
            return claim;
        }
    }

    private static async Task<IssuedExport?> StartIssuedAsync(ExportPublication publisher, ExportRuntime runtime,
        WorkflowRunIdentity run, ExportState state, CancellationToken ct)
    {
        var decision = await publisher.StartAsync(run, state, ct);
        if (decision is WorkflowStartResult.Rejected rejected)
        {
            throw new ExportStartException(rejected.Reason);
        }

        var receipt = ((WorkflowStartResult.Accepted)decision).Receipt;
        if (receipt.Tenant != run.Tenant || receipt.Scope != run.Scope || receipt.Generation != run.Generation ||
            receipt.GraphDigest != run.GraphDigest || receipt.FirstInvocation is not { } id)
        {
            throw new InvalidOperationException("The issued export does not match the authorized generation.");
        }

        var saved = await runtime.History.ReadRunAsync(run, ct);
        return saved?.FirstInvocation == id && saved.CurrentInvocation == id ? new(receipt, saved.InitialState) : null;
    }

    private sealed class ExportStartException(JobStartFailure reason) : Exception(reason.ToString())
    {
        internal JobStartFailure Reason { get; } = reason;
    }

    // Even equal bytes do not change the version pinned by the original generation.
    // Restore the original destination evidence in the fixture.
    private static async Task VerifyFlowAsync(CompiledService graph, string scopeSuffix,
        AttemptSupervisor supervisor, LocalExportWorker runner, ExportPublication publisher, ExportRuntime runtime,
        IServiceProvider services, string sourcePath, ExportFileDestination destination, string destinationPath,
        WorkflowEffectJournal effects, PublicationFault fault, CancellationToken ct)
    {
        var oldRun = new WorkflowRunIdentity(Tenant, Scope + ":" + scopeSuffix, 1, OrderExportDefinition.Workflow, graph.Digest);
        var newRun = oldRun with { Generation = 2 };
        var captured = DateTimeOffset.UtcNow;
        var deadline = captured.AddMinutes(2);
        var oldSource = await CaptureSourceAsync(sourcePath, "snapshot/v1", [new("order-old", 1)], ct);
        var original = await StartIssuedAsync(publisher, runtime, oldRun,
            new("batch-a", oldRun.Generation, deadline, oldSource.Identity, oldSource.Rows), ct)
            ?? throw new InvalidOperationException("Original order export did not dispatch.");
        var oldClaim = await runtime.ClaimExportAsync(original, ct);
        var oldLaunch = await supervisor.AdvanceAsync(oldClaim, ct);
        Require(oldLaunch is { LaunchId: not null, Disposition: SupervisorDisposition.Waiting } && runner.Starts == 1,
            "Original worker was not active under the only CPU slot.");

        var newSource = await CaptureSourceAsync(sourcePath, "snapshot/v2", [new("order-z", 5), new("order-a", 2)], ct);
        Require(!ExportSourceSnapshot.Matches(newSource.Identity, newSource.Rows.Reverse().ToImmutableArray()),
            "Reordering the same rows must change the ordered digest.");
        await RequireSourceRefusedAsync(sourcePath, newSource.Identity with { Length = newSource.Identity.Length - 1 }, ct);
        var state = new ExportState("batch-a", newRun.Generation, deadline, newSource.Identity, newSource.Rows);
        var current = await StartIssuedAsync(publisher, runtime, newRun, state, ct)
            ?? throw new InvalidOperationException("New generation did not commit under saturation.");
        var replay = await StartIssuedAsync(publisher, runtime, newRun, state, ct);
        Require(replay == current && runner.Starts == 1,
            "Exact ingress replay changed the active request or launched more work.");
        var relabelledSource = await CaptureSourceAsync(sourcePath, "snapshot/relabel", newSource.Rows, ct);
        Require(relabelledSource.Identity.Sha256 == newSource.Identity.Sha256 &&
            relabelledSource.Identity.RowsSha256 == newSource.Identity.RowsSha256 &&
            relabelledSource.Identity.Length == newSource.Identity.Length,
            "The source version replay fixture must retain the exact source bytes and row order.");
        try
        {
            await StartIssuedAsync(publisher, runtime, newRun, state with { Source = relabelledSource.Identity }, ct);
            throw new InvalidOperationException("Replaying an existing export generation accepted a different source version.");
        }
        catch (ExportStartException error) when (error.Reason == JobStartFailure.Conflict)
        {
        }

        await runner.CompleteAsync(oldLaunch.LaunchId!.Value, ct);
        Require((await supervisor.AdvanceAsync(oldClaim, ct)).Disposition == SupervisorDisposition.LeaseLost &&
                (await publisher.PublishAsync(oldRun, paused: false, advisory: false, ct)).Disposition == PublicationDisposition.Superseded &&
                await supervisor.SweepRetiredAsync(1, ct) == 1,
            "A superseded worker still had publication or execution authority.");

        var claim = await runtime.ClaimExportAsync(current, ct);
        runner.DropNextStart = true;
        var uncertain = await supervisor.AdvanceAsync(claim, ct);
        Require(uncertain is { LaunchId: not null, Disposition: SupervisorDisposition.Waiting } && runner.Starts == 2,
            "The controlled provider did not retain the lost launch response.");
        var substituted = await CaptureSourceAsync(sourcePath, "snapshot/mutated", [new("order-z", 5), new("order-b", 2)], ct);
        Require(substituted.Identity.Length == newSource.Identity.Length && substituted.Identity.Sha256 != newSource.Identity.Sha256,
            "The changed source fixture must have different bytes of the same length.");
        await RequireSourceRefusedAsync(sourcePath, newSource.Identity, ct);

        await runner.CompleteAsync(uncertain.LaunchId!.Value, ct);
        await using var replacement = services.CreateAsyncScope();
        var finished = await replacement.ServiceProvider.GetRequiredService<AttemptSupervisor>().AdvanceAsync(claim, ct);
        Require(finished.Disposition == SupervisorDisposition.Committed && finished.LaunchId == uncertain.LaunchId && runner.Starts == 2,
            "A replacement supervisor failed to recover the single launch.");
        var result = await WaitForResultAsync(runtime, newRun, ct);
        Require(result.Source == newSource.Identity && result.Source.Sha256 != result.Source.RowsSha256 &&
            result.Rows == newSource.Rows.Length, "The recovered export did not echo its exact raw source and ordered rows.");
        Console.WriteLine("Order export verified external source version, raw length and SHA-256, ordered rows and mutation refusal.");
        var paused = await publisher.PublishAsync(newRun, paused: true, advisory: false, ct);
        var advisory = await publisher.PublishAsync(newRun, paused: false, advisory: true, ct);
        Require(paused.Disposition == PublicationDisposition.Paused && advisory.Disposition == PublicationDisposition.Advisory &&
                advisory.Sha256 == result.Artifact.Sha256 && !Directory.Exists(destinationPath) && fault.Writes == 0 &&
                await ReadCaseAsync(effects, runtime, newRun, result, ct) is null,
            "Paused or advisory publication made a destination change or requested send authority.");

        var wrongActivation = newRun with { ActivationId = new string('0', 64) };
        Require((await publisher.PublishAsync(wrongActivation, paused: false, advisory: false, ct)).Disposition ==
                PublicationDisposition.Waiting && fault.Writes == 0,
            "A different explicit activation was accepted for publication.");

        string firstPath = destination.PathFor(ExportFileDestination.RelativePath(claim.Address, result.EffectId.ToString("N")));
        Directory.CreateDirectory(Path.GetDirectoryName(firstPath)!);
        await File.WriteAllTextAsync(firstPath, "order,quantity\norder-a,2\norder-z,5\n", ct);
        var unclaimed = await publisher.PublishAsync(newRun, paused: false, advisory: false, ct);
        Require(unclaimed.Disposition == PublicationDisposition.Reconcile && fault.Writes == 0 &&
                await ReadCaseAsync(effects, runtime, newRun, result, ct) is null,
            "Coincidentally matching destination bytes were accepted without an authorized journal send.");
        File.Delete(firstPath);

        fault.DropNextReply = true;
        var lost = await publisher.PublishAsync(newRun, paused: false, advisory: false, ct);
        byte[] originalCsv = await File.ReadAllBytesAsync(firstPath, ct);
        var uncertainCase = await ReadCaseAsync(effects, runtime, newRun, result, ct);
        Require(lost.Disposition == PublicationDisposition.Reconcile && fault.Writes == 1 &&
                uncertainCase is { FirstSendAt: not null, Observation: null, LastSendRevision: not null } &&
                Encoding.UTF8.GetString(originalCsv) == "order,quantity\norder-a,2\norder-z,5\n",
            "The lost reply did not leave the old file and its original unresolved authorization.");
        File.Delete(firstPath);
        Require((await publisher.PublishAsync(newRun, paused: false, advisory: false, ct)).Disposition ==
                PublicationDisposition.Reconcile && fault.Writes == 1 && !File.Exists(firstPath),
            "An empty destination lookup authorized a resend after an unresolved write.");
        await File.WriteAllTextAsync(firstPath, "different", ct);
        var mixed = await publisher.PublishAsync(newRun, paused: false, advisory: false, ct);
        Require(mixed.Disposition == PublicationDisposition.Reconcile && fault.Writes == 1 &&
                await File.ReadAllTextAsync(firstPath, ct) == "different",
            "An unverified existing file triggered a resend or was accepted as evidence.");

        var newestRun = newRun with { Generation = 3 };
        var newestSource = await CaptureSourceAsync(sourcePath, "snapshot/v3", [new("order-new", 7)], ct);
        var newest = await StartIssuedAsync(publisher, runtime, newestRun,
            new("batch-a", newestRun.Generation, deadline, newestSource.Identity, newestSource.Rows), ct)
            ?? throw new InvalidOperationException("The newer export did not dispatch.");
        var newestClaim = await runtime.ClaimExportAsync(newest, ct);
        var newestLaunch = await supervisor.AdvanceAsync(newestClaim, ct);
        Require(newestLaunch.LaunchId.HasValue && runner.Starts == 3, "The newer worker did not launch exactly once.");
        await runner.CompleteAsync(newestLaunch.LaunchId!.Value, ct);
        Require((await supervisor.AdvanceAsync(newestClaim, ct)).Disposition == SupervisorDisposition.Committed,
            "The newer export did not retain its successful result.");
        var newestResult = await WaitForResultAsync(runtime, newestRun, ct);
        var blocked = await publisher.PublishAsync(newestRun, paused: false, advisory: false, ct);
        Require(blocked.Disposition == PublicationDisposition.Reconcile && fault.Writes == 1 &&
                await ReadCaseAsync(effects, runtime, newestRun, newestResult, ct) is null &&
                Directory.GetFiles(destinationPath, "*.csv", SearchOption.AllDirectories).Length == 1,
            "Unresolved evidence for the earlier generation did not block a newer send.");

        await File.WriteAllBytesAsync(firstPath, originalCsv, ct);
        var published = await publisher.PublishAsync(newestRun, paused: false, advisory: false, ct);
        var repeated = await publisher.PublishAsync(newestRun, paused: false, advisory: false, ct);
        var settledPrior = await ReadCaseAsync(effects, runtime, newRun, result, ct);
        var settledNewest = await ReadCaseAsync(effects, runtime, newestRun, newestResult, ct);
        Require(published.Disposition == PublicationDisposition.Created && repeated.Disposition == PublicationDisposition.Existing &&
                repeated.Path == published.Path && published.Sha256 == repeated.Sha256 && fault.Writes == 2 &&
                settledPrior?.Observation is WorkflowEffectObservation.Applied && settledPrior.LastSendRevision == uncertainCase!.LastSendRevision &&
                settledNewest?.Observation is WorkflowEffectObservation.Applied &&
                await File.ReadAllTextAsync(published.Path!, ct) == "order,quantity\norder-new,7\n" &&
                Directory.GetFiles(destinationPath, "*.csv", SearchOption.AllDirectories).Length == 2,
            "Reconciliation did not recover the exact old receipt and issue one new send.");

        await File.WriteAllTextAsync(published.Path!, "different again", ct);
        var changed = await publisher.PublishAsync(newestRun, paused: false, advisory: false, ct);
        Require(changed.Disposition == PublicationDisposition.Reconcile && fault.Writes == 2,
            "Publication accepted substituted bytes at the applied effect address.");
        Console.WriteLine("Order export verified journal authorization, a lost reply, mixed evidence blocking, and exact receipt recovery.");
        Console.WriteLine("Order export verified supersession, launch recovery, pause, advisory, replay and immutable conflict.");
    }

    private static async Task VerifyCandidateFenceAsync(CompiledService graph, string scopeSuffix,
        AttemptSupervisor supervisor, LocalExportWorker runner, ExportPublication publisher, ExportRuntime runtime,
        string sourcePath, string candidates, CancellationToken ct)
    {
        var oldRun = new WorkflowRunIdentity(Tenant, Scope + ":" + scopeSuffix + ":candidate-fence",
            1, OrderExportDefinition.Workflow, graph.Digest);
        var captured = DateTimeOffset.UtcNow;
        var source = await CaptureSourceAsync(sourcePath, "snapshot/candidate-fence", [new("order-fence", 3)], ct);
        var initial = new ExportState("batch-fence", oldRun.Generation, captured.AddMinutes(2), source.Identity, source.Rows);
        var original = await StartIssuedAsync(publisher, runtime, oldRun, initial, ct)
            ?? throw new InvalidOperationException("The candidate fence fixture did not dispatch.");
        var claim = await runtime.ClaimExportAsync(original, ct);

        var staged = new TaskCompletionSource<Guid>(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        runner.BeforeCandidateCommit = async (id, token) =>
        {
            staged.SetResult(id);
            await release.Task.WaitAsync(token);
        };
        int starts = runner.Starts;
        var pending = supervisor.AdvanceAsync(claim, ct);
        Guid launchId;
        string path;
        string directory;
        string temporaryPattern;
        IssuedExport replacement;
        try
        {
            if (await Task.WhenAny(staged.Task, pending).WaitAsync(ct) == pending)
            {
                throw new InvalidOperationException($"The supervisor returned {(await pending).Disposition} before staging the candidate.");
            }

            launchId = await staged.Task;
            path = LocalExportWorker.FilePath(candidates, $"{Tenant}/{launchId:N}.csv");
            directory = Path.GetDirectoryName(path)
                ?? throw new InvalidOperationException($"Candidate path '{path}' has no parent directory.");
            temporaryPattern = Path.GetFileName(path) + ".*.tmp";
            Require(!File.Exists(path) && Directory.GetFiles(directory, temporaryPattern).Length == 1,
                "The supersession race must run after writing temporary bytes and before candidate acceptance.");
            var newRun = oldRun with { Generation = 2 };
            replacement = await StartIssuedAsync(publisher, runtime, newRun, initial with { Generation = newRun.Generation }, ct)
                ?? throw new InvalidOperationException("The candidate fence replacement did not dispatch.");
            Require(!await supervisor.VerifyLaunchAuthorityAsync(claim, launchId, ct),
                "Normal ingress did not revoke the superseded claim before releasing the candidate write.");
        }
        finally
        {
            runner.BeforeCandidateCommit = null;
            release.TrySetResult();
            await pending;
        }

        Require(await pending is { Disposition: SupervisorDisposition.Waiting } retired && retired.LaunchId == launchId &&
                (await supervisor.AdvanceAsync(claim, ct)).Disposition == SupervisorDisposition.LeaseLost &&
                runner.Starts == starts && !File.Exists(path) && Directory.GetFiles(directory, temporaryPattern).Length == 0 &&
                await supervisor.SweepRetiredAsync(1, ct) == 1,
            "The superseded launch exposed a candidate or retained staged bytes after losing authority.");

        var current = await runtime.ClaimExportAsync(replacement, ct);
        var active = await supervisor.AdvanceAsync(current, ct);
        Require(active is { Disposition: SupervisorDisposition.Waiting, LaunchId: not null } && runner.Starts == starts + 1 &&
                File.Exists(LocalExportWorker.FilePath(candidates, $"{Tenant}/{active.LaunchId:N}.csv")),
            "The valid replacement never exposed its own candidate.");
        Console.WriteLine("Order export verified that supersession after staging blocks candidate acceptance and clears temporary bytes.");
    }

    private static async Task VerifyConcurrentStartsAsync(CompiledService graph, string suffix,
        AttemptSupervisor supervisor, LocalExportWorker runner, ExportPublication publisher, ExportRuntime runtime,
        string sourcePath, CancellationToken ct)
    {
        var source = await CaptureSourceAsync(sourcePath, "snapshot/parallel", [new("order-parallel", 1)], ct);
        var captured = DateTimeOffset.UtcNow;
        var claims = new List<SupervisedClaim>();
        foreach (string scope in new[] { "east", "west" })
        {
            var run = new WorkflowRunIdentity(Tenant, scope + suffix, 1, OrderExportDefinition.Workflow, graph.Digest);
            var intent = await StartIssuedAsync(publisher, runtime, run,
                new(scope, 1, captured.AddMinutes(2), source.Identity, source.Rows), ct)
                ?? throw new InvalidOperationException("The independent export did not dispatch.");
            claims.Add(await runtime.ClaimExportAsync(intent, ct));
        }

        int staged = 0;
        var bothStaged = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        runner.BeforeCandidateCommit = async (_, token) =>
        {
            if (Interlocked.Increment(ref staged) == 2)
            {
                bothStaged.SetResult();
            }

            await bothStaged.Task.WaitAsync(token);
        };
        var launches = await Task.WhenAll(claims.Select(claim => supervisor.AdvanceAsync(claim, ct)));
        if (runner.Starts != 2 || launches.Length != 2 ||
            launches[0] is not { LaunchId: { } first, Disposition: SupervisorDisposition.Waiting } ||
            launches[1] is not { LaunchId: { } second, Disposition: SupervisorDisposition.Waiting } ||
            first == second)
        {
            throw new InvalidOperationException("Independent staged candidates must both be accepted.");
        }

        await Task.WhenAll(runner.StopAsync(first, claims[0], ct).AsTask(), runner.CompleteAsync(first, ct), runner.CompleteAsync(second, ct));
        await runner.CompleteAsync(first, ct);
        Require((await runner.LookupAsync(first, ct)).State == IsolatedWorkerState.Stopped &&
            (await runner.LookupAsync(second, ct)).State == IsolatedWorkerState.Succeeded,
            "The stopped export must stay stopped while the independent export completes.");
        Console.WriteLine("Order export verified concurrent independent starts and terminal stop during completion.");
    }

    private static async Task<WorkflowEffectCase?> ReadCaseAsync(
        WorkflowEffectJournal effects, ExportRuntime runtime, WorkflowRunIdentity run, ExportResult result, CancellationToken ct)
    {
        var saved = await runtime.History.ReadRunAsync(run, ct);
        return saved is not null && await effects.ReadPublicationAnchorAsync(saved.Run, ct) is { } anchor
            ? await effects.ReadPublicationCaseAsync(anchor, new(anchor.Outcome.Address.InvocationId, result.EffectId.ToString("N")), ct)
            : null;
    }

    private sealed class PublicationFault
    {
        internal bool DropNextReply { get; set; }

        internal int Writes { get; private set; }

        internal Task AfterWriteAsync(CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            this.Writes++;
            if (this.DropNextReply)
            {
                this.DropNextReply = false;
                throw new IOException("The controlled destination lost its response after storing the file.");
            }

            return Task.CompletedTask;
        }
    }

    private static async Task<ExportSourceSnapshot> CaptureSourceAsync(
        string path, string version, ImmutableArray<OrderRow> rows, CancellationToken ct)
    {
        string json = JsonSerializer.Serialize(rows, ExportJson.Default.OrderedRows);
        byte[] bytes = Encoding.UTF8.GetBytes(json + "\n");
        await File.WriteAllBytesAsync(path, bytes, ct);
        return await ExportSourceSnapshot.CaptureAsync(path, version, bytes.LongLength, LocalExportWorker.Digest(bytes), ct);
    }

    private static async Task RequireSourceRefusedAsync(string path, ExportSourceVersion expected, CancellationToken ct)
    {
        try
        {
            _ = await ExportSourceSnapshot.CaptureAsync(path, expected.Version, expected.Length, expected.Sha256, ct);
        }
        catch (InvalidOperationException error) when (error.Message == "The source bytes do not match the pinned length and SHA-256 for this version.")
        {
            return;
        }

        throw new InvalidOperationException("The source accepted data that differs from its pinned length or SHA-256.");
    }

    private static HostActivationCheck Check(RoleRequirements requirements) =>
        new(requirements, new HostRegistration(HostExecutionMode.Durable, requirements.Bindings, requirements.SchemaIds,
            requirements.Header.RequiredCapabilities, []), requirements.Header.Role,
            requirements.Header.GraphDigest, HostConfigurationSource.CSharp("OrderExportDefinition.cs", 1));

    private static async Task<ExportResult> WaitForResultAsync(ExportRuntime runtime, WorkflowRunIdentity run, CancellationToken ct)
    {
        while (true)
        {
            var document = await runtime.History.ReadRunAsync(run, ct);
            if (document?.State.Deserialize(ExportJson.Default.ExportState)?.Result is { } result)
            {
                return result;
            }

            await Task.Delay(PollInterval, ct);
        }
    }

    private static void Require([DoesNotReturnIf(false)] bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidOperationException(message);
        }
    }

    private sealed class ExportResultReader(string artifactDigest) : IDurableResultReader
    {
        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            schema is OrderExportDefinition.ResultSchema or OrderExportDefinition.PreviewSchema && readerDigest == artifactDigest &&
            result.Deserialize(ExportJson.Default.ExportResult) is { EffectId: var effect, Source: { } source } &&
            effect != Guid.Empty && source.IsPinned();
    }
}
