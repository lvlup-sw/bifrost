using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;

using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Bifrost.Services.Compilation;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Execution.Continuation;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.PrAssurance;

internal static partial class AssuranceVerification
{
    private const string Repository = "fixture/notes";
    private const string Tenant = "fixture-team";
    private const long Installation = 107;
    private static readonly string Base = new('a', 40);
    private static readonly string FirstHead = new('b', 40);
    private static readonly string CurrentHead = new('c', 40);

    internal static async Task RunAsync(CompiledService compiled, string adminConnection)
    {
        Require(compiled.Digest == "e0e1574ab51e170211d2d0c6cc75502cc7c64b433ef2eb19077b18c6658276f4",
            "Changing host bindings or observability must preserve the published PR Assurance graph digest.");
        var name = $"bifrost_assurance_{Guid.NewGuid():N}";
        var scratch = Path.Combine(Path.GetTempPath(), name);
        await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(adminConnection);
        var admin = adminScope.Connection;
        await using (var create = new NpgsqlCommand($"CREATE DATABASE {PgIdentifier.Quote(name)}", admin))
        {
            await create.ExecuteNonQueryAsync();
        }

        try
        {
            var database = new NpgsqlConnectionStringBuilder(adminConnection) { Database = name, Pooling = false }.ConnectionString;
            await VerifyAsync(compiled, database, scratch);
            await VerifyHttpsIngressAsync(compiled, database);
        }
        finally
        {
            if (Directory.Exists(scratch))
            {
                Directory.Delete(scratch, recursive: true);
            }

            await using var drop = new NpgsqlCommand($"DROP DATABASE {PgIdentifier.Quote(name)} WITH (FORCE)", admin);
            await drop.ExecuteNonQueryAsync();
        }
    }

    private static async Task VerifyAsync(CompiledService compiled, string database, string scratch)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = deadline.Token;
        var controls = new AssuranceControls { PublicationPaused = true };
        var evidence = new PrivateEvidence(scratch);
        var runner = new LocalIsolatedLauncher(scratch);
        var limits = new SupervisorLimits { Budget = "fixture-advisory", CpuSlots = 1, ProviderPermits = 1, SpendLimit = 10, LaunchSpend = 2, WaitSlots = 1, ExternalWait = TimeSpan.FromMinutes(2), HeartbeatLease = TimeSpan.FromMinutes(2), ExecutionTimeout = TimeSpan.FromMinutes(2) };
        var publisher = new AssuranceAuthority(Tenant, Installation, [Repository], [AdvisoryPublisher.Grant]);
        await using var host = await AssuranceHost.StartAsync(database, compiled, AssuranceRole.Coordinator | AssuranceRole.Dispatcher,
            controls, poolCapacity: 1, runner, evidence, limits, migrate: true,
            publication: AdvisoryPublisher.Protection(publisher, Repository), cancellationToken: ct);
        VerifyOntology(host.Services);
        await AssuranceHostParity.VerifyAsync(compiled, database, runner, evidence, limits, ct);
        var supervisor = host.Services.GetRequiredService<AttemptSupervisor>();
        runner.Supervisor = supervisor;
        var ingress = host.Services.GetRequiredService<AssuranceIngress>();
        var submitter = new AssuranceAuthority(Tenant, Installation, [Repository], [AssuranceIngress.Grant]);
        var fork = new AssuranceAuthority(Tenant, Installation, ["fixture/other"], [AssuranceIngress.Grant]);
        var received = DateTimeOffset.UtcNow;
        var firstEvent = new AssuranceEvent(Repository, 42, FirstHead, Base, "review-v1", 1, "note", received.AddMinutes(4), received);
        await UnauthorizedAsync(async () => await ingress.AcceptAsync(fork, firstEvent, ct));
        var first = await ingress.AcceptAsync(submitter, firstEvent, ct);
        var identical = await ingress.AcceptAsync(submitter, firstEvent, ct);
        Require(first.Receipt?.FirstInvocation is not null && first.Receipt == identical.Receipt, "Ingress redelivery created another invocation.");

        var reads = host.StateReader();
        await using var reviewViewer = await ViewerProof.OpenAsync(database, first.Snapshot, ct, AssuranceDefinition.Flow);
        var admissions = host.Services.GetRequiredService<AssuranceAdmissions>();
        var olderClaim = await ClaimAsync(first.Receipt.FirstInvocation.Value, "first admission");
        var ambiguous = await supervisor.AdvanceAsync(olderClaim, ct);
        Require(ambiguous.Disposition == SupervisorDisposition.Waiting && ambiguous.LaunchId.HasValue,
            "Response loss from the worker launch did not preserve its identity.");
        var recovered = await supervisor.AdvanceAsync(olderClaim, ct);
        Require(recovered.Disposition == SupervisorDisposition.Committed && recovered.LaunchId == ambiguous.LaunchId && runner.Starts == 1,
            "Replaying an uncertain launch did not recover one isolated worker.");
        await WaitForAsync(() => EvidenceAsync(reads, first.Snapshot, ct), "first committed evidence", ct);

        await reviewViewer.VerifyReviewAsync(ambiguous.LaunchId.Value, ct);

        var other = new AssuranceAuthority("other-team", Installation, [Repository], [AssuranceIngress.Grant]);
        var blocker = await ingress.AcceptAsync(other, firstEvent with { Pull = 43 }, ct);
        var blockerInvocation = blocker.Receipt?.FirstInvocation ?? throw new InvalidOperationException("The saturation fixture did not dispatch.");
        var blockerClaim = await ClaimAsync(blockerInvocation, "saturation fixture admission");
        var newestEvent = firstEvent with
        {
            Generation = 2,
            Head = CurrentHead,
            Summary = "Describe the reviewed change and relevant tests.\t",
        };
        var newest = await ingress.AcceptAsync(submitter, newestEvent, ct);
        var newestInvocation = newest.Receipt?.FirstInvocation ?? throw new InvalidOperationException("The new generation has no invocation.");
        Require(await reads.IsCurrentAsync(newest.Snapshot, ct),
            "Saturation prevented ingress from recording a newer generation.");
        var redeliveredOlder = await ingress.AcceptAsync(submitter, firstEvent, ct);
        Require(redeliveredOlder.Receipt == first.Receipt && await reads.IsCurrentAsync(newest.Snapshot, ct),
            "Recovering a committed delivery must preserve the newer generation's authority.");
        var conflict = await ingress.AcceptAsync(submitter, firstEvent with { Summary = "different" }, ct);
        Require(conflict.Receipt is null, "A previously committed delivery was reused for a different normalized event.");
        var deferred = await reads.ReadRunAsync(AssuranceDefinition.Run(newest.Snapshot, compiled.Digest), ct);
        Require(deferred is not null && deferred.CurrentInvocation == newestInvocation &&
            AssuranceJson.Read<ReviewState>(deferred.State).Deadline == firstEvent.Deadline &&
            await admissions.TryClaimReviewAsync(ct) is null && await PendingAsync(),
            "A saturated pool did not retain the original deferred intent.");

        controls.AdmissionsPaused = true;
        Require((await supervisor.AdvanceAsync(blockerClaim, ct)).Disposition == SupervisorDisposition.Committed,
            "The blocker did not free the shared worker capacity.");
        Require(await admissions.TryClaimReviewAsync(ct) is null && await PendingAsync(),
            "A paused admission allocated after capacity became available.");
        controls.AdmissionsPaused = false;

        await using var automaticDispatcher = await AssuranceHost.StartAsync(database, compiled, AssuranceRole.Dispatcher,
            controls, 1, runner, evidence, limits, automaticPolling: true, cancellationToken: ct);
        var latestEvidence = await WaitForAsync(() => EvidenceAsync(reads, newest.Snapshot, ct), "latest committed evidence", ct);
        Require(latestEvidence.Location == "sha256:" + latestEvidence.Sha256 && runner.Starts == 3, "The eligible result had no immutable artifact.");

        async Task<bool> PendingAsync()
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(host.DataSource, ct);
            var connection = connectionScope.Connection;
            await using var transaction = await connection.BeginTransactionAsync(ct);
            var visit = await new PostgresAllocator().ObserveVisitAsync(
                transaction, newest.Snapshot.Tenant, newest.Snapshot.Scope, newestInvocation, ct);
            return visit is { WorkId: null } && visit.ActiveGeneration == newest.Snapshot.Generation &&
                visit.VisitGeneration == newest.Snapshot.Generation;
        }

        async Task<SupervisedClaim> ClaimAsync(Guid invocation, string subject)
        {
            var claim = await WaitForAsync(() => admissions.TryClaimReviewAsync(ct), subject, ct);
            Require(claim.Address.InvocationId == invocation, "The fixture claimed a different review.");
            return claim;
        }

        var endpoint = new ControlledGitHub(CurrentHead, Base);
        using var github = new HttpClient(endpoint) { BaseAddress = new Uri("https://fixture.invalid/") };
        var effectJournal = host.Services.GetRequiredService<WorkflowEffectJournal>();
        AdvisoryPublisher NewPublisher() => new(reads, evidence, new AdvisorySlots(host.DataSource), effectJournal,
            new GitHubAdvisories(github, ControlledGitHub.AppId), controls);

        await UnauthorizedAsync(async () => await NewPublisher().PublishAsync(submitter, newest.Snapshot, ct));
        var foreignInstallation = new AssuranceAuthority(Tenant, Installation + 1, [Repository], [AdvisoryPublisher.Grant]);
        await UnauthorizedAsync(async () => await NewPublisher().PublishAsync(foreignInstallation, newest.Snapshot, ct));
        Require(await NewPublisher().PublishAsync(publisher, newest.Snapshot, ct) == PublicationDisposition.Paused &&
            endpoint.Writes == 0 && endpoint.Reads == 0, "Publisher pause did not prevent provider calls.");

        controls.AdmissionsPaused = true;
        controls.PublicationPaused = false;
        Require(await NewPublisher().PublishAsync(publisher, first.Snapshot, ct) == PublicationDisposition.Stale &&
            endpoint.Writes == 0, "A superseded generation could publish an advisory.");
        var exactBase = endpoint.BaseSha;
        endpoint.BaseSha = new string('d', 40);
        Require(await NewPublisher().PublishAsync(publisher, newest.Snapshot, ct) == PublicationDisposition.Stale &&
            endpoint.Writes == 0, "A base change on the same head could publish stale evidence.");
        endpoint.BaseSha = exactBase;

        endpoint.DelayFirstCreate = true;
        Require(await NewPublisher().PublishAsync(publisher, newest.Snapshot, ct) == PublicationDisposition.Reconcile &&
            endpoint.Writes == 1, "An ambiguous check creation did not enter reconciliation.");
        Require(endpoint.Checks.Count == 0 &&
            await NewPublisher().PublishAsync(publisher, newest.Snapshot, ct) == PublicationDisposition.Reconcile &&
            endpoint.Writes == 1, "An empty check lookup allowed an unsafe retry while the original creation was uncertain.");
        endpoint.HeadSha = new string('e', 40);
        endpoint.SettleDelayedCreate();
        Require(await NewPublisher().PublishAsync(publisher, newest.Snapshot, ct) == PublicationDisposition.Stale &&
            endpoint.Writes == 1, "An old head still had publication authority after the delayed creation settled.");
        var originalCheck = endpoint.Checks.Single();
        controls.AdmissionsPaused = false;
        var priorReview = newest.Snapshot;
        var repairs = new AssuranceRepair(host);
        await repairs.StartAsync(priorReview, submitter, "reviewer", ct);
        var parked = await repairs.StatusAsync(priorReview, submitter, ct);
        newest = await ingress.AcceptAsync(submitter, newestEvent with { Generation = 3, Policy = "review-v2" }, ct);
        await WaitForAsync(() => EvidenceAsync(reads, newest.Snapshot, ct), "same-head successor evidence", ct);
        var parkedCursorId = parked.CursorId ?? throw new InvalidOperationException("Parked repair status is missing CursorId.");
        var stale = await repairs.DecideAsync(priorReview, new(Tenant, Installation, [Repository], [RepairFinding.SpendGrant]),
            RepairFinding.SpendGrant, "budget-owner", parkedCursorId, Guid.NewGuid(), true, ct);
        Require(stale.Receipt is null && stale.NextIntent is null && runner.Starts == 4, "A newer review must fence the old spend cursor.");
        endpoint.HeadSha = CurrentHead;
        Require(await NewPublisher().PublishAsync(publisher, newest.Snapshot, ct) == PublicationDisposition.Published &&
            await NewPublisher().PublishAsync(publisher, newest.Snapshot, ct) == PublicationDisposition.Published,
            "The reconstructed publisher did not reconcile and replay the existing authoritative slot.");
        Require(endpoint.Writes == 2 && endpoint.Checks.Single().Id == originalCheck.Id && endpoint.Checks[0].Summary != originalCheck.Summary &&
            endpoint.Checks is [{ Conclusion: "neutral" }] && endpoint.Checks[0].Head == CurrentHead &&
            endpoint.Checks[0].Summary.Contains("Use spaces for readable formatting", StringComparison.Ordinal) &&
            !endpoint.Checks[0].Summary.Contains("sha256:", StringComparison.Ordinal),
            "Exactly one eligible advisory check must expose bounded notes, without a private artifact address.");
        await using (var saved = host.DataSource.CreateCommand(
            "SELECT reviewed_head, reviewed_generation, check_id FROM assurance_private.advisory_slot WHERE slot = $1"))
        {
            PgParamBuilder.For(saved.Parameters).Text(endpoint.Checks[0].Slot);
            await using var read = await saved.ExecuteReaderAsync(ct);
            Require(await read.ReadAsync(ct) && read.GetString(0) == CurrentHead &&
                read.GetInt64(1) == newest.Snapshot.Generation && read.GetInt64(2) == endpoint.Checks[0].Id,
                "The authoritative slot did not retain its reviewed head, generation and check ID.");
        }

        var unique = endpoint.Checks[0];
        var savedPublication = await reads.ReadPublicationAsync(newest.Snapshot, ct)
            ?? throw new InvalidOperationException("Published review snapshot was missing saved publication.");
        var anchor = await effectJournal.ReadPublicationAnchorAsync(savedPublication.Run, ct)
            ?? throw new InvalidOperationException("Published review snapshot was missing publication anchor.");
        var publicationCase = await effectJournal.ReadPublicationCaseAsync(anchor,
            new(anchor.Outcome.Address.InvocationId, unique.Slot), ct);
        Require(publicationCase is { Intent: { } intent, Observation: WorkflowEffectObservation.Applied applied } &&
            applied.Receipt == FormattableString.Invariant($"{unique.Id}:{unique.Slot}:{intent.PayloadDigest}"),
            "The shared journal did not retain the exact authorized check receipt after publisher restart.");
        endpoint.Checks.Add(unique with { Id = unique.Id + 1 });
        Require(await NewPublisher().PublishAsync(publisher, newest.Snapshot, ct) == PublicationDisposition.Reconcile &&
            endpoint.Writes == 2, "Multiple authoritative check matches allowed another write.");
        endpoint.Checks.RemoveAt(1);
        Console.WriteLine($"PR Assurance verified {compiled.Digest}. Generations=3. Launches={runner.Starts}. Advisory checks={endpoint.Checks.Count}. Writes={endpoint.Writes}.");

        await VerifyRepairAsync(host, database, newest.Snapshot, evidence, runner, authorizeSpend: true, authorizePatch: true, ct);
        foreach (var (pull, spend) in new[] { (142, false), (143, true) })
        {
            var review = await ingress.AcceptAsync(submitter, newestEvent with { Pull = pull }, ct);
            await WaitForAsync(() => EvidenceAsync(reads, review.Snapshot, ct), "committed review before repair", ct);
            await VerifyRepairAsync(host, database, review.Snapshot, evidence, runner, authorizeSpend: spend, authorizePatch: false, ct);
        }

        Require(endpoint.Writes == 2, "The repair workflow made an external publication.");
    }

    private static async Task<Bifrost.Contracts.ArtifactRefV1?> EvidenceAsync(AssuranceStateReader reader, ReviewSnapshot review, CancellationToken ct) =>
        (await reader.ReadAsync(review, ct))?.Evidence;

    private static async Task<T> WaitForAsync<T>(Func<Task<T?>> read, string subject, CancellationToken ct)
        where T : class
    {
        while (!ct.IsCancellationRequested)
        {
            if (await read() is { } found)
            {
                return found;
            }

            await Task.Delay(150, ct);
        }

        throw new InvalidOperationException($"No {subject} was observed.");
    }

    private static async Task WaitForAsync(Func<Task<Guid?>> read, string subject, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            if (await read() is not null)
            {
                return;
            }

            await Task.Delay(150, ct);
        }

        throw new InvalidOperationException($"No {subject} was observed.");
    }

    private static async Task UnauthorizedAsync(Func<Task> action)
    {
        try
        {
            await action();
        }
        catch (UnauthorizedAccessException)
        {
            return;
        }

        throw new InvalidOperationException("A caller without the declared repository grant was authorized.");
    }

    private static void Require([DoesNotReturnIf(false)] bool valid, string failure)
    {
        if (!valid)
        {
            throw new InvalidOperationException(failure);
        }
    }

    private sealed class LocalIsolatedLauncher(string evidenceDirectory) : IIsolatedWorkerLauncher
    {
        private readonly Dictionary<Guid, IsolatedWorkerObservation> launches = [];

        internal int Starts { get; private set; }

        internal AttemptSupervisor Supervisor { get; set; } = null!;

        public bool EnforcesLaunchAuthority => true;

        public ValueTask<IsolatedWorkerObservation> LookupAsync(IsolatedWorkerLaunch launch, CancellationToken cancellationToken) =>
            ValueTask.FromResult(this.launches.GetValueOrDefault(launch.LaunchId, new(IsolatedWorkerState.Missing)));

        public async ValueTask<IsolatedWorkerObservation> StartAsync(
            IsolatedWorkerLaunch launch, SupervisedClaim authority, CancellationToken cancellationToken)
        {
            var request = launch.Request;
            if (this.launches.TryGetValue(request.LaunchId, out var existing))
            {
                return existing;
            }

            if (!await this.Supervisor.VerifyLaunchAuthorityAsync(authority, request.LaunchId, cancellationToken))
            {
                return new(IsolatedWorkerState.Unknown);
            }

            this.Starts++;
            var complete = await this.RunWorkerAsync(request, cancellationToken);
            this.launches.Add(request.LaunchId, complete);
            if (this.Starts == 1)
            {
                throw new WorkerLaunchUncertainException("Fixture lost the first runner acknowledgement.");
            }

            return complete;
        }

        private async Task<IsolatedWorkerObservation> RunWorkerAsync(IsolatedWorkerRequest assignment, CancellationToken ct)
        {
            var path = Path.Combine(evidenceDirectory, $"{assignment.LaunchId:N}.assignment.json");
            try
            {
                return await ResolveWriteAllTextAsync(assignment, ct, path, evidenceDirectory);
            }
            finally
            {
                File.Delete(path);
            }

            static async ValueTask<IsolatedWorkerObservation> ResolveWriteAllTextAsync(
                IsolatedWorkerRequest assignment,
                CancellationToken ct,
                string path,
                string evidenceDirectory)
            {
                await File.WriteAllTextAsync(path, JsonSerializer.Serialize(assignment, AssuranceJson.WorkerWire), ct);
                var start = new ProcessStartInfo("dotnet") { UseShellExecute = false, RedirectStandardOutput = true };
                start.ArgumentList.Add(typeof(AssuranceWorker).Assembly.Location);
                start.ArgumentList.Add("--worker");
                start.ArgumentList.Add(path);
                start.Environment.Clear();
                start.Environment["PATH"] = Environment.GetEnvironmentVariable("PATH");
                start.Environment["DOTNET_ROOT"] = Environment.GetEnvironmentVariable("DOTNET_ROOT");
                start.Environment["BIFROST_ASSURANCE_EVIDENCE"] = evidenceDirectory;
                using var child = Process.Start(start) ?? throw new InvalidOperationException("Could not start the Assurance worker.");
                try
                {
                    var stdout = child.StandardOutput.ReadToEndAsync(ct);
                    await child.WaitForExitAsync(ct);
                    var observation = JsonSerializer.Deserialize<IsolatedWorkerObservation>(await stdout, AssuranceJson.WorkerWire);
                    return observation is not null && child.ExitCode == (observation.State == IsolatedWorkerState.Succeeded ? 0 : 1)
                        ? observation : throw new InvalidDataException("The worker returned an invalid observation or exit code.");
                }
                finally
                {
                    if (!child.HasExited)
                    {
                        child.Kill(entireProcessTree: true);
                        await child.WaitForExitAsync(CancellationToken.None);
                    }
                }
            }
        }

        public ValueTask<IsolatedWorkerObservation> StopAsync(
            IsolatedWorkerLaunch launch, IsolatedWorkerStop stop, CancellationToken cancellationToken)
        {
            var launchId = launch.LaunchId;
            var stopped = new IsolatedWorkerObservation(IsolatedWorkerState.Stopped, 0);
            this.launches[launchId] = stopped;
            return ValueTask.FromResult(stopped);
        }
    }

    private sealed class ControlledGitHub(string head, string baseSha) : HttpMessageHandler
    {
        internal const long AppId = 700;

        private FixtureCheck? delayed;

        internal string HeadSha { get; set; } = head;

        internal string BaseSha { get; set; } = baseSha;

        internal int Reads { get; private set; }

        internal int Writes { get; private set; }

        internal bool DelayFirstCreate { get; set; }

        internal List<FixtureCheck> Checks { get; } = [];

        internal void SettleDelayedCreate()
        {
            this.Checks.Add(this.delayed ?? throw new InvalidOperationException("No delayed creation to settle."));
            this.delayed = null;
        }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var uri = request.RequestUri ?? throw new InvalidOperationException("Assurance HTTP request requires a RequestUri.");
            var path = uri.AbsolutePath;
            if (request.Method == HttpMethod.Get)
            {
                this.Reads++;
                if (path.EndsWith("/pulls/42", StringComparison.Ordinal))
                {
                    return Response(new { head = new { sha = this.HeadSha }, @base = new { sha = this.BaseSha } });
                }

                Require(path.Contains("/commits/", StringComparison.Ordinal) && uri.Query.Contains("&filter=all", StringComparison.Ordinal),
                    "The publisher lookup omitted the complete check list.");
                return Response(new
                {
                    check_runs = this.Checks.Where(check => path.Contains(check.Head, StringComparison.Ordinal)).Select(check => new
                    {
                        id = check.Id,
                        external_id = check.Slot,
                        head_sha = check.Head,
                        app = new { id = AppId },
                        status = "completed",
                        conclusion = check.Conclusion,
                        output = new { summary = check.Summary },
                    }),
                });
            }

            this.Writes++;
            var content = request.Content ?? throw new InvalidOperationException("Assurance write HTTP request requires Content.");
            var body = await content.ReadFromJsonAsync<JsonElement>(cancellationToken: cancellationToken);
            if (request.Method == HttpMethod.Patch)
            {
                var prior = this.Checks.Single();
                Require(path == $"/repos/fixture/notes/check-runs/{prior.Id}" && body.GetProperty("external_id").GetString() == prior.Slot,
                    "The replacement generation must update the original authoritative check.");
                this.Checks[0] = prior with { Summary = body.GetProperty("output").GetProperty("summary").GetString()! };
                return Response(new { id = prior.Id });
            }

            Require(path == "/repos/fixture/notes/check-runs" && request.Method == HttpMethod.Post,
                "The fixture expected exactly one advisory creation for the correct repository.");
            var check = new FixtureCheck(900, body.GetProperty("external_id").GetString()!, body.GetProperty("head_sha").GetString()!,
                body.GetProperty("conclusion").GetString()!, body.GetProperty("output").GetProperty("summary").GetString()!);
            if (this.DelayFirstCreate)
            {
                this.DelayFirstCreate = false;
                this.delayed = check;
                throw new HttpRequestException("Fixture lost the response while the first creation was still pending.");
            }

            this.Checks.Add(check);
            return Response(new { id = check.Id });
        }

        private static HttpResponseMessage Response<T>(T value) => new(HttpStatusCode.OK) { Content = JsonContent.Create(value) };
    }

    private sealed record FixtureCheck(long Id, string Slot, string Head, string Conclusion, string Summary);
}
