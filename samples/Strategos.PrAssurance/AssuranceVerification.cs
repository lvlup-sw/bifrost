using System.Net;
using System.Net.Http.Json;
using System.Text.Json;

using Strategos.Durable.Allocation;
using Strategos.Services.Compilation;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Durable.Workflow;
using Strategos.Execution.Continuation;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Strategos.PrAssurance;

internal static class AssuranceVerification
{
    private const string Repository = "fixture/notes";
    private const string Tenant = "fixture-team";
    private const long Installation = 107;
    private static readonly string Base = new('a', 40);
    private static readonly string FirstHead = new('b', 40);
    private static readonly string CurrentHead = new('c', 40);

    internal static async Task RunAsync(CompiledService compiled, string adminConnection)
    {
        var name = $"strategos_assurance_{Guid.NewGuid():N}";
        var scratch = Path.Combine(Path.GetTempPath(), name);
        await using var admin = new NpgsqlConnection(adminConnection);
        await admin.OpenAsync().ConfigureAwait(false);
        await using (var create = new NpgsqlCommand($"CREATE DATABASE {name}", admin))
        {
            await create.ExecuteNonQueryAsync().ConfigureAwait(false);
        }

        try
        {
            var database = new NpgsqlConnectionStringBuilder(adminConnection) { Database = name, Pooling = false }.ConnectionString;
            await VerifyAsync(compiled, database, scratch).ConfigureAwait(false);
        }
        finally
        {
            if (Directory.Exists(scratch))
            {
                Directory.Delete(scratch, recursive: true);
            }

            await using var drop = new NpgsqlCommand($"DROP DATABASE {name} WITH (FORCE)", admin);
            await drop.ExecuteNonQueryAsync().ConfigureAwait(false);
        }
    }

    private static async Task VerifyAsync(CompiledService compiled, string database, string scratch)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = deadline.Token;
        var controls = new AssuranceControls { PublicationPaused = true };
        var evidence = new PrivateEvidence(scratch);
        var runner = new LocalIsolatedLauncher(new AssuranceWorker(evidence));
        var limits = new SupervisorLimits("fixture-advisory", 1, 1, 10, 2, 1,
            TimeSpan.FromMinutes(2), TimeSpan.FromMinutes(2), TimeSpan.FromMinutes(2));
        await using var host = await AssuranceHost.StartAsync(database, compiled, AssuranceRole.Coordinator | AssuranceRole.Dispatcher,
            controls, poolCapacity: 1, runner, evidence, limits, migrate: true, cancellationToken: ct).ConfigureAwait(false);
        var supervisor = host.Services.GetRequiredService<AttemptSupervisor>();
        runner.Supervisor = supervisor;
        var ingress = new AssuranceIngress(host.Services.GetRequiredService<DurableCoordinator>(), compiled.Digest);
        var submitter = new AssuranceAuthority(Tenant, Installation, [Repository], [AssuranceIngress.Grant]);
        var publisher = new AssuranceAuthority(Tenant, Installation, [Repository], [AdvisoryPublisher.Grant]);
        var fork = new AssuranceAuthority(Tenant, Installation, ["fixture/other"], [AssuranceIngress.Grant]);
        var received = DateTimeOffset.UtcNow;
        var firstEvent = new AssuranceEvent(Repository, 42, FirstHead, Base, "review-v1", 1, "note", received.AddMinutes(4), received);
        await UnauthorizedAsync(async () => await ingress.AcceptAsync(fork, firstEvent, ct).ConfigureAwait(false)).ConfigureAwait(false);
        var first = await ingress.AcceptAsync(submitter, firstEvent, ct).ConfigureAwait(false);
        var identical = await ingress.AcceptAsync(submitter, firstEvent, ct).ConfigureAwait(false);
        Require(first.Intent is not null && first.Intent.InvocationId == identical.Intent?.InvocationId, "Ingress redelivery created another invocation.");

        var reads = host.StateReader();
        var olderClaim = await ClaimAsync(first.Intent!, "first admission").ConfigureAwait(false);
        var ambiguous = await supervisor.AdvanceAsync(olderClaim, ct).ConfigureAwait(false);
        Require(ambiguous.Disposition == SupervisorDisposition.Waiting && ambiguous.LaunchId.HasValue,
            "Response loss from the worker launch did not preserve its identity.");
        var recovered = await supervisor.AdvanceAsync(olderClaim, ct).ConfigureAwait(false);
        Require(recovered.Disposition == SupervisorDisposition.Committed && recovered.LaunchId == ambiguous.LaunchId && runner.Starts == 1,
            "Replaying an uncertain launch did not recover one isolated worker.");
        await WaitForAsync(() => EvidenceAsync(reads, first.Snapshot, ct), "first committed evidence", ct).ConfigureAwait(false);

        var other = new AssuranceAuthority("other-team", Installation, [Repository], [AssuranceIngress.Grant]);
        var blocker = await ingress.AcceptAsync(other, firstEvent with { Pull = 43 }, ct).ConfigureAwait(false);
        var blockerClaim = await ClaimAsync(blocker.Intent!, "saturation fixture admission").ConfigureAwait(false);
        var newestEvent = firstEvent with
        {
            Generation = 2,
            Head = CurrentHead,
            Summary = "Describe the reviewed change and relevant tests.\t",
        };
        var newest = await ingress.AcceptAsync(submitter, newestEvent, ct).ConfigureAwait(false);
        Require(newest.Intent is not null && await reads.IsCurrentAsync(newest.Snapshot, ct).ConfigureAwait(false),
            "Saturation prevented ingress from recording a newer generation.");
        var deferred = await WaitForAsync(async () =>
        {
            var visit = await reads.ReadVisitAsync(newest.Intent!.InvocationId, ct).ConfigureAwait(false);
            return visit is { WakeToken: not null, Visit.WorkId: null } ? visit : null;
        }, "durable deferral under saturation", ct).ConfigureAwait(false);
        Require(deferred.Visit.Intent.InvocationId == newest.Intent!.InvocationId && deferred.Visit.Intent.AdmissionDeadline == firstEvent.Deadline,
            "A saturated pool did not retain the original deferred intent.");

        controls.AdmissionsPaused = true;
        var wake = new DurableAdmissionMessage(newest.Intent.Address, deferred.WakeAt, deferred.WakeToken);
        var held = await host.Services.GetRequiredService<AssuranceAdmissions>().DeliverAsync(wake, null, ct).ConfigureAwait(false);
        Require(held.Status == AdmissionStatus.Full, "The independent admission pause did not hold the visit.");
        Require((await supervisor.AdvanceAsync(blockerClaim, ct).ConfigureAwait(false)).Disposition == SupervisorDisposition.Committed,
            "The blocker did not free the shared worker capacity.");
        Require((await reads.ReadVisitAsync(newest.Intent.InvocationId, ct).ConfigureAwait(false))!.Visit.WorkId is null,
            "A paused admission allocated after capacity became available.");
        controls.AdmissionsPaused = false;

        Bifrost.Contracts.ArtifactRefV1 latestEvidence;
        using (var stopPolling = CancellationTokenSource.CreateLinkedTokenSource(ct))
        {
            var polling = host.PollAsync(stopPolling.Token);
            try
            {
                var read = WaitForAsync(() => EvidenceAsync(reads, newest.Snapshot, ct), "latest committed evidence", ct);
                if (await Task.WhenAny(read, polling).ConfigureAwait(false) == polling)
                {
                    await polling.ConfigureAwait(false);
                    throw new InvalidOperationException("The dispatcher stopped before the admitted review completed.");
                }

                latestEvidence = await read.ConfigureAwait(false);
            }
            finally
            {
                await stopPolling.CancelAsync().ConfigureAwait(false);
                try
                {
                    await polling.ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (stopPolling.IsCancellationRequested)
                {
                }
            }
        }

        Require(latestEvidence.Location == "sha256:" + latestEvidence.Sha256 && runner.Starts == 3, "The eligible result had no immutable artifact.");

        async Task<SupervisedClaim> ClaimAsync(DispatchIntent intent, string subject)
        {
            await WaitForAsync(() => ReadWorkAsync(reads, intent.InvocationId, ct), subject, ct).ConfigureAwait(false);
            var work = (await ReadWorkAsync(reads, intent.InvocationId, ct).ConfigureAwait(false))!.Value;
            return await supervisor.ClaimAsync(intent.Address, work, ct).ConfigureAwait(false) ??
                throw new InvalidOperationException("The fixture expected to own the linked allocation.");
        }

        var endpoint = new ControlledGitHub(CurrentHead, Base);
        using var github = new HttpClient(endpoint) { BaseAddress = new Uri("https://fixture.invalid/") };
        AdvisoryPublisher NewPublisher() => new(reads, evidence, new AdvisorySlots(host.DataSource), new GitHubAdvisories(github, ControlledGitHub.AppId), controls);

        await UnauthorizedAsync(async () => await NewPublisher().PublishAsync(submitter, newest.Snapshot, ct).ConfigureAwait(false)).ConfigureAwait(false);
        var foreignInstallation = new AssuranceAuthority(Tenant, Installation + 1, [Repository], [AdvisoryPublisher.Grant]);
        await UnauthorizedAsync(async () => await NewPublisher().PublishAsync(foreignInstallation, newest.Snapshot, ct).ConfigureAwait(false)).ConfigureAwait(false);
        Require(await NewPublisher().PublishAsync(publisher, newest.Snapshot, ct).ConfigureAwait(false) == PublicationDisposition.Paused &&
            endpoint.Writes == 0 && endpoint.Reads == 0, "Publisher pause did not prevent provider calls.");

        controls.AdmissionsPaused = true;
        controls.PublicationPaused = false;
        Require(await NewPublisher().PublishAsync(publisher, first.Snapshot, ct).ConfigureAwait(false) == PublicationDisposition.Stale &&
            endpoint.Writes == 0, "A superseded generation could publish an advisory.");
        var exactBase = endpoint.BaseSha;
        endpoint.BaseSha = new string('d', 40);
        Require(await NewPublisher().PublishAsync(publisher, newest.Snapshot, ct).ConfigureAwait(false) == PublicationDisposition.Stale &&
            endpoint.Writes == 0, "A base change on the same head could publish stale evidence.");
        endpoint.BaseSha = exactBase;

        endpoint.LoseFirstCreateResponse = true;
        Require(await NewPublisher().PublishAsync(publisher, newest.Snapshot, ct).ConfigureAwait(false) == PublicationDisposition.Reconcile &&
            endpoint.Writes == 1, "An ambiguous check creation did not enter reconciliation.");
        Require(await NewPublisher().PublishAsync(publisher, newest.Snapshot, ct).ConfigureAwait(false) == PublicationDisposition.Published &&
            await NewPublisher().PublishAsync(publisher, newest.Snapshot, ct).ConfigureAwait(false) == PublicationDisposition.Published,
            "The reconstructed publisher did not reconcile and replay the existing authoritative slot.");
        Require(endpoint.Writes == 1 && endpoint.Checks is [{ Conclusion: "neutral" }] && endpoint.Checks[0].Head == CurrentHead &&
            endpoint.Checks[0].Summary.Contains("Use spaces for readable formatting", StringComparison.Ordinal) &&
            !endpoint.Checks[0].Summary.Contains("sha256:", StringComparison.Ordinal),
            "Exactly one eligible advisory check must expose bounded notes, without a private artifact address.");
        Console.WriteLine($"PR Assurance verified {compiled.Digest}. Generations=2. Launches={runner.Starts}. Advisory checks={endpoint.Checks.Count}. Writes={endpoint.Writes}.");
    }

    private static async Task<Guid?> ReadWorkAsync(AssuranceStateReader reader, Guid invocation, CancellationToken ct) =>
        (await reader.ReadVisitAsync(invocation, ct).ConfigureAwait(false))?.Visit.WorkId;

    private static async Task<Bifrost.Contracts.ArtifactRefV1?> EvidenceAsync(AssuranceStateReader reader, ReviewSnapshot review, CancellationToken ct) =>
        (await reader.ReadAsync(review, ct).ConfigureAwait(false))?.Evidence;

    private static async Task<T> WaitForAsync<T>(Func<Task<T?>> read, string subject, CancellationToken ct)
        where T : class
    {
        while (!ct.IsCancellationRequested)
        {
            if (await read().ConfigureAwait(false) is { } found)
            {
                return found;
            }

            await Task.Delay(150, ct).ConfigureAwait(false);
        }

        throw new InvalidOperationException($"No {subject} was observed.");
    }

    private static async Task WaitForAsync(Func<Task<Guid?>> read, string subject, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            if (await read().ConfigureAwait(false) is not null)
            {
                return;
            }

            await Task.Delay(150, ct).ConfigureAwait(false);
        }

        throw new InvalidOperationException($"No {subject} was observed.");
    }

    private static async Task UnauthorizedAsync(Func<Task> action)
    {
        try
        {
            await action().ConfigureAwait(false);
        }
        catch (UnauthorizedAccessException)
        {
            return;
        }

        throw new InvalidOperationException("A caller without the declared repository grant was authorized.");
    }

    private static void Require(bool valid, string failure)
    {
        if (!valid)
        {
            throw new InvalidOperationException(failure);
        }
    }

    private sealed class LocalIsolatedLauncher(AssuranceWorker worker) : IIsolatedWorkerLauncher
    {
        private readonly Dictionary<Guid, IsolatedWorkerObservation> launches = [];

        internal int Starts { get; private set; }

        internal AttemptSupervisor Supervisor { get; set; } = null!;

        public bool EnforcesLaunchAuthority => true;

        public ValueTask<IsolatedWorkerObservation> LookupAsync(Guid launchId, CancellationToken cancellationToken) =>
            ValueTask.FromResult(this.launches.GetValueOrDefault(launchId, new(IsolatedWorkerState.Missing)));

        public async ValueTask<IsolatedWorkerObservation> StartAsync(
            IsolatedWorkerRequest request, SupervisedClaim authority, CancellationToken cancellationToken)
        {
            if (this.launches.TryGetValue(request.LaunchId, out var existing))
            {
                return existing;
            }

            if (!await this.Supervisor.VerifyLaunchAuthorityAsync(authority, request.LaunchId, cancellationToken).ConfigureAwait(false))
            {
                return new(IsolatedWorkerState.Unknown);
            }

            this.Starts++;
            var complete = await worker.RunAsync(request, cancellationToken).ConfigureAwait(false);
            this.launches.Add(request.LaunchId, complete);
            if (this.Starts == 1)
            {
                throw new WorkerLaunchUncertainException("Fixture lost the first runner acknowledgement.");
            }

            return complete;
        }

        public ValueTask<IsolatedWorkerObservation> StopAsync(
            Guid launchId, SupervisedClaim authority, CancellationToken cancellationToken) => this.StopRetiredAsync(launchId, cancellationToken);

        public ValueTask<IsolatedWorkerObservation> StopRetiredAsync(Guid launchId, CancellationToken cancellationToken)
        {
            var stopped = new IsolatedWorkerObservation(IsolatedWorkerState.Stopped, 0);
            this.launches[launchId] = stopped;
            return ValueTask.FromResult(stopped);
        }
    }

    private sealed class ControlledGitHub(string head, string baseSha) : HttpMessageHandler
    {
        internal const long AppId = 700;

        internal string BaseSha { get; set; } = baseSha;

        internal int Reads { get; private set; }

        internal int Writes { get; private set; }

        internal bool LoseFirstCreateResponse { get; set; }

        internal List<FixtureCheck> Checks { get; } = [];

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var path = request.RequestUri!.AbsolutePath;
            if (request.Method == HttpMethod.Get)
            {
                this.Reads++;
                if (path.EndsWith("/pulls/42", StringComparison.Ordinal))
                {
                    return Response(new { head = new { sha = head }, @base = new { sha = this.BaseSha } });
                }

                Require(path.Contains("/commits/", StringComparison.Ordinal) && request.RequestUri.Query.Contains("&filter=all", StringComparison.Ordinal),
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
            var body = await request.Content!.ReadFromJsonAsync<JsonElement>(cancellationToken: cancellationToken).ConfigureAwait(false);
            Require(path == "/repos/fixture/notes/check-runs" && request.Method == HttpMethod.Post,
                "The fixture expected exactly one advisory creation for the correct repository.");
            this.Checks.Add(new(900, body.GetProperty("external_id").GetString()!, body.GetProperty("head_sha").GetString()!,
                body.GetProperty("conclusion").GetString()!, body.GetProperty("output").GetProperty("summary").GetString()!));
            if (this.LoseFirstCreateResponse)
            {
                this.LoseFirstCreateResponse = false;
                throw new HttpRequestException("Fixture lost the response after creating the advisory.");
            }

            return Response(new { id = 900 });
        }

        private static HttpResponseMessage Response<T>(T value) => new(HttpStatusCode.OK) { Content = JsonContent.Create(value) };
    }

    private sealed record FixtureCheck(long Id, string Slot, string Head, string Conclusion, string Summary);
}
