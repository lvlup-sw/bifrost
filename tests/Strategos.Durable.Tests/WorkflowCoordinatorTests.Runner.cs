using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text.Encodings.Web;

using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

using Npgsql;

using Strategos.Durable.Workflow.Recovery;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Durable.Workflow.Supervisor.Runner;
using Strategos.Execution;
using Strategos.WorkerRunner.Hosting;

namespace Strategos.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task TrustedRunnerHttpPersistsTheLaunchAndTombstonesAcrossLostResponses()
    {
        const string controlPolicy = "runner-control";
        var capture = new SupervisorRunner { CaptureOnly = true };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: capture, supervisedLimits: NewSupervisorLimits());
        capture.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var run = fixture.NewRun();
        var principal = new RemoteJobPrincipal(run.Tenant, "authorized-worker-actor");
        var intent = (await fixture.Coordinator.StartAuthenticatedAsync(principal, run, Json(2),
            Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var work = await fixture.WaitForAsync("runner authenticated admission",
            async () => (await fixture.ReadVisitAsync(intent.InvocationId))?.Visit.WorkId);
        var claim = (await fixture.Supervisor.ClaimAsync(intent.Address, work))!;
        await fixture.Supervisor.AdvanceAsync(claim);
        var request = capture.CapturedRequest!;
        await Assert.That(request.IngressActor).IsEqualTo(principal.ActorId);
        await using var runnerStore = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("STRATEGOS_ALLOCATION_TEST_CONN")!);
        await TrustedWorkerRunner.MigrateAsync(runnerStore);
        var backend = new RunnerIsolationBackend(runnerStore);
        var first = fixture.NewTrustedRunner(runnerStore, new RunnerDeployments(), backend);
        var second = fixture.NewTrustedRunner(runnerStore, new RunnerDeployments(), backend);

        using var key = RSA.Create(2048);
        var certificateRequest = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var names = new SubjectAlternativeNameBuilder();
        names.AddIpAddress(IPAddress.Loopback);
        certificateRequest.CertificateExtensions.Add(names.Build());
        using var certificate = certificateRequest.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-1), DateTimeOffset.UtcNow.AddMinutes(10));

        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0, listener => listener.UseHttps(certificate)));
        builder.Services.AddAuthentication(controlPolicy)
            .AddScheme<AuthenticationSchemeOptions, RunnerAuthentication>(controlPolicy, _ => { });
        builder.Services.AddAuthorization(options => options.AddPolicy(controlPolicy, policy => policy.RequireClaim("role", controlPolicy)));
        builder.Services.AddSingleton(first);
        await using var host = builder.Build();
        host.UseAuthentication();
        host.UseAuthorization();
        host.MapStrategosTrustedWorkerRunner(controlPolicy);
        await host.StartAsync();

        var certificateDigest = certificate.GetCertHashString(HashAlgorithmName.SHA256);
        using var transport = new HttpClientHandler
        {
            ServerCertificateCustomValidationCallback = (_, presented, _, _) =>
                presented?.GetCertHashString(HashAlgorithmName.SHA256) == certificateDigest,
        };
        using var http = new HttpClient(transport) { BaseAddress = new Uri(host.Urls.Single().TrimEnd('/') + "/") };

        using var unauthenticated = await http.GetAsync($"launches/{request.LaunchId:N}");
        await Assert.That(unauthenticated.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", controlPolicy);
        var client = new HttpIsolatedWorkerLauncher(http, enforcesLaunchAuthority: true);
        await Assert.That((await client.LookupAsync(request.LaunchId, CancellationToken.None)).State)
            .IsEqualTo(IsolatedWorkerState.Missing);
        await Assert.That((await client.StartAsync(request with { Input = Json(999) }, claim, CancellationToken.None)).State)
            .IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That((await client.StartAsync(request with { IngressActor = "substituted-worker-actor" }, claim, CancellationToken.None)).State)
            .IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That(backend.Actions).IsEqualTo(0);
        using var mismatchedPath = await http.PutAsJsonAsync($"launches/{Guid.NewGuid():N}", new WorkerLaunchCommand(request, claim),
            SupervisorWireContext.Default.WorkerLaunchCommand);
        await Assert.That(mismatchedPath.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);

        var concurrent = await Task.WhenAll(
            client.StartAsync(request, claim, CancellationToken.None).AsTask(),
            second.StartAsync(request, claim, CancellationToken.None).AsTask());
        await Assert.That(concurrent.Any(result => result.State == IsolatedWorkerState.Running)).IsTrue();
        await Assert.That(backend.Creates).IsEqualTo(1);
        await Assert.That(backend.ReservationSeen).IsTrue();
        await Assert.That(backend.WorkerIdentity).IsEqualTo("fixture-isolated-worker");
        await Assert.That((await client.LookupAsync(request.LaunchId, CancellationToken.None)).State)
            .IsEqualTo(IsolatedWorkerState.Running);

        await fixture.ExpireLeaseAsync(claim);
        var takeover = (await fixture.Supervisor.ClaimAsync(claim.Address, claim.WorkId))!;
        await Assert.That((await client.StopAsync(request.LaunchId, claim, CancellationToken.None)).State)
            .IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That(backend.Stops).IsEqualTo(0);
        await Assert.That((await client.StopAsync(request.LaunchId, takeover, CancellationToken.None)).State)
            .IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That((await second.StartAsync(request, takeover, CancellationToken.None)).State)
            .IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That(backend.Creates).IsEqualTo(1);
        await Assert.That((await second.StopAsync(request.LaunchId, takeover, CancellationToken.None)).State)
            .IsEqualTo(IsolatedWorkerState.Stopped);
        await Assert.That((await client.LookupAsync(request.LaunchId, CancellationToken.None)).State)
            .IsEqualTo(IsolatedWorkerState.Stopped);
        await Assert.That(backend.Stops).IsEqualTo(1);
    }

    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    [NotInParallel]
    public async Task ProtectedRunnerCommitsAcceptanceOnlyInItsIndependentLedger()
    {
        await using var workload = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("STRATEGOS_ALLOCATION_TEST_CONN")!);
        await using var control = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("STRATEGOS_RECOVERY_CONTROL_TEST_CONN")!);
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new EffectRevocationAuthority());
        var epoch = await gate.InitializeAsync($"native-runner-{Guid.NewGuid():N}");
        var recovery = new RecoveryRuntimeSession(gate, epoch);
        var artifactAuthority = new SupervisorArtifactAuthority(keyAvailable: true);
        var artifactCatalog = new PostgresRecoveryCatalog(control, new(artifactAuthority));
        await using var systemQuery = workload.CreateCommand("SELECT (pg_control_system()).system_identifier::text");
        var systemId = (string)(await systemQuery.ExecuteScalarAsync())!;
        await artifactCatalog.InitializeAsync(new RecoveryPosition(systemId, 1, "0/0"));
        var capture = new SupervisorRunner { CaptureOnly = true, ExpectedRecoveryEpoch = epoch };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: capture, supervisedLimits: NewSupervisorLimits(),
            recovery: recovery, recoveryCatalog: artifactCatalog, recoveryArtifacts: artifactAuthority);
        capture.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        await fixture.Supervisor.AdvanceAsync(claim);
        var request = capture.CapturedRequest!;
        var backend = new RunnerIsolationBackend(control, epoch, loseResponses: false);
        var deployments = new RunnerDeployments();
        var sameCluster = fixture.NewTrustedRunner(workload, deployments, backend, recovery);
        await Assert.ThrowsAsync<RecoveryGateException>(() => sameCluster.VerifyStorageAsync());
        await TrustedWorkerRunner.MigrateAsync(control);
        await using var clock = control.CreateCommand("SELECT clock_timestamp()");
        var restore = new DateTimeOffset((DateTime)(await clock.ExecuteScalarAsync())!);
        var runner = fixture.NewTrustedRunner(control, deployments, backend, recovery);
        var accepted = await runner.StartAsync(request, claim, CancellationToken.None);
        await Assert.That(accepted.State).IsEqualTo(IsolatedWorkerState.Running);
        await Assert.That(accepted.RecoveryEpoch).IsEqualTo(epoch);
        await Assert.That(backend.ReservationSeen).IsTrue();

        var unauthorizedBackend = new RunnerIsolationBackend(control, loseResponses: false);
        var unauthorizedRunner = fixture.NewTrustedRunner(control, deployments, unauthorizedBackend);
        var refusedStop = await unauthorizedRunner.StopAsync(request.LaunchId, claim, CancellationToken.None);
        await Assert.That(refusedStop.State).IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That(unauthorizedBackend.Stops).IsEqualTo(0);

        await using var permit = control.CreateCommand("""
            SELECT count(*) FROM strategos_recovery_control.permit
            WHERE installation = $1 AND epoch = $2 AND tenant = $3 AND scope = $4
                AND operation_id = $5 AND mutation = 3 AND disposition = 1
            """);
        permit.Parameters.AddWithValue(epoch.Installation);
        permit.Parameters.AddWithValue(epoch.Value);
        permit.Parameters.AddWithValue(claim.Address.Tenant);
        permit.Parameters.AddWithValue(claim.Address.Scope);
        permit.Parameters.AddWithValue(request.LaunchId);
        await Assert.That(await permit.ExecuteScalarAsync()).IsEqualTo(1L);

        var scope = new RecoveryScope(claim.Address.Tenant, claim.Address.Scope);
        await gate.PauseClaimsAsync(epoch);
        const string point = "provider-acceptance-point";
        var replacement = await gate.FenceAsync(new(epoch, "effect-revoked", point, restore));
        await Assert.That(await fixture.RemoveSupervisorLaunchAsync(request.LaunchId)).IsTrue();

        var acceptedLaunch = (await gate.ReadScopeRewindPermitsAsync(replacement, scope))
            .Single(value => value.Acknowledged && value.Mutation == RecoveryMutation.WorkerLaunch);
        await Assert.That(acceptedLaunch.OperationId).IsEqualTo(request.LaunchId);

        var through = new DateTimeOffset((DateTime)(await clock.ExecuteScalarAsync())!);
        var omitted = await gate.ReconcileScopeAsync(replacement, scope, new EffectReconciliationAuthority(new(
            replacement, scope, "omitted-provider", point, restore, through, [],
            [new("ingress", restore, through, true), new("workload", restore, through, true)], [], [])));
        await Assert.That(omitted.Cleared).IsFalse();
        await Assert.That(omitted.Reasons).Contains("An independently recorded worker launch permit has no exact provider proof.");
    }

    private sealed class RunnerDeployments : IWorkerIsolationDeployments
    {
        public WorkerIsolationDeployment Resolve(IsolatedWorkerRequest request) =>
            new(request.Executable.ArtifactDigest, $"fixture.invalid/review@sha256:{Digest("container")}", "fixture-isolated-worker");
    }

    private sealed class RunnerIsolationBackend(NpgsqlDataSource database, RecoveryEpoch? expectedEpoch = null, bool loseResponses = true)
        : IWorkerIsolationBackend
    {
        private readonly ConcurrentDictionary<Guid, IsolatedWorkerObservation> observations = new();

        public bool EnforcesRecoveryEpoch => expectedEpoch is not null;

        public int Creates { get; private set; }

        public int Stops { get; private set; }

        public int Actions => this.Creates + this.Stops;

        public bool ReservationSeen { get; private set; }

        public string? WorkerIdentity { get; private set; }

        public ValueTask<IsolatedWorkerObservation> LookupAsync(Guid launchId, CancellationToken cancellationToken) =>
            ValueTask.FromResult(this.observations.GetValueOrDefault(launchId, new(IsolatedWorkerState.Missing)));

        public async ValueTask<IsolatedWorkerObservation> StartAsync(WorkerIsolationLaunch launch,
            Func<CancellationToken, ValueTask<bool>> authorizeAcceptance, CancellationToken cancellationToken)
        {
            await using var count = database.CreateCommand("SELECT count(*) FROM strategos_worker_runner.launch WHERE launch_id = $1");
            count.Parameters.AddWithValue(launch.Request.LaunchId);
            this.ReservationSeen = await count.ExecuteScalarAsync(cancellationToken) is 1L;
            if (launch.Request.RecoveryEpoch != expectedEpoch || !await authorizeAcceptance(cancellationToken))
            {
                return new(IsolatedWorkerState.Unknown);
            }

            this.WorkerIdentity = launch.Deployment.WorkerIdentity;
            if (this.observations.TryAdd(launch.Request.LaunchId,
                    new IsolatedWorkerObservation(IsolatedWorkerState.Running) { RecoveryEpoch = expectedEpoch }))
            {
                this.Creates++;
                if (loseResponses)
                {
                    return new(IsolatedWorkerState.Unknown);
                }
            }

            return this.observations[launch.Request.LaunchId];
        }

        public async ValueTask<IsolatedWorkerObservation> StopAsync(Guid launchId, RecoveryEpoch? epoch,
            Func<CancellationToken, ValueTask<bool>> authorizeAcceptance, CancellationToken cancellationToken)
        {
            if (epoch != expectedEpoch || !await authorizeAcceptance(cancellationToken))
            {
                return new(IsolatedWorkerState.Unknown);
            }

            if (this.observations.TryGetValue(launchId, out var prior) && prior.State == IsolatedWorkerState.Stopped)
            {
                return prior;
            }

            this.Stops++;
            var stopped = new IsolatedWorkerObservation(IsolatedWorkerState.Stopped, ActualSpend: 1) { RecoveryEpoch = expectedEpoch };
            this.observations[launchId] = stopped;
            return loseResponses ? new(IsolatedWorkerState.Unknown) : stopped;
        }
    }

    private sealed class RunnerAuthentication(
        IOptionsMonitor<AuthenticationSchemeOptions> options, ILoggerFactory logger, UrlEncoder encoder)
        : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            if (this.Request.Headers.Authorization.ToString() != "Bearer runner-control")
            {
                return Task.FromResult(AuthenticateResult.NoResult());
            }

            var principal = new ClaimsPrincipal(new ClaimsIdentity([new Claim("role", "runner-control")], this.Scheme.Name));
            return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(principal, this.Scheme.Name)));
        }
    }
}
