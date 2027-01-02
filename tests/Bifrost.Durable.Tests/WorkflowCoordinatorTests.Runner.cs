using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text.Encodings.Web;
using System.Text.Json;

using Bifrost.Postgres;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

using Npgsql;

using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using Bifrost.Execution;
using Bifrost.WorkerRunner.Hosting;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [NotInParallel]
    [ManagedRecoveryFixture.TwoClustersRequired]
    public async Task AcceptedStartDeferralWithoutAProviderIdentityRecordsAKnownRefusal()
    {
        var primary = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(primary);
        var installation = $"deferred-runner-{Guid.NewGuid():N}";
        var gate = ManagedRecoveryFixture.Gate(workload, installation, ManagedRecoveryFixture.HighWaterDirectory());
        var recovery = new RecoveryRuntimeSession(gate, new RecoveryEpoch(installation, 1));
        var ledgerConnection = await ManagedRecoveryFixture.CreateDatabaseAsync(ManagedRecoveryFixture.Standby);
        try
        {
            var capture = new SupervisorRunner { CaptureOnly = true, ExpectedRecoveryEpoch = new RecoveryEpoch(installation, 1) };
            await using var fixture = await Fixture.StartAsync(supervisedRunner: capture, supervisedLimits: NewSupervisorLimits(),
                recovery: recovery);
            var epoch = await gate.StartAsync();
            capture.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
            var claim = await StartSupervisedAsync(fixture);
            await fixture.Supervisor.AdvanceAsync(claim);
            var request = capture.CapturedRequest ?? throw new InvalidOperationException("Expected non-null value.");

            await using var ledger = BifrostNpgsqlDataSourceDefaults.CreatePooled(ledgerConnection);
            await TrustedWorkerRunner.MigrateAsync(ledger);
            var permits = new RecordingRecoveryGate(gate);
            var backend = new RunnerIsolationBackend(ledger, epoch, loseResponses: false)
            {
                AcceptedAnswer = _ => IsolatedWorkerObservation.Deferred(DateTimeOffset.UtcNow.AddMinutes(2), "container quota") with
                {
                    RecoveryEpoch = epoch,
                },
            };
            var runner = fixture.NewTrustedRunner(ledger, new RunnerDeployments(), backend, new RecoveryRuntimeSession(permits, epoch));

            var deferred = await runner.StartAsync(request, claim, CancellationToken.None);

            await Assert.That(deferred.State).IsEqualTo(IsolatedWorkerState.Deferred);
            await Assert.That(permits.Entered).IsEqualTo(1);
            await Assert.That(permits.NoMutation).IsEqualTo(1);
            await Assert.That(permits.Committed).IsEqualTo(0);
        }
        finally
        {
            await ManagedRecoveryFixture.DropDatabaseAsync(ledgerConnection);
        }
    }

    // Counts how the runner settles each recovery permit it takes, and passes every call to the real gate.
    private sealed class RecordingRecoveryGate(IRecoveryRuntimeGate inner) : IRecoveryRuntimeGate
    {
        private int entered;
        private int noMutation;
        private int committed;

        public int Entered => Volatile.Read(ref this.entered);

        public int NoMutation => Volatile.Read(ref this.noMutation);

        public int Committed => Volatile.Read(ref this.committed);

        public async ValueTask<IRecoveryMutationPermit> EnterAsync(RecoveryEpoch epoch, RecoveryScope? scope, RecoveryMutation mutation,
            Guid operationId, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref this.entered);
            return new Permit(this, await inner.EnterAsync(epoch, scope, mutation, operationId, cancellationToken));
        }

        private sealed class Permit(RecordingRecoveryGate owner, IRecoveryMutationPermit inner) : IRecoveryMutationPermit
        {
            public ValueTask RecordCommittedAsync(CancellationToken cancellationToken = default)
            {
                Interlocked.Increment(ref owner.committed);
                return inner.RecordCommittedAsync(cancellationToken);
            }

            public ValueTask RecordNoMutationAsync(CancellationToken cancellationToken = default)
            {
                Interlocked.Increment(ref owner.noMutation);
                return inner.RecordNoMutationAsync(cancellationToken);
            }

            public ValueTask DisposeAsync() => inner.DisposeAsync();
        }
    }

    [Test]
    public async Task TrustedRunnerHttpPersistsTheLaunchAndTombstonesAcrossLostResponses()
    {
        const string controlPolicy = "runner-control";
        var capture = new SupervisorRunner { CaptureOnly = true };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: capture, supervisedLimits: NewSupervisorLimits());
        capture.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var run = fixture.NewRun();
        var principal = new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "authorized-worker-actor" };
        var intent = (await fixture.Coordinator.StartAuthenticatedAsync(principal, run, Json(2),
            Inputs(DateTimeOffset.UtcNow.AddMinutes(5)))) ?? throw new InvalidOperationException("Expected non-null value.");
        var claim = await ClaimSupervisedAsync(fixture, intent);
        await fixture.Supervisor.AdvanceAsync(claim);
        var request = capture.CapturedRequest ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(request.IngressActor).IsEqualTo(principal.ActorId);
        await using var runnerStore = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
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
        host.MapBifrostTrustedWorkerRunner(controlPolicy);
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(host);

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
        await Assert.That((await client.LookupAsync(new IsolatedWorkerLaunch(request), CancellationToken.None)).State)
            .IsEqualTo(IsolatedWorkerState.Missing);
        await Assert.That((await client.StartAsync(new IsolatedWorkerLaunch(request with { Input = Json(999) }), claim, CancellationToken.None)).State)
            .IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That((await client.StartAsync(new IsolatedWorkerLaunch(request with { IngressActor = "substituted-worker-actor" }), claim, CancellationToken.None)).State)
            .IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That(backend.Actions).IsEqualTo(0);
        using var mismatchedPath = await http.PutAsJsonAsync($"launches/{Guid.NewGuid():N}", new WorkerLaunchCommand(request, claim),
            SupervisorWireContext.Default.WorkerLaunchCommand);
        await Assert.That(mismatchedPath.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);

        var concurrent = await Task.WhenAll(
            client.StartAsync(new IsolatedWorkerLaunch(request), claim, CancellationToken.None).AsTask(),
            second.StartAsync(request, claim, CancellationToken.None).AsTask());
        await Assert.That(concurrent.Any(result => result.State == IsolatedWorkerState.Running)).IsTrue();
        await Assert.That(backend.Creates).IsEqualTo(1);
        await Assert.That(backend.ReservationSeen).IsTrue();
        await Assert.That(backend.WorkerIdentity).IsEqualTo("fixture-isolated-worker");
        await Assert.That((await client.LookupAsync(new IsolatedWorkerLaunch(request), CancellationToken.None)).State)
            .IsEqualTo(IsolatedWorkerState.Running);

        await fixture.ExpireLeaseAsync(claim);
        var takeover = (await fixture.Supervisor.ClaimAsync(claim.Address, claim.WorkId)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That((await client.StopAsync(new IsolatedWorkerLaunch(request), Claimed(claim), CancellationToken.None)).State)
            .IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That(backend.Stops).IsEqualTo(0);
        await Assert.That((await client.StopAsync(new IsolatedWorkerLaunch(request), Claimed(takeover), CancellationToken.None)).State)
            .IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That((await second.StartAsync(request, takeover, CancellationToken.None)).State)
            .IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That(backend.Creates).IsEqualTo(1);
        await Assert.That((await second.StopAsync(request.LaunchId, takeover, CancellationToken.None)).State)
            .IsEqualTo(IsolatedWorkerState.Stopped);
        await Assert.That((await client.LookupAsync(new IsolatedWorkerLaunch(request), CancellationToken.None)).State)
            .IsEqualTo(IsolatedWorkerState.Stopped);
        await Assert.That(backend.Stops).IsEqualTo(1);
    }

    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    [NotInParallel]
    public async Task ProtectedRunnerCommitsAcceptanceOnlyInItsIndependentLedger()
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new EffectRevocationAuthority());
        var epoch = await gate.InitializeAsync($"native-runner-{Guid.NewGuid():N}");
        var recovery = new RecoveryRuntimeSession(gate, epoch);
        var artifactAuthority = new SupervisorArtifactAuthority(keyAvailable: true);
        var artifactCatalog = new PostgresRecoveryCatalog(control, new(artifactAuthority));
        await using var systemQuery = workload.CreateCommand("SELECT (pg_control_system()).system_identifier::text");
        var systemId = (string)((await systemQuery.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
        await artifactCatalog.InitializeAsync(new RecoveryPosition(systemId, 1, "0/0"));
        var capture = new SupervisorRunner { CaptureOnly = true, ExpectedRecoveryEpoch = epoch };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: capture, supervisedLimits: NewSupervisorLimits(),
            recovery: recovery, recoveryCatalog: artifactCatalog, recoveryArtifacts: artifactAuthority);
        capture.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        await fixture.Supervisor.AdvanceAsync(claim);
        var request = capture.CapturedRequest ?? throw new InvalidOperationException("Expected non-null value.");
        var backend = new RunnerIsolationBackend(control, epoch, loseResponses: false);
        var deployments = new RunnerDeployments();
        var sameCluster = fixture.NewTrustedRunner(workload, deployments, backend, recovery);
        await Assert.ThrowsAsync<RecoveryGateException>(() => sameCluster.VerifyStorageAsync());
        await TrustedWorkerRunner.MigrateAsync(control);
        await using var clock = control.CreateCommand("SELECT clock_timestamp()");
        var restore = new DateTimeOffset((DateTime)((await clock.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value.")));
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
            SELECT count(*) FROM bifrost_recovery_control.permit
            WHERE installation = $1 AND epoch = $2 AND tenant = $3 AND scope = $4
                AND operation_id = $5 AND mutation = 3 AND disposition = 1
            """);
        PgParamBuilder.For(permit.Parameters)
            .Text(epoch.Installation)
            .BigInt(epoch.Value)
            .Text(claim.Address.Tenant)
            .Text(claim.Address.Scope)
            .Uuid(request.LaunchId);
        await Assert.That(await permit.ExecuteScalarAsync()).IsEqualTo(1L);

        var scope = new RecoveryScope(claim.Address.Tenant, claim.Address.Scope);
        await gate.PauseClaimsAsync(epoch);
        const string point = "provider-acceptance-point";
        var replacement = await gate.FenceAsync(new(epoch, "effect-revoked", point, restore));
        await Assert.That(await fixture.RemoveSupervisorLaunchAsync(request.LaunchId)).IsTrue();

        var acceptedLaunch = (await gate.ReadScopeRewindPermitsAsync(replacement, scope))
            .Single(value => value.Acknowledged && value.Mutation == RecoveryMutation.WorkerLaunch);
        await Assert.That(acceptedLaunch.OperationId).IsEqualTo(request.LaunchId);

        var through = new DateTimeOffset((DateTime)((await clock.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value.")));
        var omitted = await gate.ReconcileScopeAsync(replacement, scope, new EffectReconciliationAuthority(new(
            replacement, scope, "omitted-provider", point, restore, through, [],
            [new("ingress", restore, through, true), new("workload", restore, through, true)], [], [])));
        await Assert.That(omitted.Cleared).IsFalse();
        await Assert.That(omitted.Reasons).Contains("An independently recorded worker launch permit has no exact provider proof.");
    }

    // A worker whose handler defers reports it through its backend; the runner and its HTTP contract carry the time and reason
    // to the dispatcher unchanged, for a refused start without acceptance and for a lookup after the container ran.
    [Test]
    public async Task TrustedRunnerHttpCarriesAWorkerDeferralToTheDispatcher()
    {
        const string controlPolicy = "runner-control";
        var capture = new SupervisorRunner { CaptureOnly = true };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: capture, supervisedLimits: NewSupervisorLimits());
        capture.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        await fixture.Supervisor.AdvanceAsync(claim);
        var request = capture.CapturedRequest!;
        await using var runnerStore = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await TrustedWorkerRunner.MigrateAsync(runnerStore);
        var backend = new RunnerIsolationBackend(runnerStore, loseResponses: false);
        var runner = fixture.NewTrustedRunner(runnerStore, new RunnerDeployments(), backend);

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
        builder.Services.AddSingleton(runner);
        await using var host = builder.Build();
        host.UseAuthentication();
        host.UseAuthorization();
        host.MapBifrostTrustedWorkerRunner(controlPolicy);
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(host);
        var certificateDigest = certificate.GetCertHashString(HashAlgorithmName.SHA256);
        using var transport = new HttpClientHandler
        {
            ServerCertificateCustomValidationCallback = (_, presented, _, _) =>
                presented?.GetCertHashString(HashAlgorithmName.SHA256) == certificateDigest,
        };
        using var http = new HttpClient(transport) { BaseAddress = new Uri(host.Urls.Single().TrimEnd('/') + "/") };
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", controlPolicy);
        var client = new HttpIsolatedWorkerLauncher(http, enforcesLaunchAuthority: true);
        var launch = new IsolatedWorkerLaunch(request);

        var refusedUntil = DateTimeOffset.UtcNow.AddMinutes(2);
        backend.StartAnswer = _ => IsolatedWorkerObservation.Deferred(refusedUntil, "container quota");
        var refused = await client.StartAsync(launch, claim, CancellationToken.None);
        await Assert.That(refused.State).IsEqualTo(IsolatedWorkerState.Deferred);
        await Assert.That(refused.RecheckAt).IsEqualTo(refusedUntil);
        await Assert.That(refused.WaitReason).IsEqualTo("container quota");
        await Assert.That(backend.Creates).IsEqualTo(0);

        backend.StartAnswer = _ => new IsolatedWorkerObservation(IsolatedWorkerState.Deferred);
        await Assert.That((await client.StartAsync(launch, claim, CancellationToken.None)).State).IsEqualTo(IsolatedWorkerState.Unknown);

        backend.StartAnswer = null;
        await Assert.That((await client.StartAsync(launch, claim, CancellationToken.None)).State).IsEqualTo(IsolatedWorkerState.Running);
        var handlerUntil = DateTimeOffset.UtcNow.AddMinutes(3);
        backend.Report(request.LaunchId, IsolatedWorkerObservation.Deferred(handlerUntil, "classifier throttled"));
        var deferred = await client.LookupAsync(launch, CancellationToken.None);
        await Assert.That(deferred.State).IsEqualTo(IsolatedWorkerState.Deferred);
        await Assert.That(deferred.RecheckAt).IsEqualTo(handlerUntil);
        await Assert.That(deferred.WaitReason).IsEqualTo("classifier throttled");
        await Assert.That(deferred.ExternalReference).IsNull();
    }

    [Test]
    public async Task RunnerUsesTheApprovedManifestAndDoesNotRedirectAnExistingReservation()
    {
        var capture = new SupervisorRunner { CaptureOnly = true };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: capture, supervisedLimits: NewSupervisorLimits());
        capture.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        await fixture.Supervisor.AdvanceAsync(claim);
        var request = capture.CapturedRequest ?? throw new InvalidOperationException("Expected non-null value.");
        var expected = new WorkerIsolationDeployment(request.Executable.ArtifactDigest,
            $"fixture.invalid/review@sha256:{Digest("pinned-image")}", "pinned-review-worker");
        var replacement = expected with { WorkerIdentity = "replacement-worker", Image = $"fixture.invalid/review@sha256:{Digest("new-image")}" };
        var directory = Directory.CreateTempSubdirectory("bifrost-worker-manifest-");
        try
        {
            var manifestPath = Path.Combine(directory.FullName, "deployments.json");
            var approvedHash = await WriteAsync("pinned-review-worker", expected.Image);
            var deployments = await PinnedWorkerIsolationDeployments.LoadAsync(manifestPath, approvedHash);
            await Assert.That(deployments.Resolve(request)).IsEqualTo(expected);
            await Assert.That(deployments.Resolve(request with { Address = request.Address with { Tenant = "wrong-tenant" } })).IsNull();
            await Assert.That(deployments.Resolve(request with { ActivationId = Digest("wrong-activation") })).IsNull();
            await Assert.That(deployments.Resolve(request with
            {
                Executable = request.Executable with { HandlerDigest = Digest("different-handler") },
            })).IsNull();
            await Assert.That(deployments.Resolve(request with
            {
                Executable = request.Executable with { ResultReaderDigest = Digest("different-reader") },
            })).IsNull();

            var replacementHash = await WriteAsync(replacement.WorkerIdentity, replacement.Image);
            await Assert.ThrowsAsync<InvalidDataException>(() => PinnedWorkerIsolationDeployments.LoadAsync(manifestPath, approvedHash));
            var newDeployments = await PinnedWorkerIsolationDeployments.LoadAsync(manifestPath, replacementHash);
            await Assert.That(newDeployments.Resolve(request)).IsEqualTo(replacement);

            var mutableHash = await WriteAsync(expected.WorkerIdentity, "fixture.invalid/review:latest");
            await Assert.ThrowsAsync<InvalidDataException>(() => PinnedWorkerIsolationDeployments.LoadAsync(manifestPath, mutableHash));
            var duplicateHash = await WriteAsync(expected.WorkerIdentity, expected.Image, duplicate: true);
            await Assert.ThrowsAsync<InvalidDataException>(() => PinnedWorkerIsolationDeployments.LoadAsync(manifestPath, duplicateHash));

            await using var runnerStore = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
            await TrustedWorkerRunner.MigrateAsync(runnerStore);
            var backend = new RunnerIsolationBackend(runnerStore, loseResponses: false) { RefuseStart = true };
            var originalRunner = fixture.NewTrustedRunner(runnerStore, deployments, backend);
            var replacementRunner = fixture.NewTrustedRunner(runnerStore, newDeployments, backend);
            await Assert.That((await originalRunner.StartAsync(request, claim, CancellationToken.None)).State)
                .IsEqualTo(IsolatedWorkerState.Unknown);
            await Assert.That(backend.ReservationSeen).IsTrue();
            await Assert.That(backend.Creates).IsEqualTo(0);

            var retryAt = DateTimeOffset.UtcNow.AddMinutes(5);
            backend.RefuseStart = false;
            backend.DeferUntil = retryAt;
            var deferred = await originalRunner.StartAsync(request, claim, CancellationToken.None);
            await Assert.That(deferred.State).IsEqualTo(IsolatedWorkerState.Deferred);
            await Assert.That(deferred.RecheckAt).IsEqualTo(retryAt);
            await Assert.That(backend.Creates).IsEqualTo(0);

            backend.DeferUntil = null;
            await Assert.That((await replacementRunner.StartAsync(request, claim, CancellationToken.None)).State)
                .IsEqualTo(IsolatedWorkerState.Unknown);
            await Assert.That(backend.Creates).IsEqualTo(0);
            await Assert.That((await originalRunner.StartAsync(request, claim, CancellationToken.None)).State)
                .IsEqualTo(IsolatedWorkerState.Running);
            await Assert.That(backend.Creates).IsEqualTo(1);
            await Assert.That(backend.WorkerIdentity).IsEqualTo(expected.WorkerIdentity);
            await Assert.That(backend.Image).IsEqualTo(expected.Image);
            await Assert.That((await replacementRunner.LookupAsync(request.LaunchId, CancellationToken.None)).State)
                .IsEqualTo(IsolatedWorkerState.Running);

            async Task<string> WriteAsync(string workerIdentity, string image, bool duplicate = false)
            {
                var row = new
                {
                    Tenant = request.Address.Tenant,
                    request.ActivationId,
                    request.Executable,
                    Image = image,
                    WorkerIdentity = workerIdentity,
                };
                var document = new
                {
                    Contract = "bifrost-worker-deployments/v1",
                    Bindings = duplicate ? new[] { row, row } : new[] { row },
                };
                var bytes = JsonSerializer.SerializeToUtf8Bytes(document,
                    new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower });
                await File.WriteAllBytesAsync(manifestPath, bytes);
                return Convert.ToHexStringLower(SHA256.HashData(bytes));
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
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

        public string? Image { get; private set; }

        public bool RefuseStart { get; set; }

        public Func<CancellationToken, Task>? BeforeAcceptance { get; set; }

        public Func<CancellationToken, Task>? AfterAcceptance { get; set; }

        public DateTimeOffset? DeferUntil { get; set; }

        // Answers a start before the backend asks for acceptance, as a provider that refuses to create the container does.
        public Func<Guid, IsolatedWorkerObservation?>? StartAnswer { get; set; }

        // Answers a start after the backend accepted it, as a provider that accepts and then defers does.
        public Func<Guid, IsolatedWorkerObservation?>? AcceptedAnswer { get; set; }

        // Replaces what the backend reports for a launch, as the worker's handler outcome would.
        public void Report(Guid launchId, IsolatedWorkerObservation observation) => this.observations[launchId] = observation;

        public ValueTask<IsolatedWorkerObservation> LookupAsync(Guid launchId, CancellationToken cancellationToken) =>
            ValueTask.FromResult(this.observations.GetValueOrDefault(launchId, new(IsolatedWorkerState.Missing)));

        public async ValueTask<IsolatedWorkerObservation> StartAsync(WorkerIsolationLaunch launch,
            Func<CancellationToken, ValueTask<bool>> authorizeAcceptance, CancellationToken cancellationToken)
        {
            await using var count = database.CreateCommand("SELECT count(*) FROM bifrost_worker_runner.launch WHERE launch_id = $1");
            PgParamBuilder.For(count.Parameters).Uuid(launch.Request.LaunchId);
            this.ReservationSeen = await count.ExecuteScalarAsync(cancellationToken) is 1L;
            if (this.DeferUntil is { } retryAt)
            {
                return IsolatedWorkerObservation.Deferred(retryAt, "The image is not available.");
            }

            if (this.StartAnswer?.Invoke(launch.Request.LaunchId) is { } answer)
            {
                return answer;
            }

            if (this.BeforeAcceptance is { } before)
            {
                await before(cancellationToken);
            }

            if (this.RefuseStart || launch.Request.RecoveryEpoch != expectedEpoch || !await authorizeAcceptance(cancellationToken))
            {
                return new(IsolatedWorkerState.Unknown);
            }

            if (this.AfterAcceptance is { } after)
            {
                await after(cancellationToken);
            }

            if (this.AcceptedAnswer?.Invoke(launch.Request.LaunchId) is { } accepted)
            {
                return accepted;
            }

            this.WorkerIdentity = launch.Deployment.WorkerIdentity;
            this.Image = launch.Deployment.Image;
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
            if (this.BeforeAcceptance is { } before)
            {
                await before(cancellationToken);
            }

            if (epoch != expectedEpoch || !await authorizeAcceptance(cancellationToken))
            {
                return new(IsolatedWorkerState.Unknown);
            }

            if (this.AfterAcceptance is { } after)
            {
                await after(cancellationToken);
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
