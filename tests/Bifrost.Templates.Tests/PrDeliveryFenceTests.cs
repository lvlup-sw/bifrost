using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using PrDelivery.Catalog;
using PrDelivery.Coordinator;
using PrDelivery.Tests;
using PrDelivery.Worker;

namespace Bifrost.Templates.Tests;

/// <summary>
/// Intake refuses malformed revisions. On PostgreSQL, one delivery runs the worker through the isolation protocol and
/// the publisher writes the patch on the revision head. A redelivery starts no second run.
/// </summary>
[Bifrost.Conventions.LockWaitTimingControl]
public sealed class PrDeliveryFenceTests
{
    private const string ConnectionVariable = "BIFROST_ALLOCATION_TEST_CONN";
    private static readonly string Sha = new('a', 40);
    private static readonly ImmutableArray<SourceFile> OneFile = [new("README.md", "text")];

    public static IEnumerable<Func<(string Case, DeliveryRequest Request)>> Malformed()
    {
        yield return () => ("upper-case repository", new("Acme/widgets", 1, Sha, Sha, OneFile));
        yield return () => ("repository without owner", new("widgets", 1, Sha, Sha, OneFile));
        yield return () => ("zero number", new("acme/widgets", 0, Sha, Sha, OneFile));
        yield return () => ("short head", new("acme/widgets", 1, Sha[..39], Sha, OneFile));
        yield return () => ("upper-case base", new("acme/widgets", 1, Sha, Sha.ToUpperInvariant(), OneFile));
        yield return () => ("no files", new("acme/widgets", 1, Sha, Sha, []));
        yield return () => ("absolute path", new("acme/widgets", 1, Sha, Sha, [new("/etc/passwd", "x")]));
        yield return () => ("parent segment", new("acme/widgets", 1, Sha, Sha, [new("src/../../x", "x")]));
        yield return () => ("duplicate path", new("acme/widgets", 1, Sha, Sha, [new("a", "x"), new("a", "y")]));
        yield return () => ("file over the bound", new("acme/widgets", 1, Sha, Sha, [new("a", new string('x', DeliveryLimits.MaxFileBytes + 1))]));
        yield return () => ("too many files", new("acme/widgets", 1, Sha, Sha,
            [.. Enumerable.Range(0, DeliveryLimits.MaxFiles + 1).Select(index => new SourceFile($"f{index}", "x"))]));
    }

    [Test]
    [MethodDataSource(nameof(Malformed))]
    public async Task Refusal_MalformedRequest_IsRefused((string Case, DeliveryRequest Request) input) =>
        await Assert.That(DeliveryIntake.Refusal(input.Request)).IsNotNull().Because(input.Case);

    [Test]
    public async Task Refusal_RequestAtTheBounds_IsAccepted()
    {
        var files = Enumerable.Range(0, DeliveryLimits.MaxFiles)
            .Select(index => new SourceFile($"dir/f{index}.txt", index == 0 ? new string('x', DeliveryLimits.MaxFileBytes) : "x"));
        await Assert.That(DeliveryIntake.Refusal(new("acme/widgets", int.MaxValue, Sha, Sha, [.. files]))).IsNull();
    }

    [Test]
    [SkipWithoutPostgres]
    [NotInParallel]
    public async Task Delivery_EndToEnd_PublishesOnceOnTheHeadAndFencesTheNextHead()
    {
        await using var database = await TestDatabase.CreateAsync();
        using var repository = HeadFenceTests.GitRepository.Create();
        var root = Directory.CreateDirectory(Path.Combine(Path.GetTempPath(), "pr-delivery-e2e", Guid.NewGuid().ToString("N"))).FullName;
        var launcher = new ProtocolLauncher(Path.Combine(root, "artifacts"));
        var token = Convert.ToHexStringLower(RandomNumberGenerator.GetBytes(32));
        var options = new DeliveryOptions
        {
            WorkloadConnection = database.ConnectionString,
            IntakeToken = token,
            RepositoryRoot = repository.Root,
            ArtifactDirectory = Path.Combine(root, "artifacts"),
        };

        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        DeliveryHost.Configure(builder, options, launcher);
        await using var app = builder.Build();
        await DeliveryHost.MigrateAsync(app.Services);
        DeliveryHost.Map(app);
        launcher.Verify = async (claim, launch, cancellationToken) =>
        {
            await using var scope = app.Services.CreateAsyncScope();
            return await scope.ServiceProvider.GetRequiredService<AttemptSupervisor>().VerifyLaunchAuthorityAsync(claim, launch, cancellationToken);
        };
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };

        var request = new DeliveryRequest("acme/widgets", 7, repository.Head, repository.Base, [new("README.md", "hello  \n")]);
        using (var anonymous = await http.PostAsJsonAsync("/deliveries", request, DeliveryJson.Options))
        {
            await Assert.That(anonymous.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);
        }

        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
        using (var malformed = await http.PostAsJsonAsync("/deliveries", request with { Number = 0 }, DeliveryJson.Options))
        {
            await Assert.That(malformed.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        }

        var first = await PostAsync(http, request);
        var published = await WaitAsync(() => repository.Git("rev-parse", "pr/7") != repository.Head);
        var redelivered = await PostAsync(http, request);
        await Task.Delay(TimeSpan.FromSeconds(2));

        await Assert.That(published).IsTrue();
        await Assert.That(first.Generation).IsEqualTo(1);
        await Assert.That(redelivered.DeliveryKey).IsEqualTo(first.DeliveryKey);
        await Assert.That(redelivered.Replayed).IsTrue();
        await Assert.That(launcher.Starts).IsEqualTo(1);
        await Assert.That(repository.Git("rev-parse", "pr/7^")).IsEqualTo(repository.Head);
        await Assert.That(repository.Git("show", "pr/7:README.md")).IsEqualTo("hello");
        await Assert.That(repository.Git("rev-list", "--count", $"{repository.Head}..pr/7")).IsEqualTo("1");

        var pushed = repository.Push("README.md", "pushed  \n");
        var staleHead = await PostAsync(http, request with { Head = repository.Head });
        var next = await PostAsync(http, request with { Head = pushed, Files = [new("README.md", "pushed  \n")] });
        var advanced = await WaitAsync(() => repository.Git("rev-parse", "pr/7") != pushed);

        await Assert.That(staleHead.Generation).IsEqualTo(1);
        await Assert.That(next.Generation).IsEqualTo(2);
        await Assert.That(advanced).IsTrue();
        await Assert.That(repository.Git("rev-parse", "pr/7^")).IsEqualTo(pushed);
        await Assert.That(repository.Git("show", "pr/7:README.md")).IsEqualTo("pushed");
        await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(app);
    }

    private static async Task<DeliveryReceipt> PostAsync(HttpClient http, DeliveryRequest request)
    {
        using var response = await http.PostAsJsonAsync("/deliveries", request, DeliveryJson.Options);
        response.EnsureSuccessStatusCode();
        return (await response.Content.ReadFromJsonAsync<DeliveryReceipt>(DeliveryJson.Options))!;
    }

    private static async Task<bool> WaitAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(90);
        while (DateTime.UtcNow < deadline)
        {
            if (condition())
            {
                return true;
            }

            await Task.Delay(200);
        }

        return false;
    }

    /// <summary>Skips without a PostgreSQL test server, as the other database tests of this repository do.</summary>
    internal sealed class SkipWithoutPostgresAttribute() : SkipAttribute($"Set {ConnectionVariable} to a disposable PostgreSQL server.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrEmpty(Environment.GetEnvironmentVariable(ConnectionVariable)));
    }

    /// <summary>A database of its own on the test server, dropped at the end.</summary>
    private sealed class TestDatabase : IAsyncDisposable
    {
        private readonly NpgsqlConnectionStringBuilder admin;
        private readonly string name = "pr_delivery_" + Guid.NewGuid().ToString("N");

        private TestDatabase(string connection) => this.admin = new NpgsqlConnectionStringBuilder(connection);

        public string ConnectionString => new NpgsqlConnectionStringBuilder(this.admin.ConnectionString) { Database = this.name }.ConnectionString;

        public static async Task<TestDatabase> CreateAsync()
        {
            var database = new TestDatabase(Environment.GetEnvironmentVariable(ConnectionVariable)!);
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database.admin.ConnectionString);
            var connection = connectionScope.Connection;
            await using var command = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(database.name), connection);
            await command.ExecuteNonQueryAsync();
            return database;
        }

        public async ValueTask DisposeAsync()
        {
            NpgsqlConnection.ClearAllPools();
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(this.admin.ConnectionString);
            var connection = connectionScope.Connection;
            await using var command = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(this.name)} WITH (FORCE)", connection);
            await command.ExecuteNonQueryAsync();
        }
    }

    /// <summary>
    /// Runs each launch through the worker's file protocol in this process, and stores the result and its launch binding
    /// as the Docker backend does, so the coordinator's artifact verifier reads it.
    /// </summary>
    private sealed class ProtocolLauncher(string artifacts) : IIsolatedWorkerLauncher
    {
        private readonly ConcurrentDictionary<Guid, IsolatedWorkerObservation> launches = new();
        private int starts;

        public Func<SupervisedClaim, Guid, CancellationToken, Task<bool>> Verify { get; set; } = (_, _, _) => Task.FromResult(false);

        public int Starts => Volatile.Read(ref this.starts);

        public bool EnforcesLaunchAuthority => true;

        public ValueTask<IsolatedWorkerObservation> LookupAsync(IsolatedWorkerLaunch launch, CancellationToken cancellationToken) =>
            ValueTask.FromResult(this.launches.GetValueOrDefault(launch.LaunchId, new(IsolatedWorkerState.Missing)));

        public async ValueTask<IsolatedWorkerObservation> StartAsync(IsolatedWorkerLaunch launch, SupervisedClaim authority,
            CancellationToken cancellationToken)
        {
            if (this.launches.TryGetValue(launch.LaunchId, out var existing))
            {
                return existing;
            }

            if (!await this.Verify(authority, launch.LaunchId, cancellationToken))
            {
                return new(IsolatedWorkerState.Unknown);
            }

            Interlocked.Increment(ref this.starts);
            var work = Directory.CreateDirectory(Path.Combine(artifacts, "..", "launches", launch.LaunchId.ToString("N"))).FullName;
            var requestPath = Path.Combine(work, "request.json");
            var resultPath = Path.Combine(work, "out", "result.json");
            await File.WriteAllBytesAsync(requestPath, JsonSerializer.SerializeToUtf8Bytes(launch.Request, WorkerIsolationProtocol.Request), cancellationToken);
            IsolatedWorkerObservation observation = new(IsolatedWorkerState.Failed, 0);
            if (await PatchWorker.RunAsync(requestPath, resultPath, cancellationToken) == 0)
            {
                var bytes = await File.ReadAllBytesAsync(resultPath, cancellationToken);
                var sha = Convert.ToHexStringLower(SHA256.HashData(bytes));
                Directory.CreateDirectory(artifacts);
                await File.WriteAllBytesAsync(Path.Combine(artifacts, sha + ".json"), bytes, cancellationToken);
                await File.WriteAllTextAsync(Path.Combine(artifacts, launch.LaunchId.ToString("N") + ".launch"), sha, cancellationToken);
                observation = new(IsolatedWorkerState.Succeeded, 0,
                    new WorkerResultArtifact(new ArtifactRefV1(1, "bifrost-artifact:sha256:" + sha, sha, "application/json", bytes.Length), sha),
                    JsonSerializer.Deserialize<JsonElement>(bytes), launch.Request.ActivationId, launch.Request.Executable.ArtifactDigest);
            }

            this.launches[launch.LaunchId] = observation;
            return observation;
        }

        public ValueTask<IsolatedWorkerObservation> StopAsync(IsolatedWorkerLaunch launch, IsolatedWorkerStop stop, CancellationToken cancellationToken) =>
            ValueTask.FromResult(this.launches.GetOrAdd(launch.LaunchId, new IsolatedWorkerObservation(IsolatedWorkerState.Stopped, 0)));
    }
}
