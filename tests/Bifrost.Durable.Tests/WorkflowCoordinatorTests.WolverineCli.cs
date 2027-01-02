using System.Collections.Concurrent;
using System.Diagnostics;

using Bifrost.Contracts;

using Microsoft.AspNetCore.Http;
using Microsoft.Data.Sqlite;

using Bifrost.Wolverine;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task WolverineCliReplaysTheIssuedRequestAfterProducerProcessDeath(bool afterCommit)
    {
        using var timeout = new CancellationTokenSource(ProducerProcessDeadline);
        var ct = timeout.Token;
        var compiled = Compile();
        await using var fixture = await Fixture.StartAsync(service: compiled);
        var run = fixture.NewRun();
        var visit = (await fixture.StageDispatchAsync(run, Json(17), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)))) ?? throw new InvalidOperationException("Expected non-null value.");
        byte[] request = WireJson.Serialize(ToWire(visit));
        var boundary = new ProducerProcessBoundary(afterCommit);
        await using var app = await StartProducerAdmissionAsync(compiled, fixture, ct, boundary.InvokeAsync);
        var scratch = Directory.CreateTempSubdirectory("bifrost-wolverine-cli-");
        string dbFile = Path.Combine(scratch.FullName, "producer.sqlite");
        string requestFile = Path.Combine(scratch.FullName, "issued-visit.json");
        var sqlite = new SqliteConnectionStringBuilder { DataSource = dbFile, Pooling = false }.ToString();
        try
        {
            await File.WriteAllBytesAsync(requestFile, request, ct);
            var address = app.Urls.Single();
            var committed = await CrashAfterAdmissionAsync(address);

            using var restarted = StartProducer("producer-fixture", "run", dbFile, address);
            try
            {
                var stdout = restarted.StandardOutput.ReadToEndAsync(ct);
                var stderr = restarted.StandardError.ReadToEndAsync(ct);
                var pending = WaitForProducerReceiptAsync(sqlite, ct);
                var exited = restarted.WaitForExitAsync(ct);
                if (await Task.WhenAny(pending, exited).WaitAsync(ct) == exited)
                {
                    throw new InvalidOperationException($"The restarted producer exited before settling. {await stdout} {await stderr}");
                }

                var work = TestValue.Required(await fixture.FindReceiptAsync(visit));
                await Assert.That(await pending).IsEqualTo(work.WorkId.ToString("N"));
                await AssertReplayedWorkIdAsync(committed, work);

                await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);
                var requests = boundary.Requests.ToArray();
                await Assert.That(requests.Length).IsGreaterThanOrEqualTo(2);
                await AssertIdenticalRequestsAsync(request, requests);
            }
            finally
            {
                await KillProducerAsync(restarted);
            }
        }
        finally
        {
            await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(app);
            scratch.Delete(recursive: true);
        }

        async Task<Guid?> CrashAfterAdmissionAsync(string address)
        {
            using var producer = StartProducer("producer-fixture", "enqueue", dbFile, address, requestFile, "--foreground");
            var stdout = producer.StandardOutput.ReadToEndAsync(ct);
            var stderr = producer.StandardError.ReadToEndAsync(ct);
            try
            {
                var exited = producer.WaitForExitAsync(ct);
                if (await Task.WhenAny(boundary.Reached, exited).WaitAsync(ct) == exited)
                {
                    throw new InvalidOperationException($"The producer exited before reaching admission. {await stdout} {await stderr}");
                }

                await boundary.Reached.WaitAsync(ct);
                await Assert.That(await ReadProducerSqliteAsync(sqlite, "SELECT InvocationId FROM Documents", ct))
                    .IsEqualTo(visit.InvocationId.ToString("N"));
                await Assert.That(await ReadProducerSqliteAsync(sqlite, "SELECT count(*) FROM Documents WHERE WorkId IS NOT NULL", ct))
                    .IsEqualTo(0L);
                await Assert.That(await ReadProducerSqliteAsync(sqlite, "SELECT status FROM wolverine_incoming_envelopes", ct))
                    .IsEqualTo("Incoming");
                var committed = (await fixture.FindReceiptAsync(visit))?.WorkId;
                await Assert.That(committed.HasValue).IsEqualTo(afterCommit);
                return committed;
            }
            finally
            {
                await KillProducerAsync(producer);
            }
        }

        static async ValueTask AssertIdenticalRequestsAsync(byte[] request, byte[][] requests)
        {
            await Assert.That(requests.All(body => body.AsSpan().SequenceEqual(request))).IsTrue();
        }

        static async ValueTask AssertReplayedWorkIdAsync(Guid? committed, Allocation.AllocationReceipt work)
        {
            if (committed is { } original)
            {
                await Assert.That(work.WorkId).IsEqualTo(original);
            }
        }
    }

    // Wait for the child's SQLite schema before querying its delivery tables.
    [Test]
    public async Task WolverineCliDeadLettersAPermanentRemoteRejection()
    {
        using var timeout = new CancellationTokenSource(ProducerProcessDeadline);
        var ct = timeout.Token;
        var compiled = Compile();
        await using var fixture = await Fixture.StartAsync(service: compiled);
        var run = fixture.NewRun();
        var visit = (await fixture.StageDispatchAsync(run, Json(27), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        await using var app = await StartProducerAdmissionAsync(compiled, fixture, ct);
        var scratch = Directory.CreateTempSubdirectory("bifrost-wolverine-rejected-");
        string dbFile = Path.Combine(scratch.FullName, "producer.sqlite");
        string requestFile = Path.Combine(scratch.FullName, "issued-visit.json");
        var sqlite = new SqliteConnectionStringBuilder { DataSource = dbFile, Pooling = false }.ToString();
        try
        {
            await HandleWriteAllBytesAsync(ct, fixture, visit, app, dbFile, requestFile, sqlite);
        }
        finally
        {
            await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(app);
            scratch.Delete(recursive: true);
        }

        static async ValueTask HandleWriteAllBytesAsync(
            CancellationToken ct,
            Fixture fixture,
            Execution.Continuation.DispatchIntent visit,
            Microsoft.AspNetCore.Builder.WebApplication app,
            string dbFile,
            string requestFile,
            string sqlite)
        {
            await File.WriteAllBytesAsync(requestFile, WireJson.Serialize(ToWire(visit)), ct);
            using var producer = StartProducer("other-actor-fixture", "enqueue", dbFile, app.Urls.Single(), requestFile, "--foreground");
            var stdout = producer.StandardOutput.ReadToEndAsync(ct);
            var stderr = producer.StandardError.ReadToEndAsync(ct);
            try
            {
                await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                    _ => Task.FromResult(File.Exists(dbFile) || producer.HasExited),
                    TimeSpan.FromMinutes(1),
                    ct);
                if (!File.Exists(dbFile) && producer.HasExited)
                {
                    throw new InvalidOperationException($"The producer exited before opening SQLite. {await stdout} {await stderr}");
                }

                bool deadLettered = false;
                await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                    async token =>
                    {
                        if (producer.HasExited)
                        {
                            return true;
                        }

                        var count = await ReadProducerSqliteAsync(sqlite, """
                            SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'wolverine_dead_letters'
                            """, token);
                        if (!(count is 1L &&
                            await ReadProducerSqliteAsync(sqlite, "SELECT count(*) FROM wolverine_dead_letters", token) is 1L))
                        {
                            return false;
                        }

                        deadLettered = true;
                        return true;
                    },
                    TimeSpan.FromMinutes(1),
                    ct);
                if (!deadLettered && producer.HasExited)
                {
                    throw new InvalidOperationException($"The producer exited before dead-lettering. {await stdout} {await stderr}");
                }

                await Assert.That(await ReadProducerSqliteAsync(sqlite, "SELECT InvocationId FROM Documents", ct))
                    .IsEqualTo(visit.InvocationId.ToString("N"));
                await Assert.That(await ReadProducerSqliteAsync(sqlite, "SELECT count(*) FROM Documents WHERE WorkId IS NOT NULL", ct))
                    .IsEqualTo(0L);
                await Assert.That(await fixture.FindReceiptAsync(visit)).IsNull();
            }
            finally
            {
                await KillProducerAsync(producer);
            }
        }
    }

    /// <summary>
    /// Bounds a test that starts producer processes. The bound only stops a hung test: an idle run finishes in a
    /// few seconds, while a CPU-starved CI agent can take more than ten times as long to start each process.
    /// </summary>
    private static readonly TimeSpan ProducerProcessDeadline = TimeSpan.FromMinutes(3);

    // The test output uses the shared ASP.NET framework instead of copying its matching hosting assemblies.
    private static Process StartProducer(string bearer, params string[] command)
    {
        string testsPath = typeof(WorkflowCoordinatorTests).Assembly.Location;
        var start = new ProcessStartInfo("dotnet")
        {
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        start.ArgumentList.Add("exec");
        start.ArgumentList.Add("--runtimeconfig");
        start.ArgumentList.Add(Path.ChangeExtension(testsPath, ".runtimeconfig.json"));
        start.ArgumentList.Add("--depsfile");
        start.ArgumentList.Add(Path.ChangeExtension(testsPath, ".deps.json"));
        start.ArgumentList.Add(typeof(SqliteOutboxProducer).Assembly.Location);
        foreach (var argument in command)
        {
            start.ArgumentList.Add(argument);
        }

        start.Environment["BIFROST_SAMPLE_BEARER_TOKEN"] = bearer;
        return Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("The fixture could not start the producer console.");
    }

    private static Task DrainProducerOutputAsync(Process child) =>
        Task.WhenAll(child.StandardOutput.BaseStream.CopyToAsync(Stream.Null),
            child.StandardError.BaseStream.CopyToAsync(Stream.Null));

    private static async Task KillProducerAsync(Process child)
    {
        if (!child.HasExited)
        {
            child.Kill(entireProcessTree: true);
        }

        await child.WaitForExitAsync();
    }

    private sealed class ProducerProcessBoundary(bool afterCommit)
    {
        private readonly TaskCompletionSource reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int selected;

        public ConcurrentQueue<byte[]> Requests { get; } = new();

        public Task Reached => this.reached.Task;

        // Killing the producer interrupts the request without providing a response.
        public async Task InvokeAsync(HttpContext context, RequestDelegate next)
        {
            if (context.Request.Path != "/bifrost/v1/jobs")
            {
                await next(context);
                return;
            }

            context.Request.EnableBuffering();
            using var request = new MemoryStream();
            await context.Request.Body.CopyToAsync(request, context.RequestAborted);
            context.Request.Body.Position = 0;
            this.Requests.Enqueue(request.ToArray());
            if (Interlocked.Exchange(ref this.selected, 1) != 0)
            {
                await next(context);
                return;
            }

            var originalResponse = context.Response.Body;
            using var bufferedResponse = new MemoryStream();
            context.Response.Body = bufferedResponse;
            try
            {
                if (afterCommit)
                {
                    await next(context);
                    if (context.Response.StatusCode != StatusCodes.Status202Accepted)
                    {
                        throw new InvalidOperationException("The fixture did not observe a committed receipt.");
                    }
                }

                this.reached.TrySetResult();
                await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(context.RequestAborted);
            }
            catch (OperationCanceledException) when (context.RequestAborted.IsCancellationRequested)
            {
            }
            catch (Exception failure)
            {
                this.reached.TrySetException(failure);
                throw;
            }
            finally
            {
                context.Response.Body = originalResponse;
            }
        }
    }
}
