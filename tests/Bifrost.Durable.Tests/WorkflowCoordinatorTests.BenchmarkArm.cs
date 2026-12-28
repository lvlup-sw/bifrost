using System.Diagnostics;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Inspector;
using Bifrost.Postgres;
using Bifrost.Server;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    internal sealed class RequiresArmAttribute() : SkipAttribute("Child process of the paired browser benchmark.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) => Task.FromResult(Environment.GetEnvironmentVariable("BIFROST_BROWSER_ARM") is null);
    }

    // Only the candidate defines this hook. The same fixture compiles on the archived control.
    static partial void ConfigureCapture(NpgsqlDataSource source, ref IDisposable? lifetime,
        ref Func<CancellationToken, Task>? install, ref Func<PostgresAllocator, NpgsqlTransaction, AllocationLease, Guid, DateTimeOffset, CancellationToken, Task>? capture);

    [Test]
    [RequiresArm]
    public async Task BrowserBenchmarkArm()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
        var token = timeout.Token;
        var root = Environment.GetEnvironmentVariable("BIFROST_BROWSER_ARM") ?? throw new InvalidOperationException("Expected non-null value.");
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN"))
        {
            Pooling = true, MaxAutoPrepare = 100,
        }.ConnectionString);
        var allocator = new PostgresAllocator();
        await using var dbScope = await WorkflowConnectionScope.OpenAsync(source, token);
        var db = dbScope.Connection;
        await using (var setup = await db.BeginTransactionAsync(token))
        {
            await allocator.InitializeAsync(setup, token);
            await allocator.SetGenerationAsync(setup, "bench", "load", 1, token);
            await FencedCommit.CommitOnceAsync(setup, token);
        }

        if (root.EndsWith("-seed", StringComparison.Ordinal))
        {
            await OperationsPerformanceTests.PopulateAsync(source);
            return;
        }

        IDisposable? lifetime = null;
        Func<CancellationToken, Task>? install = null;
        Func<PostgresAllocator, NpgsqlTransaction, AllocationLease, Guid, DateTimeOffset, CancellationToken, Task>? capture = null;
        if (Environment.GetEnvironmentVariable("BIFROST_ARM_DIAGNOSTICS") == "1")
        {
            ConfigureCapture(source, ref lifetime, ref install, ref capture);
            if (install is null || capture is null) throw new InvalidOperationException("Missing diagnostics hook.");
            await install(token);
        }

        using var diagnostics = lifetime;
        var store = new OperationsStore(source, "public", RandomNumberGenerator.GetBytes(32));
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddBifrostInspector(Compile(), options => options.EnableOperations = true);
        await using var app = builder.Build();
        app.Use(async (context, next) =>
        {
            context.User = new ClaimsPrincipal(new ClaimsIdentity([new Claim("tenant", "bench"), new Claim("sub", "reader"),
                new Claim("bifrost.operations", "read")], "fixture"));
            await next(context);
        });
        app.MapBifrostOperations(store);
        app.MapBifrostInspector();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app, token);
        for (int i = 0; i < 100; i++) await DispatchAsync();
        await File.WriteAllTextAsync(root + ".url", app.Urls.Single(), token);
        int expected = 100;
        for (int i = 0; i < 6; i++)
        {
            string prefix = root + "-" + i;
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                _ => Task.FromResult(File.Exists(prefix + ".start")),
                TimeSpan.FromMinutes(2),
                token);
            long start = Stopwatch.GetTimestamp();
            int completed = 0;
            do
            {
                await DispatchAsync();
                completed++;
            }
            while (!File.Exists(prefix + ".stop"));
            var seconds = Stopwatch.GetElapsedTime(start).TotalSeconds;
            expected += completed;
            if (capture is not null)
            {
                await using var check = source.CreateCommand("SELECT count(*) FROM bifrost_diagnostics.receipt WHERE kind='duration' AND tenant='bench'");
                await Assert.That((long)((await check.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo((long)expected);
            }

            await File.WriteAllTextAsync(prefix + ".dispatch", JsonSerializer.Serialize(new
            {
                captured = capture is not null, completed, seconds,
            }), token);
        }

        async Task DispatchAsync()
        {
            var startedAt = DateTimeOffset.UtcNow;
            var id = Guid.NewGuid();
            var request = new AllocationRequest("bench", "load", 1, id, "bench", id.ToString("N"), "{}", DateTimeOffset.UtcNow.AddMinutes(5));
            await using var tx = await db.BeginTransactionAsync(token);
            await allocator.RecordIntentAsync(tx, request, token);
            var admitted = await allocator.AdmitAsync(tx, request, new() { Pool = 8, PerTenant = 8 }, token);
            var lease = (await allocator.ClaimAsync(tx, "bench", (admitted.Receipt ?? throw new InvalidOperationException("Expected non-null value.")).WorkId, TimeSpan.FromMinutes(1), token)) ?? throw new InvalidOperationException("Expected non-null value.");
            if (capture is not null)
            {
                await capture(allocator, tx, lease, id, startedAt, token);
                return;
            }

            var outcome = await allocator.CompleteAsync(tx, "bench", lease.WorkId, lease.LeaseId, new(AllocationOutcomeKind.Succeeded, "{}"), token);
            if (outcome.Status != OutcomeStatus.Applied) throw new InvalidOperationException("Unexpected allocation disposition.");
            await FencedCommit.CommitOnceAsync(tx, token);
        }
    }
}
