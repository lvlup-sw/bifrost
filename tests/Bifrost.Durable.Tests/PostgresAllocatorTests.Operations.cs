using System.Diagnostics;
using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Client;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Bifrost.Server;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    [Test]
    [Property("Consumer", "312")]
    public async Task PendingIsNotUnknown()
    {
        await using var source = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
        var connection = connectionScope.Connection;
        var first = NewRequest();
        var other = NewRequest();
        await this.AdmitAsync(connection, first);
        await this.AdmitAsync(connection, other);
        var store = new OperationsStore(source, "unused", RandomNumberGenerator.GetBytes(32));
        await using var host = await WorkflowCoordinatorTests.OperationsHostAsync(store, first.Tenant);
        using var http = new HttpClient { BaseAddress = new Uri(host.Urls.Single()) };
        var client = new BifrostClient(http);
        Task<OperationsObservationV1> ReadAsync(Guid id) => client.ObserveAsync(new() { View = "Operation", Id = id.ToString("D") });
        var pending = await ReadAsync(first.InvocationId);
        await Assert.That(pending.Status).IsEqualTo("Pending");
        await Assert.That(pending.WorkId).IsNotNull();
        var absent = await ReadAsync(Guid.NewGuid());
        var foreign = await ReadAsync(other.InvocationId);
        await Assert.That(absent.Status).IsEqualTo("Unknown");
        await Assert.That(foreign with { ObservedAt = absent.ObservedAt }).IsEqualTo(absent);
        var expired = NewRequest() with { Tenant = first.Tenant, Scope = "expired" };
        await InTransactionAsync(connection, tx => this.RecordAsync(tx, expired));
        await ExecuteAsync(connection, null,
            "UPDATE bifrost_allocation.intent SET deadline=now()-interval '1 second' WHERE invocation_id=$1", expired.InvocationId);
        await Assert.That((await ReadAsync(expired.InvocationId)).Status).IsEqualTo("Expired");
    }

    [Test]
    [Property("Consumer", "252")]
    public async Task ClientCountsMatchLedger()
    {
        await using var source = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
        var connection = connectionScope.Connection;
        var request = NewRequest() with { FairnessKey = "supplier" };
        var next = request with { InvocationId = Guid.NewGuid(), OperationKey = "second", FairnessKey = "second" };
        var policy = Limits with { FairnessKey = new() { Pending = 2, Concurrency = 1 } };
        var store = new OperationsStore(source, "unused", RandomNumberGenerator.GetBytes(32));
        await using var host = await WorkflowCoordinatorTests.OperationsHostAsync(store, request.Tenant);
        using var http = new HttpClient { BaseAddress = new Uri(host.Urls.Single()) };
        var client = new BifrostClient(http);
        async Task<Guid> AddAsync(AllocationRequest item)
        {
            await InTransactionAsync(connection, tx => this.RecordAsync(tx, item));
            var result = await InTransactionAsync(connection, tx => this.allocator.AdmitAsync(tx, item, policy));
            return (result.Receipt ?? throw new InvalidOperationException("Expected non-null value.")).WorkId;
        }

        var one = await AddAsync(request);
        var two = await AddAsync(next);
        var query = new OperationsQueryV1 { View = "Capacity", Pool = request.Pool };
        async Task<OperationsObservationV1> ObserveAsync(OperationsQueryV1 request)
        {
            if (Environment.GetEnvironmentVariable("BIFROST_CAPACITY_CLIENT") is not { Length: > 0 } sample)
            {
                return await client.ObserveAsync(request);
            }

            var start = new ProcessStartInfo("dotnet") { UseShellExecute = false, RedirectStandardOutput = true };
            start.ArgumentList.Add(sample);
            start.ArgumentList.Add(host.Urls.Single());
            start.ArgumentList.Add(request.Pool ?? throw new InvalidOperationException("Expected non-null value."));
            if (request.Key is not null) start.ArgumentList.Add(request.Key);
            start.Environment.Remove("BIFROST_READ_TOKEN");
            using var process = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Expected non-null value.");
            var json = await process.StandardOutput.ReadToEndAsync();
            await process.WaitForExitAsync();
            await Assert.That(process.ExitCode).IsEqualTo(0);
            return JsonSerializer.Deserialize<OperationsObservationV1>(json) ?? throw new InvalidOperationException("Expected non-null value.");
        }

        var before = await ObserveAsync(query);
        await Assert.That(before.Pending).IsEqualTo(2);
        await Assert.That(before.Active).IsEqualTo(0);
        await Assert.That(before.Blocked).IsEqualTo(0);
        var entered = (DateTime)((await ExecuteAsync(connection, null, "SELECT min(admitted_at) FROM bifrost_allocation.intent WHERE pool=$1", request.Pool)) ?? throw new InvalidOperationException("Expected non-null value."));
        await Assert.That(DateTimeOffset.Parse(before.OldestPendingAt ?? throw new InvalidOperationException("Expected non-null value."), System.Globalization.CultureInfo.InvariantCulture).UtcDateTime).IsEqualTo(entered);
        var lease = await InTransactionAsync(connection, tx => this.allocator.ClaimAsync(tx, request.Tenant, one, TimeSpan.FromMinutes(1)));
        await Assert.That(lease).IsNotNull();
        var key = await ObserveAsync(query with { Key = "supplier" });
        await Assert.That(key.Active).IsEqualTo(1);
        await Assert.That(key.Pending).IsEqualTo(0);
        var decision = new AllocationDecision(Guid.NewGuid(), 0, "operator", "cancel", new(AllocationOutcomeKind.Cancelled, Reason: "cancel"));
        await InTransactionAsync(connection, tx => this.allocator.DecideAsync(tx, request.Tenant, two, decision));
        var after = await ObserveAsync(query);
        await Assert.That(after.Pending).IsEqualTo(0);
        await Assert.That(after.Active).IsEqualTo(1);
        await Assert.That(after.OldestPendingAt).IsNull();
        await InTransactionAsync(connection, tx => this.allocator.CompleteAsync(tx, request.Tenant, one, TestValue.Required(lease).LeaseId, Success));
        await Assert.That((await client.ObserveAsync(query)).Active).IsEqualTo(0);
    }

    [Test]
    [Property("Consumer", "306")]
    public async Task FanoutHasDisposition()
    {
        await using var source = await this.StartAsync();
        var first = NewRequest();
        var later = first with { InvocationId = Guid.NewGuid(), OperationKey = "later" };
        var store = new OperationsStore(source, "public", RandomNumberGenerator.GetBytes(32));
        await store.InstallEventsAsync();
        EventRoute[] routes = [new("accept", "job.*"), new("later", "job.start"), new("deny", "job.*"), new("skip", "job.stop")];
        int callbacks = 0;
        async Task<TargetObservationV1> AdmitTargetAsync(string target, Npgsql.NpgsqlTransaction tx, CancellationToken token)
        {
            Interlocked.Increment(ref callbacks);
            if (target == "deny") return new() { Target = target, Disposition = "Rejected", Reason = "Policy" };
            var request = target == "accept" ? first : later;
            await this.RecordAsync(tx, request);
            var result = await this.allocator.AdmitAsync(tx, request, new() { Pool = 1, PerTenant = 1 }, token);
            return new()
            {
                Target = target,
                Disposition = result.Status switch
                {
                    AdmissionStatus.Accepted => "Admitted",
                    AdmissionStatus.Full => "Deferred",
                    _ => throw new InvalidOperationException(),
                },
                OperationId = request.InvocationId.ToString("D"),
            };
        }

        var id = Guid.NewGuid().ToString("N");
        var race = await Task.WhenAll(Enumerable.Range(0, 2).Select(_ =>
            store.SubmitEventAsync(first.Tenant, id, "job.start", "digest", routes, AdmitTargetAsync)));
        await Assert.That(callbacks).IsEqualTo(3);
        await Assert.That((race[0].Targets ?? throw new InvalidOperationException("Expected non-null value.")).SequenceEqual(race[1].Targets ?? throw new InvalidOperationException("Expected non-null value."))).IsTrue();
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            store.SubmitEventAsync(first.Tenant, id, "job.start", "different", routes, AdmitTargetAsync));
        await using var host = await WorkflowCoordinatorTests.OperationsHostAsync(store, first.Tenant);
        using var http = new HttpClient { BaseAddress = new Uri(host.Urls.Single()) };
        var client = new BifrostClient(http);
        var receipt = await client.ObserveAsync(new() { View = "Event", Id = id });
        var targets = TestValue.Required(receipt.Targets);
        await Assert.That(targets.SequenceEqual(TestValue.Required(race[0].Targets))).IsTrue();
        await Assert.That(string.Join(",", targets.Select(x => x.Disposition))).IsEqualTo("Admitted,Rejected,Deferred,Unmatched");
        var accepted = await client.ObserveAsync(new() { View = "Operation", Id = targets[0].OperationId });
        var pending = await client.ObserveAsync(new() { View = "Operation", Id = targets[2].OperationId });
        await Assert.That(accepted.WorkId).IsNotNull();
        await Assert.That(pending.WorkId).IsNull();
        await Assert.That(pending.Status).IsEqualTo("Pending");

        var delay = TimeSpan.FromMinutes(1);
        await Assert.ThrowsAsync<InvalidOperationException>(() => store.RetryDeferredAsync(first.Tenant, delay,
            async (target, tx, token) =>
            {
                await this.allocator.AdmitAsync(tx, later, new() { Pool = 2, PerTenant = 2 }, token);
                return target with { OperationId = Guid.NewGuid().ToString("D") };
            }));
        await Assert.That((await client.ObserveAsync(new() { View = "Operation", Id = targets[2].OperationId })).WorkId).IsNull();
        await Assert.That(await store.RetryDeferredAsync(first.Tenant, delay, ResumeAsync)).IsFalse();
        await using var due = source.CreateCommand(
            "UPDATE operations_event_v1 SET retry_at=now() WHERE tenant=$1 AND event_id=$2");
        PgParamBuilder.For(due.Parameters)
            .Text(first.Tenant)
            .Text(id);
        await due.ExecuteNonQueryAsync();
        async Task<TargetObservationV1> ResumeAsync(TargetObservationV1 target, Npgsql.NpgsqlTransaction tx, CancellationToken token)
        {
            await Assert.That(target.Target).IsEqualTo("later");
            var result = await this.allocator.AdmitAsync(tx, later, new() { Pool = 2, PerTenant = 2 }, token);
            await Assert.That(result.Status).IsEqualTo(AdmissionStatus.Accepted);
            return target with { Disposition = "Admitted" };
        }

        await Assert.That(await store.RetryDeferredAsync("foreign", delay, ResumeAsync)).IsFalse();
        var retries = await Task.WhenAll(Enumerable.Range(0, 2).Select(_ => store.RetryDeferredAsync(first.Tenant, delay, ResumeAsync)));
        await Assert.That(retries.Count(x => x)).IsEqualTo(1);
        var latest = await client.ObserveAsync(new() { View = "Event", Id = id });
        await Assert.That(TestValue.Required(latest.Targets)[2].Disposition).IsEqualTo("Admitted");
        await Assert.That((await client.ObserveAsync(new() { View = "Operation", Id = latest.Targets[2].OperationId })).WorkId).IsNotNull();
        var replay = await store.SubmitEventAsync(first.Tenant, id, "job.start", "digest", routes, AdmitTargetAsync);
        await Assert.That(TestValue.Required(replay.Targets)[2].Disposition).IsEqualTo("Deferred");
        await Assert.That(callbacks).IsEqualTo(3);
    }
}
