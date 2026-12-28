using System.Xml.Linq;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Postgres;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    [Test]
    [Property("Consumer", "50")]
    public async Task LongPollSkipsMissedTicks()
    {
        var address = Environment.GetEnvironmentVariable("BIFROST_ELASTICMQ_URL");
        if (string.IsNullOrEmpty(address))
        {
            Skip.Test("Provide a disposable loopback ElasticMQ endpoint.");
        }

        var endpoint = new Uri(address!);
        if (!endpoint.IsLoopback) throw new InvalidOperationException("Only local test queues are supported.");
        using var http = new HttpClient { BaseAddress = endpoint };
        var name = "poll-" + Guid.NewGuid().ToString("N");
        async Task<XElement> SendAsync(string action, string? field = null, string? value = null)
        {
            var fields = new Dictionary<string, string> { ["Action"] = action, ["Version"] = "2012-11-05" };
            if (field is not null) fields[field] = value ?? throw new InvalidOperationException("Expected non-null value.");
            using var form = new FormUrlEncodedContent(fields);
            using var response = await http.PostAsync(action == "CreateQueue" ? "/" : "/000000000000/" + name, form);
            response.EnsureSuccessStatusCode();
            return XElement.Parse(await response.Content.ReadAsStringAsync());
        }

        await using var source = DataSource();
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var fixture = KeyedScheduleFixture.Create(now, "poll");
        var spec = Recurring(fixture, "poll", ScheduleOverlapPolicy.SkipIfActive, TimeSpan.FromSeconds(30));
        await journal.RegisterAsync(spec);
        var first = (await journal.ReadDueAsync(fixture.ServiceKey, now.AddMinutes(2), 1)).Single();
        now = first.DueAt;
        await journal.ReconcileAsync(first, now);
        var owner = (await journal.ClaimAsync(fixture.ServiceKey, now, Lease)) ?? throw new InvalidOperationException("Expected non-null value.");
        var admitted = await fixture.Bindings.DeliverAsync(journal, owner, now, Lease);
        var work = ((admitted ?? throw new InvalidOperationException("Expected non-null value.")).Receipt ?? throw new InvalidOperationException("Expected non-null value.")).WorkId;
        var allocator = new PostgresAllocator();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
        var connection = connectionScope.Connection;
        await using var tx = await connection.BeginTransactionAsync();
        var lease = await allocator.ClaimAsync(tx, fixture.Tenant, work, TimeSpan.FromMinutes(1));
        await FencedCommit.CommitOnceAsync(tx);
        await SendAsync("CreateQueue", "QueueName", name);
        try
        {
            var receive = SendAsync("ReceiveMessage", "WaitTimeSeconds", "20");
            var peer = new PostgresWorkflowScheduleJournal(source);
            for (var i = 0; i < 20; i++)
            {
                now = now.AddSeconds(30);
                await peer.ReconcileDueAsync(fixture.ServiceKey, now, 1);
                await Assert.That(await peer.ClaimAsync(fixture.ServiceKey, now, Lease)).IsNull();
            }

            await Assert.That(receive.IsCompleted).IsFalse();
            await SendAsync("SendMessage", "MessageBody", "finish");
            var result = await receive;
            await Assert.That(result.Descendants().Single(x => x.Name.LocalName == "Body").Value).IsEqualTo("finish");
            await SendAsync("DeleteMessage", "ReceiptHandle", result.Descendants().Single(x => x.Name.LocalName == "ReceiptHandle").Value);
            await using var finish = await connection.BeginTransactionAsync();
            var outcome = await allocator.CompleteAsync(finish, fixture.Tenant, work, (lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId, new(AllocationOutcomeKind.Succeeded, "{}"));
            await Assert.That(outcome.Status).IsEqualTo(OutcomeStatus.Applied);
            await FencedCommit.CommitOnceAsync(finish);
            await peer.ReconcileDueAsync(fixture.ServiceKey, now, 1);
            await Assert.That(await peer.ClaimAsync(fixture.ServiceKey, now, Lease)).IsNull();
            var history = await peer.ReadHistoryAsync(spec.Scope);
            await Assert.That(history.Occurrences.Count(item => item.Reason == "OverlapSkipped")).IsEqualTo(20);
            now = now.AddSeconds(30);
            await peer.ReconcileDueAsync(fixture.ServiceKey, now, 1);
            await Assert.That(TestValue.Required(await peer.ClaimAsync(fixture.ServiceKey, now, Lease)).Occurrence.NominalAt).IsEqualTo(now);
        }
        finally
        {
            await SendAsync("DeleteQueue");
        }
    }
}
