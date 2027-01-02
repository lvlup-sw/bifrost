using System.Net.Http.Headers;

using Bifrost.Contracts;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Wolverine;
using Microsoft.Data.Sqlite;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task WolverineApprovedInvoiceReopensItsOriginalReviewAfterRestart(bool prune)
    {
        using var timeout = new CancellationTokenSource(ProducerProcessDeadline);
        var ct = timeout.Token;
        var compiled = Compile(approvalFirst: true, jobName: "send-invoice");
        await using var fixture = await Fixture.StartAsync(service: compiled,
            allocationLimits: new AllocationLimits { Pool = 1, PerTenant = 1, ReceiptRetention = TimeSpan.FromMicroseconds(1) });
        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(17), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
        var approval = (await fixture.ReadRunAsync(run)) ?? throw new InvalidOperationException("Expected non-null value.");
        var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "reviewer", true, new HashSet<string> { "review.accept" });
        var visit = (await fixture.Coordinator.DecideApprovalAsync(approval.Run, approval.CursorId ?? throw new InvalidOperationException("Expected non-null value."), decision, ct)).NextIntent ?? throw new InvalidOperationException("Expected non-null value.");
        await StageIssuedIntentAsync(fixture, visit);
        var request = ToWire(visit);
        int submits = 0;
        await using var app = await StartProducerAdmissionAsync(compiled, fixture, ct, (context, next) =>
        {
            if (context.Request.Path == "/bifrost/v1/jobs")
            {
                Interlocked.Increment(ref submits);
            }

            return next(context);
        });
        var scratch = Directory.CreateTempSubdirectory("bifrost-invoice-cli-");
        string dbFile = Path.Combine(scratch.FullName, "producer.sqlite");
        string requestFile = Path.Combine(scratch.FullName, "issued-invoice.json");
        var sqlite = new SqliteConnectionStringBuilder { DataSource = dbFile, Pooling = false }.ToString();
        try
        {
            await CreateLegacyPreviewDatabaseAsync(sqlite, ct);
            await File.WriteAllBytesAsync(requestFile, WireJson.Serialize(request), ct);
            var address = app.Urls.Single();
            var (workId, reviewRevision, checkNumber) = await StopDuringReviewAsync(address);

            var resolved = await fixture.Writer.DecideAsync(visit.Address, workId,
                new(Guid.NewGuid(), reviewRevision, "operator", "original send confirmed", new(AllocationOutcomeKind.Succeeded)),
                new(Schema, Json(17)), ct);
            await Assert.That(resolved.Status).IsEqualTo(OutcomeStatus.Applied);
            if (prune)
            {
                await Assert.That(await fixture.PruneReceiptAsync(run.Tenant, workId)).IsTrue();
            }

            using (var restarted = StartProducer("producer-fixture", "run", dbFile, address))
            {
                await VerifyRestartedInvoiceAsync(prune, ct, sqlite, workId, reviewRevision, checkNumber, resolved, restarted);
            }

            await WithApprovedInvoiceProducerAsync(sqlite, address, async services =>
            {
                await VerifyImmutableInvoiceAsync(ct, request, services);
            }, ct);
            await Assert.That(await ReadProducerSqliteAsync(sqlite, "SELECT count(*) FROM ApprovedInvoices", ct)).IsEqualTo(1L);
            await Assert.That(await ReadProducerSqliteAsync(sqlite, "SELECT count(*) FROM Documents", ct)).IsEqualTo(1L);
            await Assert.That(Volatile.Read(ref submits)).IsEqualTo(1);
        }
        finally
        {
            await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(app);
            scratch.Delete(recursive: true);
        }

        async Task<(Guid WorkId, long Revision, long CheckNumber)> StopDuringReviewAsync(string address)
        {
            using var producer = StartProducer("producer-fixture", "approve-invoice", dbFile, address, requestFile, "--foreground");
            var drained = DrainProducerOutputAsync(producer);
            try
            {
                await WaitForInvoiceAsync(sqlite, ApprovedInvoicePhase.Waiting, 0, ct);
                var receipt = (await fixture.FindReceiptAsync(visit)) ?? throw new InvalidOperationException("Expected non-null value.");
                var workId = receipt.WorkId;
                await Assert.That(await ReadProducerSqliteAsync(sqlite, "SELECT WorkId FROM ApprovedInvoices", ct))
                    .IsEqualTo(workId.ToString("N"));
                var lease = (await fixture.ClaimAsync(run.Tenant, workId)) ?? throw new InvalidOperationException("Expected non-null value.");
                var review = await fixture.Writer.CompleteAsync(visit.Address, workId, lease.LeaseId,
                    new(AllocationOutcomeKind.ReviewRequired, Reason: "verify invoice provider evidence"), cancellationToken: ct);
                var reviewRevision = (review.Receipt ?? throw new InvalidOperationException("Expected non-null value.")).Revision;
                var checkNumber = await WaitForInvoiceAsync(sqlite, ApprovedInvoicePhase.Review, reviewRevision, ct);
                return (workId, reviewRevision, checkNumber);
            }
            finally
            {
                await KillProducerAsync(producer);
                await drained;
            }
        }

        static async ValueTask VerifyRestartedInvoiceAsync(
            bool prune,
            CancellationToken ct,
            string sqlite,
            Guid workId,
            long reviewRevision,
            long checkNumber,
            OutcomeResult resolved,
            System.Diagnostics.Process restarted)
        {
            var drained = DrainProducerOutputAsync(restarted);
            try
            {
                var phase = prune ? ApprovedInvoicePhase.Review : ApprovedInvoicePhase.Sent;
                long revision = prune ? reviewRevision : TestValue.Required(resolved.Receipt).Revision;
                await WaitForInvoiceAsync(sqlite, phase, revision, ct, checkNumber + 1);
                await Assert.That(await ReadProducerSqliteAsync(sqlite, "SELECT WorkId FROM ApprovedInvoices", ct))
                    .IsEqualTo(workId.ToString("N"));
            }
            finally
            {
                await KillProducerAsync(restarted);
                await drained;
            }
        }

        static async ValueTask VerifyImmutableInvoiceAsync(
            CancellationToken ct,
            JobRequestV1 request,
            IServiceProvider services)
        {
            await ApprovedInvoiceProducer.EnqueueAsync(services, request, ct);
            var changed = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                ApprovedInvoiceProducer.EnqueueAsync(services, request with { Input = Json(18) }, ct));
            await Assert.That(changed!.Message).Contains("different immutable request");
        }
    }

    private static async Task WithApprovedInvoiceProducerAsync(
        string sqlite, string serviceUrl, Func<IServiceProvider, Task> action, CancellationToken ct)
    {
        using var http = new HttpClient { BaseAddress = new Uri(serviceUrl) };
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "producer-fixture");
        var host = await SqliteOutboxProducer.BuildAsync(sqlite, http, ct);
        await using var owner = (IAsyncDisposable)host;
        await host.StartAsync(ct);
        try
        {
            await action(host.Services);
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    private static async Task<long> WaitForInvoiceAsync(string sqlite, ApprovedInvoicePhase phase, long revision, CancellationToken ct,
        long minimumCheck = 0)
    {
        long found = 0;
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                if (!(await ReadProducerSqliteAsync(sqlite, "SELECT count(*) FROM sqlite_master WHERE name = 'ApprovedInvoices'", token) is 1L &&
                    await ReadProducerSqliteAsync(sqlite, "SELECT CheckNumber FROM ApprovedInvoices WHERE Phase = " +
                        FormattableString.Invariant($"{(int)phase} AND Revision = {revision} AND CheckNumber >= {minimumCheck}"), token)
                        is long checkNumber))
                {
                    return false;
                }

                found = checkNumber;
                return true;
            },
            TimeSpan.FromMinutes(1),
            ct);
        return found;
    }

    private static async Task CreateLegacyPreviewDatabaseAsync(string sqlite, CancellationToken ct)
    {
        await using var connection = new SqliteConnection(sqlite);
        await connection.OpenAsync(ct);
        await using var command = connection.CreateCommand();
        command.CommandText = """
            CREATE TABLE Documents (InvocationId TEXT NOT NULL PRIMARY KEY, Request BLOB NOT NULL, WorkId TEXT);
            INSERT INTO Documents (InvocationId, Request) VALUES ('existing-preview', X'7B7D');
            """;
        await command.ExecuteNonQueryAsync(ct);
    }
}
