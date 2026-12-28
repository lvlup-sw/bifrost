using Bifrost.Contracts;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;

using Npgsql;

using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using TUnit.Assertions.Enums;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task TransactionalAdmissionKeepsAllWritesInvisibleUntilCommit()
    {
        var pause = new AdmissionCommitPause();
        await using var app = await TransactionalAdmissionFixture.StartAsync(observer: pause);
        const string delivery = "visibility";
        var fence = await app.ReserveAsync(delivery);
        await using var scope = app.Fixture.OpenEffectScope();

        ReceiptV1? pending = null;
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(20)));
        var attempt = app.SubmitAsync(scope.ServiceProvider, delivery, async (tx, receipt, ct) =>
        {
            pending = receipt;
            return await app.StageAsync(tx, receipt, fence, ct);
        }, cancellationToken: timeout.Token);
        try
        {
            await pause.Entered.Task.WaitAsync(timeout.Token);
            await app.AssertCountsAsync(remaining: 1, converted: 0, pinned: 0, work: 0);
            await Assert.That(await app.Fixture.ReadVisitAsync(Guid.Parse(TestValue.Required(pending).InvocationId))).IsNull();
            await Assert.That(await app.Fixture.ClaimAsync(app.Principal.TenantId, Guid.Parse(pending.WorkId))).IsNull();
            await Assert.That(await app.RecoverAsync(scope.ServiceProvider, delivery)).IsEqualTo(new JobStartResult.Rejected(JobStartFailure.NotFound));
        }
        finally
        {
            pause.Release.SetResult();
        }

        await Task.WhenAny(attempt);
        await Assert.That(attempt.Exception?.InnerException).IsTypeOf<FixtureFault>();
        await app.AssertCountsAsync(remaining: 1, converted: 0, pinned: 0, work: 0);
        await Assert.That(await app.Fixture.ReadVisitAsync(Guid.Parse(pending!.InvocationId))).IsNull();
        await Assert.That(await app.Fixture.ClaimAsync(app.Principal.TenantId, Guid.Parse(pending.WorkId))).IsNull();
        await Assert.That(await app.RecoverAsync(scope.ServiceProvider, delivery)).IsEqualTo(new JobStartResult.Rejected(JobStartFailure.NotFound));

        await Assert.ThrowsAsync<PostgresException>(() => app.SubmitAsync(scope.ServiceProvider, delivery, async (tx, receipt, ct) =>
        {
            await app.StageAsync(tx, receipt, fence, ct);
            await app.FailWriteAsync(tx, ct);
            return null;
        }));
        await app.AssertCountsAsync(remaining: 1, converted: 0, pinned: 0, work: 0);
        await Assert.That(await app.RecoverAsync(scope.ServiceProvider, delivery)).IsEqualTo(new JobStartResult.Rejected(JobStartFailure.NotFound));

        var accepted = (JobStartResult.Accepted)await app.SubmitAsync(scope.ServiceProvider, delivery, fence);
        await app.AssertCommittedAsync(scope.ServiceProvider, delivery, accepted);
        await app.AssertCountsAsync(remaining: 0, converted: 1, pinned: 1, work: 1);
        await Assert.That(await app.Fixture.ClaimAsync(app.Principal.TenantId, Guid.Parse(accepted.Receipt.WorkId))).IsNotNull();
    }

    [Test]
    public async Task TransactionalAdmissionRunsOneEffectForDuplicateAndConflictingRequests()
    {
        await using var app = await TransactionalAdmissionFixture.StartAsync(poolCapacity: 1);
        const string delivery = "duplicate";
        var fence = await app.ReserveAsync(delivery);
        await app.ReserveAsync("extra");
        await using var first = app.Fixture.OpenEffectScope();
        await using var second = app.Fixture.OpenEffectScope();
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(20)));
        var staged = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var firstStart = app.SubmitAsync(first.ServiceProvider, delivery, async (tx, receipt, ct) =>
        {
            var rejected = await app.StageAsync(tx, receipt, fence, ct);
            staged.SetResult(tx.Connection!.ProcessID);
            await release.Task.WaitAsync(ct);
            return rejected;
        }, cancellationToken: timeout.Token);

        int effects = 0;
        ValueTask<JobStartResult.Rejected?> RecordUnexpectedEffect(NpgsqlTransaction tx, ReceiptV1 receipt, CancellationToken ct)
        {
            Interlocked.Increment(ref effects);
            return app.StageAsync(tx, receipt, fence, ct);
        }

        var frames = new List<long[]>();
        Task<JobStartResult> duplicate;
        try
        {
            int blockingProducer = await staged.Task.WaitAsync(timeout.Token);
            duplicate = app.SubmitAsync(second.ServiceProvider, delivery, RecordUnexpectedEffect, cancellationToken: timeout.Token);
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async _ => await app.Fixture.ExecuteEffectFixtureSqlAsync(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))", blockingProducer) is not false,
                TimeSpan.FromSeconds(30),
                timeout.Token);

            if (RuntimeObservations.Directory is not null) frames.Add(await app.CountsAsync());
        }
        finally
        {
            release.SetResult();
        }

        var accepted = (JobStartResult.Accepted)await firstStart;
        var replay = (JobStartResult.Accepted)await duplicate;
        await Assert.That(accepted.Replayed).IsFalse();
        await Assert.That(replay).IsEqualTo(new JobStartResult.Accepted(accepted.Receipt, true));
        if (RuntimeObservations.Directory is not null) frames.Add(await app.CountsAsync());
        await Assert.That(await app.SubmitAsync(second.ServiceProvider, delivery, RecordUnexpectedEffect, input: 8))
            .IsEqualTo(new JobStartResult.Rejected(JobStartFailure.Conflict));
        await Assert.That(await app.SubmitAsync(second.ServiceProvider, "extra", RecordUnexpectedEffect, input: -1))
            .IsEqualTo(new JobStartResult.Rejected(JobStartFailure.InvalidRequest));
        await Assert.That(await app.SubmitAsync(second.ServiceProvider, "extra", RecordUnexpectedEffect))
            .IsEqualTo(new JobStartResult.Rejected(JobStartFailure.Full));
        if (RuntimeObservations.Directory is not null)
        {
            frames.Add(await app.CountsAsync());
            RuntimeObservations.Save("admission", frames);
        }

        await Assert.That(effects).IsEqualTo(0);
        await app.AssertCountsAsync(remaining: 0, converted: 1, pinned: 1, work: 1);
    }

    [Test]
    public async Task TransactionalAdmissionRollsBackWorkWhenTheApplicationFenceWasReplaced()
    {
        await using var app = await TransactionalAdmissionFixture.StartAsync();
        const string delivery = "reclaimed";
        var stale = await app.ReserveAsync(delivery, expired: true);
        var replacement = await app.ReclaimAsync(delivery);
        await Assert.That(replacement).IsNotEqualTo(stale);
        await using var oldOwner = app.Fixture.OpenEffectScope();
        await using var newOwner = app.Fixture.OpenEffectScope();
        ReceiptV1? rolledBack = null;

        var rejected = await app.SubmitAsync(oldOwner.ServiceProvider, delivery, (tx, receipt, ct) =>
        {
            rolledBack = receipt;
            return app.StageAsync(tx, receipt, stale, ct);
        });
        await Assert.That(rejected).IsEqualTo(new JobStartResult.Rejected(JobStartFailure.Conflict));
        await app.AssertCountsAsync(remaining: 1, converted: 0, pinned: 0, work: 0);
        await Assert.That(await app.RecoverAsync(oldOwner.ServiceProvider, delivery)).IsEqualTo(new JobStartResult.Rejected(JobStartFailure.NotFound));
        await Assert.That(await app.Fixture.ClaimAsync(app.Principal.TenantId, Guid.Parse(TestValue.Required(rolledBack).WorkId))).IsNull();

        var accepted = (JobStartResult.Accepted)await app.SubmitAsync(newOwner.ServiceProvider, delivery, replacement);
        await app.AssertCommittedAsync(newOwner.ServiceProvider, delivery, accepted);
        await app.AssertCountsAsync(remaining: 0, converted: 1, pinned: 1, work: 1);
    }

    [Test]
    public async Task TransactionalAdmissionCommitsOneOfTwentyRequestsForOneApplicationSlot()
    {
        await using var app = await TransactionalAdmissionFixture.StartAsync(poolCapacity: 20);
        var deliveries = Enumerable.Range(0, 20).Select(i => $"delivery-{i}").ToArray();
        var fences = new Dictionary<string, Guid>();
        foreach (string delivery in deliveries)
        {
            fences.Add(delivery, await app.ReserveAsync(delivery));
        }

        int effects = 0;
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var producers = deliveries.Select(SubmitAsync).ToArray();
        start.SetResult();
        var decisions = await Task.WhenAll(producers);
        var accepted = decisions.OfType<JobStartResult.Accepted>().Single();
        await Assert.That(decisions.OfType<JobStartResult.Rejected>().Count(rejected => rejected.Reason == JobStartFailure.Full))
            .IsEqualTo(19);
        await Assert.That(effects).IsEqualTo(20);
        await app.AssertCountsAsync(remaining: 0, converted: 1, pinned: 1, work: 1);

        int downstreamCalls = 0;
        await using var reader = app.Fixture.OpenEffectScope();
        foreach (var delivery in deliveries)
        {
            var result = await app.RecoverAsync(reader.ServiceProvider, delivery);
            if (result is JobStartResult.Accepted runnable &&
                await app.Fixture.ClaimAsync(app.Principal.TenantId, Guid.Parse(runnable.Receipt.WorkId)) is not null)
            {
                ++downstreamCalls;
                await Assert.That(runnable.Receipt).IsEqualTo(accepted.Receipt);
            }
            else
            {
                await Assert.That(result).IsEqualTo(new JobStartResult.Rejected(JobStartFailure.NotFound));
            }
        }

        await Assert.That(downstreamCalls).IsEqualTo(1);

        async Task<JobStartResult> SubmitAsync(string delivery)
        {
            await using var producer = app.Fixture.OpenEffectScope();
            await start.Task.WaitAsync(timeout.Token);
            return await app.SubmitAsync(producer.ServiceProvider, delivery, (tx, receipt, ct) =>
            {
                Interlocked.Increment(ref effects);
                return app.StageAsync(tx, receipt, fences[delivery], ct);
            }, cancellationToken: timeout.Token);
        }
    }

    [Test]
    public async Task TransactionalAdmissionRecoversTheReceiptAfterTheResponseIsLost()
    {
        var loss = new ProducerResponseLoss();
        await using var app = await TransactionalAdmissionFixture.StartAsync(poolCapacity: 1, observer: loss);
        const string delivery = "lost-response";
        var fence = await app.ReserveAsync(delivery);
        await using var first = app.Fixture.OpenEffectScope();
        await using var retry = app.Fixture.OpenEffectScope();
        ReceiptV1? committed = null;
        int effects = 0;

        ValueTask<JobStartResult.Rejected?> StageAsync(NpgsqlTransaction tx, ReceiptV1 receipt, CancellationToken ct)
        {
            committed = receipt;
            ++effects;
            return app.StageAsync(tx, receipt, fence, ct);
        }

        loss.At = TransactionMoment.AfterCommit;
        await Assert.ThrowsAsync<FixtureFault>(() => app.SubmitAsync(first.ServiceProvider, delivery, StageAsync));
        var original = committed;
        var recovered = (JobStartResult.Accepted)await app.SubmitAsync(retry.ServiceProvider, delivery, StageAsync);
        await Assert.That(recovered).IsEqualTo(new JobStartResult.Accepted(original ?? throw new InvalidOperationException("Expected non-null value."), true));
        await Assert.That(effects).IsEqualTo(1);
        await app.AssertCommittedAsync(retry.ServiceProvider, delivery, recovered);
        await app.AssertCountsAsync(remaining: 0, converted: 1, pinned: 1, work: 1);
    }

    private sealed class AdmissionCommitPause : ITransactionObserver
    {
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask ReachAsync(TransactionCheckpoint checkpoint, CancellationToken cancellationToken = default)
        {
            if (!(checkpoint is { Transaction: ExecutionTransaction.Request, Moment: TransactionMoment.BeforeCommit } &&
                this.Entered.TrySetResult()))
            {
                return;
            }

            await this.Release.Task.WaitAsync(cancellationToken);
            throw new FixtureFault();
        }
    }

    private sealed class TransactionalAdmissionFixture(Fixture fixture, JobHandle<int, int> job, string schema) : IAsyncDisposable
    {
        public Fixture Fixture { get; } = fixture;
        public RemoteJobPrincipal Principal { get; } = new() { TenantId = schema, ActorId = "author" };

        public static async Task<TransactionalAdmissionFixture> StartAsync(int poolCapacity = 5, ITransactionObserver? observer = null)
        {
            var service = Service.Create("transactional-admission");
            var number = new Schema<int>(Schema);
            service.Job("execute", 1, number, number).In(service.Pool("logical")).Handler("durable.execute");
            var compiled = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
            var worker = compiled.Worker.Jobs.Single();
            var key = new JobKeyV1(compiled.Worker.Header.ServiceKey, worker.Key.Name, worker.Key.Version);
            var handle = new JobHandle<int, int>(key, worker.InputSchema, worker.ResultSchema);
            string schema = "app_admission_" + Guid.NewGuid().ToString("N");
            var fixture = await Fixture.StartAsync(service: compiled, allocationLimits: new AllocationLimits { Pool = poolCapacity, PerTenant = poolCapacity },
                transactionObserver: observer, configureProducer: services =>
                {
                    services.AddSingleton<IJobStartPolicy>(new ProducerPolicy());
                    services.AddSingleton(RemoteJobInput.Create(key, worker.InputSchema, FixtureFairnessJson.Default.Int32, i => i >= 0));
                    services.AddDurableJobStarts(compiled.JobsFor(ServiceRole.Worker));
                });

            await fixture.ExecuteEffectFixtureSqlAsync($"""
                CREATE SCHEMA {PgIdentifier.Quote(schema)};
                CREATE TABLE {PgIdentifier.Quote(schema)}.quota (remaining integer NOT NULL);
                INSERT INTO {PgIdentifier.Quote(schema)}.quota VALUES (1);
                CREATE TABLE {PgIdentifier.Quote(schema)}.reservation (delivery text PRIMARY KEY, fence uuid NOT NULL, expires_at timestamptz NOT NULL, work_id uuid);
                CREATE TABLE {PgIdentifier.Quote(schema)}.input (work_id uuid PRIMARY KEY, reference text NOT NULL);
                """);
            return new(fixture, handle, schema);
        }

        public async Task<Guid> ReserveAsync(string delivery, bool expired = false)
        {
            return (Guid)((await this.Fixture.ExecuteEffectFixtureSqlAsync($"""
                INSERT INTO {PgIdentifier.Quote(schema)}.reservation (delivery, fence, expires_at)
                VALUES ($1, gen_random_uuid(), clock_timestamp() + CASE WHEN $2 THEN interval '-1 hour' ELSE interval '1 hour' END)
                RETURNING fence
                """, delivery, expired)) ?? throw new InvalidOperationException("Expected non-null value."));
        }

        public async Task<Guid> ReclaimAsync(string delivery)
        {
            return (Guid)((await this.Fixture.ExecuteEffectFixtureSqlAsync($"""
                UPDATE {PgIdentifier.Quote(schema)}.reservation SET fence = gen_random_uuid(), expires_at = clock_timestamp() + interval '1 hour'
                WHERE delivery = $1 AND expires_at <= clock_timestamp() AND work_id IS NULL
                RETURNING fence
                """, delivery)) ?? throw new InvalidOperationException("Expected non-null value."));
        }

        public Task<JobStartResult> SubmitAsync(IServiceProvider producer, string delivery, Guid fence) =>
            this.SubmitAsync(producer, delivery, (tx, receipt, ct) => this.StageAsync(tx, receipt, fence, ct));

        public Task<JobStartResult> SubmitAsync(IServiceProvider producer, string delivery, PostgresJobAdmissionEffect effect, int input = 7,
            CancellationToken cancellationToken = default) =>
            producer.GetRequiredService<DurableStandaloneJobStore>().StartJobWithEffectAsync(this.Principal, job, input, delivery,
                FixtureFairnessJson.Default.Int32, effect, cancellationToken).AsTask();

        public ValueTask<JobStartResult> RecoverAsync(IServiceProvider producer, string delivery) =>
            producer.GetRequiredService<IStandaloneJobStore>().RecoverAsync(this.Principal, new(1, job.Key, delivery), default);

        public async ValueTask<JobStartResult.Rejected?> StageAsync(
            NpgsqlTransaction transaction, ReceiptV1 receipt, Guid fence, CancellationToken cancellationToken)
        {
            var work = Guid.Parse(receipt.WorkId);
            await using var reservation = new NpgsqlCommand($"""
                UPDATE {PgIdentifier.Quote(schema)}.reservation SET work_id = $3
                WHERE delivery = $1 AND fence = $2 AND expires_at > clock_timestamp() AND work_id IS NULL
                RETURNING work_id
                """, transaction.Connection, transaction);
            PgParamBuilder.For(reservation.Parameters)
                .Text(receipt.OperationKey)
                .Uuid(fence)
                .Uuid(work);
            if (await reservation.ExecuteScalarAsync(cancellationToken) is null)
            {
                return new(JobStartFailure.Conflict);
            }

            await using var quota = new NpgsqlCommand($"""
                UPDATE {PgIdentifier.Quote(schema)}.quota SET remaining = remaining - 1 WHERE remaining > 0 RETURNING remaining
                """, transaction.Connection, transaction);
            if (await quota.ExecuteScalarAsync(cancellationToken) is null)
            {
                return new(JobStartFailure.Full);
            }

            await using var pin = new NpgsqlCommand($"""
                INSERT INTO {PgIdentifier.Quote(schema)}.input (work_id, reference) VALUES ($1, $2)
                """, transaction.Connection, transaction);
            PgParamBuilder.For(pin.Parameters)
                .Uuid(work)
                .Text("immutable/" + receipt.OperationKey);
            await pin.ExecuteNonQueryAsync(cancellationToken);
            return null;
        }

        public async Task FailWriteAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken)
        {
            await using var command = new NpgsqlCommand($"UPDATE {PgIdentifier.Quote(schema)}.quota SET remaining = NULL", transaction.Connection, transaction);
            await command.ExecuteNonQueryAsync(cancellationToken);
        }

        public async Task AssertCommittedAsync(IServiceProvider producer, string delivery, JobStartResult.Accepted accepted)
        {
            var work = Guid.Parse(accepted.Receipt.WorkId);
            var visit = await this.Fixture.ReadVisitAsync(Guid.Parse(accepted.Receipt.InvocationId));
            await Assert.That((visit ?? throw new InvalidOperationException("Expected non-null value.")).Visit.WorkId).IsEqualTo(work);
            var recovered = await this.RecoverAsync(producer, delivery);
            await Assert.That(recovered).IsEqualTo(new JobStartResult.Accepted(accepted.Receipt, true));
            var linked = await this.Fixture.ExecuteEffectFixtureSqlAsync($"""
                SELECT i.reference FROM {PgIdentifier.Quote(schema)}.reservation r JOIN {PgIdentifier.Quote(schema)}.input i USING (work_id)
                WHERE r.delivery = $1 AND r.work_id = $2
                """, delivery, work);
            await Assert.That(linked).IsEqualTo("immutable/" + delivery);
        }

        public async Task AssertCountsAsync(long remaining, long converted, long pinned, long work)
        {
            var counts = await this.CountsAsync();
            await Assert.That(counts).IsEquivalentTo(new[] { remaining, converted, pinned, work }, CollectionOrdering.Matching);
        }

        public async Task<long[]> CountsAsync()
        {
            var counts = (long[])((await this.Fixture.ExecuteEffectFixtureSqlAsync($"""
                SELECT ARRAY[
                    (SELECT remaining FROM {PgIdentifier.Quote(schema)}.quota),
                    (SELECT count(*) FROM {PgIdentifier.Quote(schema)}.reservation WHERE work_id IS NOT NULL),
                    (SELECT count(*) FROM {PgIdentifier.Quote(schema)}.input),
                    (SELECT count(*) FROM bifrost_allocation.intent WHERE tenant = $1 AND work_id IS NOT NULL)
                ]
                """, this.Principal.TenantId)) ?? throw new InvalidOperationException("Expected non-null value."));
            return counts;
        }

        public ValueTask DisposeAsync() => this.Fixture.DisposeAsync();
    }
}
