using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private static async Task<List<WorkflowUpdate>> CollectUpdatesAsync(IAsyncEnumerable<WorkflowUpdate> source)
    {
        var updates = new List<WorkflowUpdate>();
        await foreach (var update in source)
        {
            updates.Add(update);
        }

        return updates;
    }

    private static WorkflowRunIdentity IdentityOf(WorkflowStartReceipt receipt) =>
        new(receipt.Tenant, receipt.Scope, receipt.Generation, new(receipt.Workflow, receipt.Version), receipt.GraphDigest)
        {
            ActivationId = receipt.ActivationId,
        };

    private static async Task AppendObservationsAsync(IServiceProvider services, WorkflowRunIdentity run, int count)
    {
        await services.GetRequiredService<WorkflowTransactions>().ExecuteAsync(ExecutionTransaction.Resume, Guid.NewGuid(), null,
            async (context, ct) =>
            {
                for (int i = 0; i < count; i++)
                {
                    await using var insert = new Npgsql.NpgsqlCommand(
                        """
                        INSERT INTO bifrost_server.workflow_operator_event
                            (tenant, workflow_name, workflow_version, scope, action, actor, reason,
                             prior_generation, new_generation, revision, target_node, history_rev, history_key)
                        VALUES ($1, $2, $3, $4, 'Note', 'observer', 'private detail',
                                $5, $5, 1, 'dispatch', 1, nextval('bifrost_server.workflow_history_key'))
                        """,
                        context.Transaction.Connection,
                        context.Transaction);
                    insert.Parameters.AddWithValue(run.Tenant);
                    insert.Parameters.AddWithValue(run.Workflow.Name);
                    insert.Parameters.AddWithValue(run.Workflow.Version);
                    insert.Parameters.AddWithValue(run.Scope);
                    insert.Parameters.AddWithValue(run.Generation);
                    await insert.ExecuteNonQueryAsync(ct);
                }

                return true;
            });
    }

    [Test]
    public async Task TypedObservationBoundsPagesAndValidatesExclusiveCursors()
    {
        var service = Compile();
        await using var fixture = await Fixture.StartAsync(service: service, configureProducer: services => services.AddWorkflowHistory());
        await using var scope = fixture.OpenEffectScope();
        var services = scope.ServiceProvider;
        var client = RunClient(services, Guid.NewGuid().ToString("N"), observation: services.GetRequiredService<IRunObservation>());
        var accepted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(RunHandle(service), 1, "key");
        var run = accepted.Run;
        var identity = IdentityOf(accepted.Receipt);
        await AppendObservationsAsync(services, identity, 255);

        foreach (int limit in new[] { 0, 257 })
        {
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => CollectUpdatesAsync(run.ReadHistoryAsync(limit: limit)));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => CollectUpdatesAsync(run.WatchAsync(pageSize: limit)));
        }

        foreach (int limit in new[] { 1, 100, 256 })
        {
            var page = await CollectUpdatesAsync(run.ReadHistoryAsync(limit: limit));
            await Assert.That(page.Count).IsEqualTo(limit);
            await Assert.That(page[0].Kind).IsEqualTo("WorkflowStarted");
            await Assert.That(page[^1].Cursor).IsEqualTo(new WorkflowCursor(run.Id, limit));
            var next = await CollectUpdatesAsync(run.ReadHistoryAsync(page[^1].Cursor, 1));
            await Assert.That(next.Single().Cursor.Sequence).IsEqualTo(limit + 1L);
            await Assert.That(next[0].Kind).IsEqualTo(limit == 1 ? "StepDispatched" : "OperatorNote");
            await Assert.That(next[0].ToString().Contains("private detail", StringComparison.Ordinal)).IsFalse();
        }

        await Assert.That((await CollectUpdatesAsync(run.ReadHistoryAsync())).Count).IsEqualTo(100);
        await Assert.That(await CollectUpdatesAsync(run.ReadHistoryAsync(new(run.Id, 257)))).IsEmpty();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => CollectUpdatesAsync(run.ReadHistoryAsync(new(run.Id, -1))));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => CollectUpdatesAsync(run.ReadHistoryAsync(new(run.Id, 258))));
        await Assert.ThrowsAsync<ArgumentException>(() => CollectUpdatesAsync(run.ReadHistoryAsync(new(new("foreign"), 1))));
    }

    [Test]
    public async Task TypedObservationResumesAtHandoffAndDrainsThroughTheLastCommittedPage()
    {
        var service = Compile();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await using var fixture = await Fixture.StartAsync(service: service, configureProducer: services => services.AddWorkflowHistory());
        await using var scope = fixture.OpenEffectScope();
        var services = scope.ServiceProvider;
        string tenant = Guid.NewGuid().ToString("N");
        int pages = 0;
        var client = RunClient(services, tenant, (_, _, operation, _) =>
        {
            if (operation == RunOperation.Observe) pages++;
            return ValueTask.FromResult(true);
        }, observation: services.GetRequiredService<IRunObservation>());
        var accepted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(RunHandle(service), 1, "key");
        var run = accepted.Run;
        var identity = IdentityOf(accepted.Receipt);
        WorkflowCursor processed;
        await using (var watch = run.WatchAsync(pageSize: 1).GetAsyncEnumerator(timeout.Token))
        {
            await Assert.That(await watch.MoveNextAsync()).IsTrue();
            processed = watch.Current.Cursor;
            await AppendObservationsAsync(services, identity, 2);
            await Assert.That(pages).IsEqualTo(1);
            await Assert.That(await watch.MoveNextAsync()).IsTrue();
            await Assert.That(watch.Current.Cursor.Sequence).IsEqualTo(2L);
        }

        await run.RequestCancellationAsync(timeout.Token);
        await Assert.That(pages).IsEqualTo(2);
        await using var reconnect = fixture.OpenEffectScope();
        var fresh = RunClient(reconnect.ServiceProvider, tenant, observation: services.GetRequiredService<IRunObservation>());
        var resumed = await fresh.GetRunAsync(RunHandle(service), run.Id, timeout.Token);
        var updates = await CollectUpdatesAsync((resumed ?? throw new InvalidOperationException("Expected non-null value.")).WatchAsync(processed, 2, timeout.Token));
        await Assert.That(updates.Select(row => row.Cursor.Sequence).SequenceEqual([2L, 3L, 4L, 5L, 6L])).IsTrue();
        await Assert.That(updates[^2].Kind).IsEqualTo("CancellationRequested");
        await Assert.That(updates[^1].Kind).IsEqualTo("WorkflowCancelled");
    }

    [Test]
    public async Task TypedObservationRejectsDisabledUnknownAndExpiredPrefixes()
    {
        var service = Compile();
        await using var fixture = await Fixture.StartAsync(service: service);
        await using var scope = fixture.OpenEffectScope();
        var services = scope.ServiceProvider;
        string tenant = Guid.NewGuid().ToString("N");
        var client = RunClient(services, tenant, observation: services.GetService<IRunObservation>());
        var handle = RunHandle(service);
        var accepted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 1, "key");
        await Assert.ThrowsAsync<NotSupportedException>(() => CollectUpdatesAsync(accepted.Run.ReadHistoryAsync()));

        var identity = IdentityOf(accepted.Receipt);
        var runId = WorkflowRunDocument.Key(identity);
        await fixture.ExecuteEffectFixtureSqlAsync(
            "UPDATE bifrost_server.workflow_run SET derived_history = false WHERE run_id = $1",
            runId);
        var reader = new WorkflowRunObservation(new WorkflowHistoryReader(fixture.Documents));
        var late = await RunClient(services, tenant, observation: reader).GetRunAsync(handle, accepted.Run.Id);
        await Assert.ThrowsAsync<NotSupportedException>(() => CollectUpdatesAsync((late ?? throw new InvalidOperationException("Expected non-null value.")).ReadHistoryAsync()));
        await fixture.ExecuteEffectFixtureSqlAsync(
            """
            INSERT INTO bifrost_server.workflow_history
                (run_id, sequence, service_schema, tenant, scope, generation, kind, node_key, occurred_at, occurrence_id, attempt, detail)
            VALUES ($1, 3, $2, $3, $4, $5, 'WorkerReserved', 'dispatch', clock_timestamp(), $6, 1, NULL)
            """,
            runId,
            fixture.Documents.SchemaName,
            identity.Tenant,
            identity.Scope,
            identity.Generation,
            Guid.NewGuid());

        await Assert.ThrowsAsync<WorkflowHistoryGapException>(() => CollectUpdatesAsync(late!.ReadHistoryAsync()));
        await Assert.ThrowsAsync<WorkflowHistoryGapException>(() => CollectUpdatesAsync(late!.WatchAsync(new(late.Id, 1))));
    }

    [Test]
    public async Task TypedObservationRejectsInternalSequenceGapsBeforeYieldingAnIncompletePage()
    {
        var service = Compile();
        await using var fixture = await Fixture.StartAsync(service: service, configureProducer: services => services.AddWorkflowHistory());
        await using var scope = fixture.OpenEffectScope();
        var services = scope.ServiceProvider;
        var client = RunClient(services, Guid.NewGuid().ToString("N"), observation: services.GetRequiredService<IRunObservation>());
        var accepted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(RunHandle(service), 1, "key");
        var identity = IdentityOf(accepted.Receipt);
        var runId = WorkflowRunDocument.Key(identity);
        await fixture.ExecuteEffectFixtureSqlAsync(
            "UPDATE bifrost_server.workflow_run SET derived_history = false WHERE run_id = $1",
            runId);
        await fixture.ExecuteEffectFixtureSqlAsync(
            """
            INSERT INTO bifrost_server.workflow_history
                (run_id, sequence, service_schema, tenant, scope, generation, kind, node_key, occurred_at, occurrence_id, attempt, detail)
            VALUES ($1, 1, $2, $3, $4, $5, 'WorkflowStarted', 'dispatch', clock_timestamp(), $6, NULL, NULL),
                   ($1, 3, $2, $3, $4, $5, 'WorkerReserved', 'dispatch', clock_timestamp(), $7, 1, NULL)
            """,
            runId,
            fixture.Documents.SchemaName,
            identity.Tenant,
            identity.Scope,
            identity.Generation,
            Guid.NewGuid(),
            Guid.NewGuid());

        await using var stream = accepted.Run.WatchAsync().GetAsyncEnumerator();
        await Assert.ThrowsAsync<WorkflowHistoryGapException>(() => stream.MoveNextAsync().AsTask());
        await Assert.ThrowsAsync<WorkflowHistoryGapException>(() =>
            CollectUpdatesAsync(accepted.Run.ReadHistoryAsync(new(accepted.Run.Id, 2))));
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task TypedObservationReauthorizesAfterIdleAndCancelsOnlyTheObserver(bool revoke)
    {
        var service = Compile();
        await using var fixture = await Fixture.StartAsync(service: service, configureProducer: services => services.AddWorkflowHistory());
        await using var scope = fixture.OpenEffectScope();
        var services = scope.ServiceProvider;
        var idle = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var delays = new List<double>();
        var reader = new WorkflowRunObservation(services.GetRequiredService<WorkflowHistoryReader>())
        {
            DelayAsync = (delay, token) =>
            {
                delays.Add(delay.TotalMilliseconds);
                if (delays.Count < 8) return Task.CompletedTask;
                idle.TrySetResult();
                return release.Task.WaitAsync(token);
            },
        };
        bool allowed = true;
        int observations = 0;
        var client = RunClient(services, Guid.NewGuid().ToString("N"), (_, _, operation, _) =>
        {
            if (operation != RunOperation.Observe) return ValueTask.FromResult(true);
            observations++;
            return ValueTask.FromResult(allowed);
        }, observation: reader);
        var accepted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(RunHandle(service), 1, "key");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await using var watch = accepted.Run.WatchAsync().GetAsyncEnumerator(timeout.Token);
        await Assert.That(await watch.MoveNextAsync()).IsTrue();
        await Assert.That(await watch.MoveNextAsync()).IsTrue();
        var pending = watch.MoveNextAsync().AsTask();
        await idle.Task.WaitAsync(timeout.Token);
        await Assert.That(delays.SequenceEqual([25, 50, 100, 200, 400, 800, 1000, 1000])).IsTrue();
        if (revoke)
        {
            allowed = false;
            release.SetResult();
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => pending.WaitAsync(TimeSpan.FromSeconds(10)));
            await Assert.That(observations).IsEqualTo(10);
        }
        else
        {
            await timeout.CancelAsync();
            await Assert.ThrowsAsync<TaskCanceledException>(() => pending.WaitAsync(TimeSpan.FromSeconds(10)));
            await Assert.That(observations).IsEqualTo(9);
        }

        await Assert.That((await accepted.Run.GetSnapshotAsync()).Completion).IsNull();
    }

    [Test]
    public async Task TypedObservationFollowsAnIdleCursorThroughSupersession()
    {
        var service = Compile();
        await using var fixture = await Fixture.StartAsync(service: service, configureProducer: services => services.AddWorkflowHistory());
        await using var scope = fixture.OpenEffectScope();
        var services = scope.ServiceProvider;
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var idle = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reader = new WorkflowRunObservation(services.GetRequiredService<WorkflowHistoryReader>())
        {
            DelayAsync = (_, token) =>
            {
                idle.TrySetResult();
                return release.Task.WaitAsync(token);
            },
        };
        var client = RunClient(services, Guid.NewGuid().ToString("N"), observation: reader);
        var handle = RunHandle(service);
        var first = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 1, "head-a");
        var identity = IdentityOf(first.Receipt);
        var pending = CollectUpdatesAsync(first.Run.WatchAsync(new(first.Run.Id, 2), cancellationToken: timeout.Token));
        await idle.Task.WaitAsync(timeout.Token);
        await AppendObservationsAsync(services, identity, 1);
        var second = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 2, "head-b");
        release.SetResult();
        var observed = await pending;
        await Assert.That(observed.Select(update => update.Cursor.Sequence).SequenceEqual([3L, 4L])).IsTrue();
        await Assert.That(observed.All(update => update.Cursor.RunId == first.Run.Id)).IsTrue();
        await Assert.That(observed[^1].Kind).IsEqualTo("WorkflowSuperseded");
        await Assert.That((await second.Run.GetSnapshotAsync()).Completion).IsNull();
    }
}
