using System.Data;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Services;
using Microsoft.Extensions.DependencyInjection;

using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task CallerOwnedAdmissionCommitsAndRollsBackWithTheCallersRecord()
    {
        await using var fixture = await Fixture.StartAsync();
        var run = fixture.NewRun();
        var intent = (await fixture.StageDispatchAsync(run, Json(31), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)))) ?? throw new InvalidOperationException("Expected non-null value.");
        var request = ToWire(intent);
        var producer = new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "producer" };
        var admission = fixture.CallerTransactionAdmission;
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
        var connection = connectionScope.Connection;
        await using (var create = new NpgsqlCommand("CREATE TEMP TABLE domain_record(id uuid PRIMARY KEY, work_id text)", connection))
        {
            await create.ExecuteNonQueryAsync();
        }

        await using (var rolledBack = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            var staged = await admission.SubmitAsync(rolledBack, producer, request);
            await Assert.That(staged.Admission.Disposition).IsEqualTo(RemoteJobAdmissionDisposition.Admitted);
            await InsertDomainRecordAsync(rolledBack, intent.InvocationId, (staged.Admission.Receipt ?? throw new InvalidOperationException("Expected non-null value.")).WorkId);
            await Assert.That((await fixture.Remote.FindReceiptAsync(producer, request)).Receipt).IsNull();
            await rolledBack.RollbackAsync();
        }

        await Assert.That((await fixture.Remote.FindReceiptAsync(producer, request)).Receipt).IsNull();
        await Assert.That(((await fixture.ReadVisitAsync(intent.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.")).Visit.WorkId).IsNull();
        await Assert.That(await CountDomainRecordsAsync(connection)).IsEqualTo(0L);

        ReceiptV1 receipt;
        await using (var committed = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            var staged = await admission.SubmitAsync(committed, producer, request);
            await Assert.That(staged.Admission.Disposition).IsEqualTo(RemoteJobAdmissionDisposition.Admitted);
            receipt = TestValue.Required(staged.Admission.Receipt);
            await InsertDomainRecordAsync(committed, intent.InvocationId, receipt.WorkId);
            await FencedCommit.CommitOnceAsync(committed);
            await staged.Commit.AfterCommitAsync();
            await staged.Commit.AfterCommitAsync();
        }

        await Assert.That(await CountDomainRecordsAsync(connection)).IsEqualTo(1L);
        await Assert.That((await fixture.Remote.FindReceiptAsync(producer, request)).Receipt).IsEqualTo(receipt);
        var visit = TestValue.Required(await fixture.ReadVisitAsync(intent.InvocationId));
        await Assert.That(TestValue.Required(visit.Visit.WorkId).ToString("N")).IsEqualTo(receipt.WorkId);
        var replay = await fixture.Remote.SubmitAsync(producer, request);
        await Assert.That(replay.Disposition).IsEqualTo(RemoteJobAdmissionDisposition.Existing);
        await Assert.That(replay.Receipt).IsEqualTo(receipt);

        await using (var again = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            var staged = await admission.SubmitAsync(again, producer, request);
            await Assert.That(staged.Admission.Disposition).IsEqualTo(RemoteJobAdmissionDisposition.Existing);
            await Assert.That(staged.Admission.Receipt).IsEqualTo(receipt);
            var conflict = await admission.SubmitAsync(again, producer, request with { Input = Json(32) });
            await Assert.That(conflict.Admission.Disposition).IsEqualTo(RemoteJobAdmissionDisposition.Conflict);
            await FencedCommit.CommitOnceAsync(again);
        }

        await using var serializable = await connection.BeginTransactionAsync(IsolationLevel.Serializable);
        var other = (await fixture.StageDispatchAsync(fixture.NewRun(), Json(33), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)))) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await admission.SubmitAsync(serializable, new RemoteJobPrincipal { TenantId = other.Run.Tenant, ActorId = "producer" }, ToWire(other)));
    }

    [Test]
    public async Task TypedCallerOwnedAdmissionAppliesTheJobInputRules()
    {
        var compiled = Compile();
        var declared = compiled.Dispatcher.Jobs.Single();
        var key = new JobKeyV1(compiled.Dispatcher.Header.ServiceKey, declared.Key.Name, declared.Key.Version);
        var input = RemoteJobInput.Create(key, declared.InputSchema, FixtureFairnessJson.Default.Int32, value => value >= 1);
        await using var fixture = await Fixture.StartAsync(service: compiled, typedInput: input,
            allocationLimits: new() { Pool = 4, PerTenant = 4, MaximumAdmissionWindow = TimeSpan.FromMinutes(10), ReceiptRetention = TimeSpan.FromHours(1) });
        var typed = fixture.TypedCallerTransactionAdmission(key);
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var accepted = ToWire((await fixture.StageDispatchAsync(fixture.NewRun(), Json(27), window)) ?? throw new InvalidOperationException("Expected non-null value."));
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);

        var invalid = await typed.SubmitAsync(transaction, new RemoteJobPrincipal { TenantId = accepted.TenantId, ActorId = "producer" }, accepted with { Input = Json(-1) });
        await Assert.That(invalid.Admission.Disposition).IsEqualTo(RemoteJobAdmissionDisposition.InvalidPayload);
        var wrongVersion = await typed.SubmitAsync(transaction, new RemoteJobPrincipal { TenantId = accepted.TenantId, ActorId = "producer" },
            accepted with { Job = accepted.Job with { Version = 2 } });
        await Assert.That(wrongVersion.Admission.Disposition).IsEqualTo(RemoteJobAdmissionDisposition.NotFound);
        var admitted = await typed.SubmitAsync(transaction, new RemoteJobPrincipal { TenantId = accepted.TenantId, ActorId = "producer" }, accepted);
        await Assert.That(admitted.Admission.Disposition).IsEqualTo(RemoteJobAdmissionDisposition.Admitted);
        await FencedCommit.CommitOnceAsync(transaction);
        await admitted.Commit.AfterCommitAsync();
        await Assert.That((await fixture.TypedAdmission(key).FindReceiptAsync(new RemoteJobPrincipal { TenantId = accepted.TenantId, ActorId = "producer" }, accepted)).Receipt)
            .IsEqualTo(admitted.Admission.Receipt);
    }

    [Test]
    public async Task CallerOwnedWorkflowStartCommitsAndRollsBackWithTheCallersRecord()
    {
        var compiled = Compile();
        var declared = compiled.Coordinator.Workflows.First();
        var handle = new WorkflowHandle<int>(
            compiled.Coordinator.Header.ServiceKey,
            declared.Key.Name,
            declared.Key.Version,
            declared.StateSchema);
        var policy = new ProducerPolicy();
        string tenant = "flow-" + Guid.NewGuid().ToString("N");
        await using var fixture = await Fixture.StartAsync(service: compiled, configureProducer: services =>
        {
            services.AddSingleton<IDurableWorkflowStartPolicy>(policy);
            services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" });
            services.AddDurableWorkflowStarts(JsonSerializerOptions.Web);
        });
        await using var scope = fixture.OpenEffectScope();
        var client = scope.ServiceProvider.GetRequiredService<DurableWorkflowClient>();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
        var connection = connectionScope.Connection;
        await using (var create = new NpgsqlCommand("CREATE TEMP TABLE workflow_domain_record(id uuid PRIMARY KEY, scope text)", connection))
        {
            await create.ExecuteNonQueryAsync();
        }

        await using (var rolledBack = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            var staged = await client.StartWorkflowAsync(handle, 41, "caller-tx-start-1", rolledBack);
            var firstAccepted = (WorkflowStartResult.Accepted)staged.Result;
            await Assert.That(firstAccepted.Replayed).IsFalse();
            await using var insert = new NpgsqlCommand("INSERT INTO workflow_domain_record VALUES ($1, $2)", connection, rolledBack);
            PgParamBuilder.For(insert.Parameters)
                .Uuid(Guid.NewGuid())
                .Text(firstAccepted.Receipt.Scope);
            await insert.ExecuteNonQueryAsync();
            await rolledBack.RollbackAsync();
        }

        await using (var countCmd = new NpgsqlCommand("SELECT count(*) FROM workflow_domain_record", connection))
        {
            await Assert.That((long)((await countCmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo(0L);
        }

        WorkflowStartReceipt committedReceipt;
        await using (var committed = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            var staged = await client.StartWorkflowAsync(handle, 41, "caller-tx-start-1", committed);
            var accepted = (WorkflowStartResult.Accepted)staged.Result;
            await Assert.That(accepted.Replayed).IsFalse();
            committedReceipt = accepted.Receipt;
            await using var insert = new NpgsqlCommand("INSERT INTO workflow_domain_record VALUES ($1, $2)", connection, committed);
            PgParamBuilder.For(insert.Parameters)
                .Uuid(Guid.NewGuid())
                .Text(committedReceipt.Scope);
            await insert.ExecuteNonQueryAsync();
            await FencedCommit.CommitOnceAsync(committed);
            await staged.Commit.AfterCommitAsync();
        }

        var replay = (WorkflowStartResult.Accepted)await client.StartWorkflowAsync(handle, 41, "caller-tx-start-1");
        await Assert.That(replay.Replayed).IsTrue();
        await Assert.That(replay.Receipt).IsEqualTo(committedReceipt);
    }

    private static async Task InsertDomainRecordAsync(NpgsqlTransaction transaction, Guid id, string workId)
    {
        await using var insert = new NpgsqlCommand("INSERT INTO domain_record VALUES ($1, $2)", transaction.Connection, transaction);
        PgParamBuilder.For(insert.Parameters)
            .Uuid(id)
            .Text(workId);
        await insert.ExecuteNonQueryAsync();
    }

    private static async Task<long> CountDomainRecordsAsync(NpgsqlConnection connection)
    {
        await using var count = new NpgsqlCommand("SELECT count(*) FROM domain_record", connection);
        return (long)((await count.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }
}
