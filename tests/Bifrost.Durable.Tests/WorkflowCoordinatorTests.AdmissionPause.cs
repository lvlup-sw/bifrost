using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution.Continuation;

using Wolverine.Runtime;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    // Keep the dispatcher's unscoped activation write in the backup, then rewind all three scoped admissions.
    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task PausedAdmissionUsesTheRecoveredScopeAndOriginalDeadline()
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN")!);
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new EffectRevocationAuthority());
        var original = await gate.InitializeAsync($"paused-admission-{Guid.NewGuid():N}");
        await using var fixture = await Fixture.StartAsync(recovery: new(gate, original), dispatcherOnly: true);
        var restore = await ControlTimeAsync();
        var future = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var eligible = (await fixture.StageDispatchAsync(fixture.NewRun(), Json(0), future))!;
        var quarantined = (await fixture.StageDispatchAsync(fixture.NewRun(), Json(0), future))!;
        var expired = (await fixture.StageDispatchAsync(fixture.NewRun(), Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(-5))))!;
        var delay = TimeSpan.FromMinutes(10);

        await gate.PauseClaimsAsync(original);
        await Assert.ThrowsAsync<RecoveryGateException>(() => fixture.Dispatcher.DeferAdmissionAsync(new(eligible.Address), delay));
        const string point = "admission-pause-recovery";
        var current = await gate.FenceAsync(new(original, "effect-revoked", point, restore));
        await using var scope = fixture.OpenEffectScope();
        var services = scope.ServiceProvider;
        var transactions = new WorkflowTransactions(workload, fixture.Documents,
            services, services.GetRequiredService<ILogger<WorkflowTransactions>>(),
            recovery: new(gate, current));
        var dispatcher = new DurableDispatcher(transactions, services.GetRequiredService<PostgresAllocator>());

        var denied = await Assert.ThrowsAsync<RecoveryGateException>(() => dispatcher.DeferAdmissionAsync(new(quarantined.Address), delay));
        await Assert.That(denied!.ScopeQuarantined).IsTrue();
        await Assert.That((await fixture.ReadVisitAsync(quarantined.InvocationId))!.WakeToken).IsNull();

        await ClearAsync(eligible.Address);
        await ClearAsync(expired.Address);
        var originalMessage = new DurableAdmissionMessage(eligible.Address);
        var deferred = await dispatcher.DeferAdmissionAsync(originalMessage, delay);
        await Assert.That(deferred.Status).IsEqualTo(AdmissionStatus.Full);
        await Assert.That(await fixture.FindReceiptAsync(eligible)).IsNull();
        var saved = (await fixture.ReadVisitAsync(eligible.InvocationId))!;
        await Assert.That(saved.WakeAt).IsEqualTo(eligible.AdmissionDeadline);
        await Assert.That(saved.WakeToken).IsNotNull();

        var exactWake = originalMessage with { WakeAt = saved.WakeAt, WakeToken = saved.WakeToken };
        await dispatcher.DeferAdmissionAsync(exactWake with { WakeToken = Guid.NewGuid() }, delay);
        await dispatcher.DeferAdmissionAsync(exactWake with { WakeAt = saved.WakeAt!.Value.AddSeconds(-1) }, delay);
        var afterStaleWake = (await fixture.ReadVisitAsync(eligible.InvocationId))!;
        await Assert.That(afterStaleWake.WakeToken).IsEqualTo(saved.WakeToken);
        await Assert.That(afterStaleWake.WakeAt).IsEqualTo(saved.WakeAt);

        var admitted = await dispatcher.AdmitAsync(exactWake);
        await Assert.That(admitted.Status).IsEqualTo(AdmissionStatus.Accepted);
        var repeated = await dispatcher.DeferAdmissionAsync(exactWake, delay);
        await Assert.That(repeated.Status).IsEqualTo(AdmissionStatus.Duplicate);
        await Assert.That(repeated.Receipt).IsEqualTo(admitted.Receipt);

        var tooLate = await dispatcher.DeferAdmissionAsync(new(expired.Address), delay);
        await Assert.That(tooLate.Status).IsEqualTo(AdmissionStatus.Expired);
        var review = (await fixture.ReadVisitAsync(expired.InvocationId))!;
        await Assert.That(review.Visit.Phase).IsEqualTo(DispatchPhase.AwaitingReview);
        await Assert.That(review.WakeAt).IsNull();
        await Assert.That(review.WakeToken).IsNull();
        await Assert.That(await fixture.FindReceiptAsync(expired)).IsNull();

        await using var permit = control.CreateCommand("""
            SELECT DISTINCT tenant, scope, operation_id
            FROM bifrost_recovery_control.permit
            WHERE installation = $1 AND epoch = $2 AND mutation = $3 AND workload_receipt AND disposition = 1
            """);
        PgParamBuilder.For(permit.Parameters)
            .Text(current.Installation)
            .BigInt(current.Value)
            .SmallInt((short)RecoveryMutation.Claim);
        await using var rows = await permit.ExecuteReaderAsync();
        var claimed = new HashSet<(string Tenant, string Scope, Guid Invocation)>();
        while (await rows.ReadAsync())
        {
            claimed.Add((rows.GetString(0), rows.GetString(1), rows.GetGuid(2)));
        }

        await Assert.That(claimed).IsEquivalentTo(new[]
        {
            (eligible.Run.Tenant, eligible.Run.Scope, eligible.InvocationId),
            (expired.Run.Tenant, expired.Run.Scope, expired.InvocationId),
        });

        async Task<DateTimeOffset> ControlTimeAsync()
        {
            await using var clock = control.CreateCommand("SELECT clock_timestamp()");
            return new((DateTime)(await clock.ExecuteScalarAsync())!);
        }

        async Task ClearAsync(DispatchAddress address)
        {
            var through = await ControlTimeAsync();
            var recoveryScope = new RecoveryScope(address.Tenant, address.Scope);
            var census = new EffectReconciliationAuthority(new(current, recoveryScope, "prepared", point, restore, through,
                [], [new("ingress", restore, through, true), new("workload", restore, through, true)], [], []));
            await Assert.That((await gate.ReconcileScopeAsync(current, recoveryScope, census)).Cleared).IsTrue();
        }
    }
}
