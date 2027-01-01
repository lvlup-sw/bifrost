using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>
    /// The restore interval must contain only the scoped effect writes. A background kernel sweep
    /// records an unscoped batch permit, which correctly prevents the scope from clearing.
    /// </summary>
    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task ProtectedExternalSendSurvivesAnOmissionFromBothTheProviderCensusAndRestoredWorkload(CancellationToken ct)
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new EffectRevocationAuthority());
        var epoch = await gate.InitializeAsync($"effect-sends-{Guid.NewGuid():N}");
        await using var fixture = await Fixture.StartAsync(effects: true, recovery: new(gate, epoch));
        var claim = (await StartEffectVisitAsync(fixture)).Claim;
        DispatchAddress address = claim.Address;
        Guid workId = claim.WorkId;
        var scope = new RecoveryScope(address.Tenant, address.Scope);
        var kernel = fixture.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
        await kernel.StopAsync(ct);
        await kernel.WaitForIdleAsync(ct);
        var restore = await ReadControlClockAsync();
        var effect = NewEffect("protected-rewind") with { ReplayWindow = TimeSpan.FromMinutes(5) };

        var first = await AuthorizeAsync();
        await Assert.That(first.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
        var original = first.Case ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That((await AuthorizeAsync()).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Existing);
        var excluded = await ObserveAsync(original, Exclude(original));
        await Assert.That(excluded.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
        var retry = await AuthorizeAsync();
        await Assert.That(retry.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
        var latest = retry.Case ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(latest.FirstSendAt).IsEqualTo(original.FirstSendAt);
        await Assert.That(latest.ReplayUntil).IsEqualTo(original.ReplayUntil);
        var applied = await ObserveAsync(latest, Applied(latest));
        await Assert.That(applied.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);

        await using var query = control.CreateCommand("""
            SELECT array_agg(send_revision ORDER BY send_revision)
            FROM bifrost_recovery_control.effect_send
            WHERE installation = $1 AND effect_id = $2 AND work_id = $3
              AND first_send_at = $4 AND replay_until = $5
            """);
        PgParamBuilder.For(query.Parameters)
            .Text(epoch.Installation)
            .Uuid(latest.Id)
            .Uuid(workId)
            .TimestampTz(TestValue.Required(original.FirstSendAt))
            .TimestampTz(TestValue.Required(original.ReplayUntil));
        var revisions = (long[])((await query.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
        await Assert.That(revisions).IsEquivalentTo(new[] { original.LastSendRevision ?? throw new InvalidOperationException("Expected non-null value."), latest.LastSendRevision ?? throw new InvalidOperationException("Expected non-null value.") });

        await gate.PauseClaimsAsync(epoch);
        const string restorePoint = "protected-effect-restore";
        var replacement = await gate.FenceAsync(new(epoch, "effect-revoked", restorePoint, restore));
        var destination = RecoveryEffectDestination.Key(EffectDestination.Name, EffectDestination.Account, EffectDestination.AdapterVersion);
        var proof = new RecoveryEffectEvidence(latest.Id, address.InvocationId, destination, effect.PayloadDigest,
            original.FirstSendAt, original.ReplayUntil, Applied(latest).Receipt, RecoveryEvidenceDisposition.Applied, null, true);
        await Assert.That((await ReconcileAsync("matching", proof)).Cleared).IsTrue();

        await fixture.ExecuteEffectFixtureSqlAsync("""
            UPDATE bifrost_effects.review_case SET last_send_revision = $3
            WHERE tenant = $1 AND case_id = $2 RETURNING case_id
            """, scope.Tenant, latest.Id, original.LastSendRevision!.Value);
        var stale = await ReconcileAsync("stale-send", proof);
        await Assert.That(stale.Cleared).IsFalse();
        await Assert.That(stale.Reasons).Contains($"Independently authorized external effect {latest.Id:N} is missing or stale in the restored journal.");

        await fixture.ExecuteEffectFixtureSqlAsync("""
            WITH events AS (DELETE FROM bifrost_effects.event WHERE tenant = $1 AND case_id = $2),
                 publications AS (DELETE FROM bifrost_effects.publication_anchor WHERE tenant = $1 AND case_id = $2)
            DELETE FROM bifrost_effects.review_case WHERE tenant = $1 AND case_id = $2 RETURNING case_id
            """, scope.Tenant, latest.Id);
        var missing = await ReconcileAsync("missing-send", null);
        await Assert.That(missing.Cleared).IsFalse();
        await Assert.That(missing.Reasons).Contains($"Independently authorized external effect {latest.Id:N} is missing or stale in the restored journal.");
        await Assert.ThrowsAsync<RecoveryGateException>(() =>
            new RecoveryRuntimeSession(gate, replacement).EnterAsync(scope, RecoveryMutation.Claim, address.InvocationId).AsTask());

        Task<WorkflowEffectResult> AuthorizeAsync() => fixture.Effects.AuthorizeExternalAsync(claim, effect);

        Task<WorkflowEffectResult> ObserveAsync(WorkflowEffectCase current, WorkflowEffectObservation observation) =>
            fixture.Effects.ObserveAsync(claim, current.Id, current.Revision, observation);

        async Task<DateTimeOffset> ReadControlClockAsync()
        {
            await using var clock = control.CreateCommand("SELECT clock_timestamp()");
            return new((DateTime)((await clock.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value.")));
        }

        async Task<RecoveryScopeReconciliation> ReconcileAsync(string id, RecoveryEffectEvidence? destinationProof)
        {
            var through = await ReadControlClockAsync();
            List<RecoveryEnumeration> enumerations = [new("ingress", restore, through, true), new("workload", restore, through, true)];
            if (destinationProof is not null)
            {
                enumerations.Add(new(destination, restore, through, true));
            }

            return await gate.ReconcileScopeAsync(replacement, scope, new EffectReconciliationAuthority(new(
                replacement, scope, id, restorePoint, restore, through, destinationProof is null ? [] : [destination], enumerations,
                destinationProof is null ? [] : [new(address.InvocationId, "matching-operation", RecoveryEvidenceDisposition.Applied, true)],
                destinationProof is null ? [] : [destinationProof])));
        }
    }

    private sealed class EffectRevocationAuthority : IRecoveryFenceAuthority
    {
        public ValueTask<bool> VerifyRevocationAsync(RecoveryFenceEvidence evidence, CancellationToken cancellationToken) =>
            ValueTask.FromResult(evidence.EvidenceId == "effect-revoked");
    }

    private sealed class EffectReconciliationAuthority(RecoveryScopeEvidence evidence) : IRecoveryReconciliationAuthority
    {
        public ValueTask<RecoveryScopeEvidence> ReadScopeAsync(RecoveryEpoch epoch, RecoveryScope scope,
            CancellationToken cancellationToken) => ValueTask.FromResult(evidence);
    }
}
