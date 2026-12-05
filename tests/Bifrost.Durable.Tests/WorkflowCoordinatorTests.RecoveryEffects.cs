using Npgsql;

using Strategos.Durable.Workflow.Effects;
using Strategos.Durable.Workflow.Recovery;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task ProtectedExternalSendSurvivesAnOmissionFromBothTheProviderCensusAndRestoredWorkload(bool publication)
    {
        await using var workload = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var control = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("STRATEGOS_RECOVERY_CONTROL_TEST_CONN")!);
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new EffectRevocationAuthority());
        var epoch = await gate.InitializeAsync($"effect-sends-{Guid.NewGuid():N}");
        await using var fixture = await Fixture.StartAsync(effects: true, terminalFirst: publication, recovery: new(gate, epoch));
        var anchor = publication ? await FinishPublicationSourceAsync(fixture, fixture.NewRun()) : null;
        var claim = publication ? null : (await StartEffectVisitAsync(fixture)).Claim;
        DispatchAddress address = anchor?.Outcome.Address ?? claim!.Address;
        Guid workId = anchor?.Outcome.WorkId ?? claim!.WorkId;
        var scope = new RecoveryScope(address.Tenant, address.Scope);
        var restore = await ReadControlClockAsync();
        var effect = NewEffect("protected-rewind") with { ReplayWindow = TimeSpan.FromMinutes(5) };

        var first = await AuthorizeAsync();
        await Assert.That(first.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
        var original = first.Case!;
        await Assert.That((await AuthorizeAsync()).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Existing);
        var excluded = await ObserveAsync(original, Exclude(original));
        await Assert.That(excluded.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
        var retry = await AuthorizeAsync();
        await Assert.That(retry.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
        var latest = retry.Case!;
        await Assert.That(latest.FirstSendAt).IsEqualTo(original.FirstSendAt);
        await Assert.That(latest.ReplayUntil).IsEqualTo(original.ReplayUntil);
        var applied = await ObserveAsync(latest, Applied(latest));
        await Assert.That(applied.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);

        await using var query = control.CreateCommand("""
            SELECT array_agg(send_revision ORDER BY send_revision)
            FROM strategos_recovery_control.effect_send
            WHERE installation = $1 AND effect_id = $2 AND work_id = $3
              AND first_send_at = $4 AND replay_until = $5
            """);
        query.Parameters.AddWithValue(epoch.Installation);
        query.Parameters.AddWithValue(latest.Id);
        query.Parameters.AddWithValue(workId);
        query.Parameters.AddWithValue(original.FirstSendAt!.Value);
        query.Parameters.AddWithValue(original.ReplayUntil!.Value);
        var revisions = (long[])(await query.ExecuteScalarAsync())!;
        await Assert.That(revisions).IsEquivalentTo(new[] { original.LastSendRevision!.Value, latest.LastSendRevision!.Value });

        await gate.PauseClaimsAsync(epoch);
        const string restorePoint = "protected-effect-restore";
        var replacement = await gate.FenceAsync(new(epoch, "effect-revoked", restorePoint, restore));
        var destination = RecoveryEffectDestination.Key(EffectDestination.Name, EffectDestination.Account, EffectDestination.AdapterVersion);
        var proof = new RecoveryEffectEvidence(latest.Id, address.InvocationId, destination, effect.PayloadDigest,
            original.FirstSendAt, original.ReplayUntil, Applied(latest).Receipt, RecoveryEvidenceDisposition.Applied, null, true);
        await Assert.That((await ReconcileAsync("matching", proof)).Cleared).IsTrue();

        await fixture.ExecuteEffectFixtureSqlAsync("""
            UPDATE strategos_effects.review_case SET last_send_revision = $3
            WHERE tenant = $1 AND case_id = $2 RETURNING case_id
            """, scope.Tenant, latest.Id, original.LastSendRevision!.Value);
        var stale = await ReconcileAsync("stale-send", proof);
        await Assert.That(stale.Cleared).IsFalse();
        await Assert.That(stale.Reasons).Contains($"Independently authorized external effect {latest.Id:N} is missing or stale in the restored journal.");

        await fixture.ExecuteEffectFixtureSqlAsync("""
            WITH events AS (DELETE FROM strategos_effects.event WHERE tenant = $1 AND case_id = $2),
                 publications AS (DELETE FROM strategos_effects.publication_anchor WHERE tenant = $1 AND case_id = $2)
            DELETE FROM strategos_effects.review_case WHERE tenant = $1 AND case_id = $2 RETURNING case_id
            """, scope.Tenant, latest.Id);
        var missing = await ReconcileAsync("missing-send", null);
        await Assert.That(missing.Cleared).IsFalse();
        await Assert.That(missing.Reasons).Contains($"Independently authorized external effect {latest.Id:N} is missing or stale in the restored journal.");
        await Assert.ThrowsAsync<RecoveryGateException>(() =>
            new RecoveryRuntimeSession(gate, replacement).EnterAsync(scope, RecoveryMutation.Claim, address.InvocationId).AsTask());

        Task<WorkflowEffectResult> AuthorizeAsync() => anchor is null
            ? fixture.Effects.AuthorizeExternalAsync(claim!, effect)
            : fixture.Effects.AuthorizePublicationAsync(anchor, effect);

        Task<WorkflowEffectResult> ObserveAsync(WorkflowEffectCase current, WorkflowEffectObservation observation) => anchor is null
            ? fixture.Effects.ObserveAsync(claim!, current.Id, current.Revision, observation)
            : fixture.Effects.ObservePublicationAsync(anchor, current.Id, current.Revision, observation);

        async Task<DateTimeOffset> ReadControlClockAsync()
        {
            await using var clock = control.CreateCommand("SELECT clock_timestamp()");
            return new((DateTime)(await clock.ExecuteScalarAsync())!);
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
