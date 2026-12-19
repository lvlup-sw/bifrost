// =============================================================================
// <copyright file="WorkflowEffectJournalTests.LeaseLockWait.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;

using Bifrost.Durable.Workflow.Effects;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private const string EffectLeaseEndsInTheWait = "lease ends in the wait";
    private const string EffectExpiredAtEntry = "expired at entry";
    private const string EffectLiveLease = "live lease";
    private const string EffectReplacedOwner = "replaced owner";
    private const string EffectWrongScope = "wrong scope";

    /// <summary>
    /// The lock-wait cases of the lease decision of <see cref="WorkflowEffectJournal"/> (defect B-16, requirement DR-17,
    /// task 3.15). The journal decides whether the carrier lease of a visit is live before it authorizes an external
    /// send. A holder session locks the intent row of the lease, as a writer of the lease does. A correct decision waits
    /// for that lock and then samples the clock, so a lease that ends during the wait, a lease that is expired at entry,
    /// a lease that another owner replaces during the wait and a claim of another generation each give
    /// <see cref="WorkflowEffectDisposition.Ineligible"/> and store no case. A lease that is live after the wait gives
    /// <see cref="WorkflowEffectDisposition.SendAuthorized"/>. A decision that reads the lease without the lock is the
    /// broken implementation: it is not blocked by the holder, so the case fails with
    /// <see cref="LockWaitNotObservedException"/>, or it authorizes after the lease ended.
    /// </summary>
    /// <param name="variant">The variant of the case.</param>
    [Test]
    [Arguments(EffectLeaseEndsInTheWait)]
    [Arguments(EffectExpiredAtEntry)]
    [Arguments(EffectLiveLease)]
    [Arguments(EffectReplacedOwner)]
    [Arguments(EffectWrongScope)]
    public async Task EffectJournalLeaseDecisionWaitsForTheIntentLockAndThenReadsTheClock(string variant)
    {
        await using var fixture = await Fixture.StartAsync(effects: true);
        var (_, claim) = await StartEffectVisitAsync(fixture);
        bool liveLease = variant is EffectLiveLease or EffectReplacedOwner or EffectWrongScope;
        TimeSpan lease = TestTiming.Deadline(TimeSpan.FromSeconds(4));
        string notional = ((long)lease.TotalMilliseconds).ToString(CultureInfo.InvariantCulture) + " milliseconds";
        await fixture.ExecuteEffectFixtureSqlAsync(
            $"UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() + interval '{(liveLease ? "1 hour" : notional)}' WHERE tenant = $1 AND work_id = $2",
            claim.Address.Tenant,
            claim.WorkId);
        string intentRow = $"bifrost_allocation.intent WHERE tenant = '{claim.Address.Tenant}' AND work_id = '{claim.WorkId}'";
        string generationRow = $"bifrost_allocation.generation WHERE tenant = '{claim.Address.Tenant}' AND scope = '{claim.Address.Scope}'";
        var call = variant == EffectWrongScope
            ? claim with { Address = claim.Address with { Generation = claim.Address.Generation + 1 } }
            : claim;
        string facts = $"""
            SELECT (SELECT count(*) FROM bifrost_effects.review_case WHERE tenant = '{claim.Address.Tenant}' AND scope = '{claim.Address.Scope}')
                || '/' || (SELECT COALESCE(outcome_kind::text, 'open') FROM {intentRow})
            """;
        object? before = await fixture.ExecuteEffectFixtureSqlAsync(facts);

        var result = await LockWaitHarness.RunAsync(new LockWaitCase<WorkflowEffectDisposition>
        {
            Name = "effect journal lease decision, " + variant,
            ConnectionString = fixture.Database.ConnectionString!,
            HolderSql = variant == EffectWrongScope
                ? $"SELECT 1 FROM {generationRow} FOR NO KEY UPDATE; SELECT 1 FROM {intentRow} FOR NO KEY UPDATE"
                : $"SELECT 1 FROM {intentRow} FOR NO KEY UPDATE",
            LeaseExpirySql = liveLease ? $"SELECT clock_timestamp() + interval '{notional}'" : $"SELECT lease_expires_at FROM {intentRow}",
            HolderSqlBeforeRelease = variant == EffectReplacedOwner
                ? $"UPDATE bifrost_allocation.intent SET lease_id = '{Guid.NewGuid()}', lease_expires_at = '2099-01-01T00:00:00Z' WHERE tenant = '{claim.Address.Tenant}' AND work_id = '{claim.WorkId}'"
                : null,
            StartAfterExpiry = variant == EffectExpiredAtEntry,
            Write = async token => (await fixture.Effects.AuthorizeExternalAsync(call, NewEffect("lease-" + variant), token)).Disposition,
        });

        object? after = await fixture.ExecuteEffectFixtureSqlAsync(facts);
        if (variant == EffectLiveLease)
        {
            await Assert.That(result.RequireOutcome()).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
            await Assert.That(after).IsNotEqualTo(before).Because("an authorized send stores its case");
        }
        else
        {
            await Assert.That(result.RequireOutcome()).IsEqualTo(WorkflowEffectDisposition.Ineligible).Because(variant);
            await Assert.That(after).IsEqualTo(before).Because($"{variant}: a refused send stores no case");
        }
    }
}
