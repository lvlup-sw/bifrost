// =============================================================================
// <copyright file="WorkflowKernelProtocolSqlTests.BatchSettle.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Tests.Shared;

namespace Bifrost.Server.Tests;

/// <summary>
/// The settlement of a keyed batch group under the carrier protocol, <c>settle_batch_group_v1</c> (task 4.1 step (v-e)).
/// </summary>
public sealed partial class WorkflowKernelProtocolSqlTests
{
    private const string BatchEndsInTheWait = "admission deadline ends in the wait";
    private const string BatchExpiredAtEntry = "admission deadline ended at entry";
    private const string BatchLiveDeadline = "live admission deadline";
    private const string BatchClockReadBeforeTheLock = "clock read before the lock";

    /// <summary>
    /// A batch group of two started members in partition <c>part</c>, whose outcome its carrier (work <c>u(701)</c>)
    /// recorded: the generation, the intent of the group with the outcome, the group row and the two member rows. Each
    /// member has one attempt of two, and its admission deadline is the clock plus <c>{deadline}</c>.
    /// </summary>
    private const string BatchSetup = """
        INSERT INTO bifrost_allocation.generation (tenant, scope, generation) VALUES ('t', 'batch-g', 1);
        INSERT INTO bifrost_allocation.intent
            (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline,
             work_id, admitted_at, outcome_kind, revision)
        VALUES ('t', kt.u(700), 'batch-g', 1, 'p1', 'batch-g', decode(repeat('00', 32), 'hex'), '{}',
                clock_timestamp() + interval '1 day', kt.u(701), clock_timestamp(), 1, 1);
        INSERT INTO bifrost_allocation.batch_group
            (service_schema, group_id, budget, partition_key, is_open, settled, has_review, activation_id, check_at, cleanup_at, payload)
        VALUES ('svc', kt.u(700), 'b', 'part', false, false, false, 'act', NULL, NULL, jsonb_build_object(
            'Id', kt.u(700), 'Members', jsonb_build_array(kt.u(702), kt.u(703)), 'Started', jsonb_build_array(kt.u(702), kt.u(703)),
            'Policy', jsonb_build_object('MaxAttempts', 2), 'Settled', false,
            'Template', jsonb_build_object(
                'Visit', jsonb_build_object('Intent', jsonb_build_object(
                    'InvocationId', kt.u(700), 'Run', jsonb_build_object('Tenant', 't', 'Scope', 'batch-g', 'Generation', 1))),
                'Origin', jsonb_build_object('Actor', 'a'))));
        INSERT INTO bifrost_allocation.batch_item
            (service_schema, item_id, tenant, budget, partition_key, group_id, pending, state, payload)
        SELECT 'svc', kt.u(n), 't', 'b', 'part', kt.u(700), true, 1, jsonb_build_object(
            'Id', kt.u(n), 'Actor', 'a', 'Group', kt.u(700), 'Pending', true, 'State', 1, 'Attempts', 1, 'CancelRequested', false,
            'Payload', encode('77'::bytea, 'base64'), 'Value', NULL, 'Reason', NULL,
            'Receipt', jsonb_build_object('AdmissionDeadline', clock_timestamp() + interval '{deadline}'))
        FROM unnest(ARRAY[702, 703]) AS n;
        """;

    /// <summary>
    /// The settlement of the group by the carrier <c>u({work})</c>: member <c>u(702)</c> asks for a retry, member
    /// <c>u(703)</c> succeeded with the value 70. The result is the code and the member results in member order.
    /// </summary>
    private const string BatchSettleCall = """
        SELECT o_code || ':' || COALESCE(array_to_string(o_results, ','), '')
        FROM bifrost_server.settle_batch_group_v1(
            'svc', 't', 'batch-g', 1, kt.u(700), kt.u({work}), 1::smallint, true,
            ARRAY[kt.u(702), kt.u(703)], ARRAY[2, 0]::smallint[], ARRAY[NULL, '70'], ARRAY['busy', NULL],
            kt.u(799), '{"Reason": 3, "Policy": {"MaxAttempts": 2}}'::jsonb, NULL)
        """;

    /// <summary>The stored facts of the group: each member, the group and the retry group.</summary>
    private const string BatchFacts = """
        SELECT string_agg(b.item_id::text || '=' || b.pending || '/' || b.state || '/' || b.group_id::text || '/' ||
                          COALESCE(b.payload->>'Reason', '-') || '/' || COALESCE(b.payload->>'Value', '-'), ';' ORDER BY b.item_id) ||
               '|' || (SELECT string_agg(g.group_id::text || '=' || g.settled || '/' || g.has_review || '/' ||
                                         COALESCE(g.payload->>'Members', '-') || '/' || CASE WHEN g.check_at IS NULL THEN '-' ELSE 'due' END,
                                         ';' ORDER BY g.group_id)
                       FROM bifrost_allocation.batch_group AS g WHERE g.service_schema = 'svc')
        FROM bifrost_allocation.batch_item AS b WHERE b.service_schema = 'svc'
        """;

    /// <summary>Gets the name of each lock-wait case of the batch settlement, which is also its line in <c>scripts/ci/lock-wait-cases.tsv</c>.</summary>
    /// <returns>The case names.</returns>
    public static IEnumerable<string> BatchSettleCaseNames() =>
        new[] { BatchEndsInTheWait, BatchExpiredAtEntry, BatchLiveDeadline, BatchClockReadBeforeTheLock }
            .Select(variant => "kernel batch settle, " + variant);

    /// <summary>
    /// The settlement decides on one clock sample after its locks (U-10, U-16). A test session holds the group row while
    /// the call waits for it, and the admission deadline of the member that asks for a retry ends during the wait. The
    /// member then fails with its reason, the other member succeeds, and no retry group is written. With a live deadline
    /// the member goes into a retry group, whose instants come from the sample.
    /// </summary>
    /// <remarks>
    /// Broken control (<c>clock read before the lock</c>): a copy of the function that reads the clock when the statement
    /// starts, before the lock wait. It schedules the retry of a member whose deadline ended in the wait, and the case
    /// requires that, so the case can tell the two forms apart. Each case also requires a plan that scans no table.
    /// </remarks>
    /// <param name="caseName">The case.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [MethodDataSource(nameof(BatchSettleCaseNames))]
    public async Task KernelBatchSettleDecidesAfterItsLock(string caseName)
    {
        string variant = caseName["kernel batch settle, ".Length..];
        bool live = variant == BatchLiveDeadline;
        TimeSpan lease = TestTiming.Deadline(TimeSpan.FromSeconds(3));
        string notional = Interval(lease);

        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync(BatchSetup.Replace("{deadline}", live ? "1 hour" : notional, StringComparison.Ordinal));
        if (variant == BatchClockReadBeforeTheLock)
        {
            await ReadClockAtEntryAsync(db, "settle_batch_group_v1");
        }

        var result = await LockWaitHarness.RunAsync(new LockWaitCase<string>
        {
            Name = caseName,
            ConnectionString = db.Source.ConnectionString,
            HolderSql = "SELECT 1 FROM bifrost_allocation.batch_group WHERE service_schema = 'svc' AND group_id = kt.u(700) FOR UPDATE",
            LeaseExpirySql = live
                ? $"SELECT clock_timestamp() + interval '{notional}'"
                : "SELECT (payload->'Receipt'->>'AdmissionDeadline')::timestamptz FROM bifrost_allocation.batch_item WHERE item_id = kt.u(702)",
            BlockedStatement = "bifrost_server.",
            StartAfterExpiry = variant == BatchExpiredAtEntry,
            Write = token => CallCountingScansAsync(db, BatchSettleCall.Replace("{work}", "701", StringComparison.Ordinal), token),
        });

        string[] parts = result.RequireOutcome().Split('|');
        bool retried = variant is BatchLiveDeadline or BatchClockReadBeforeTheLock;
        await Assert.That(parts[0]).IsEqualTo(retried ? "1:5,1" : "1:2,1").Because(caseName);
        await Assert.That(parts[1]).IsEqualTo("0").Because($"{caseName}: the plan under contention is index-pinned and scans no table");
        string facts = await db.TextAsync(BatchFacts);
        string expected = retried
            ? "00000000-0000-0000-0000-000000000702=true/8/00000000-0000-0000-0000-000000000799/busy/-;" +
              "00000000-0000-0000-0000-000000000703=false/2/00000000-0000-0000-0000-000000000700/-/70" +
              "|00000000-0000-0000-0000-000000000700=true/false/[\"00000000-0000-0000-0000-000000000702\", \"00000000-0000-0000-0000-000000000703\"]/-;" +
              "00000000-0000-0000-0000-000000000799=false/false/[\"00000000-0000-0000-0000-000000000702\"]/due"
            : "00000000-0000-0000-0000-000000000702=false/3/00000000-0000-0000-0000-000000000700/busy/-;" +
              "00000000-0000-0000-0000-000000000703=false/2/00000000-0000-0000-0000-000000000700/-/70" +
              "|00000000-0000-0000-0000-000000000700=true/false/[\"00000000-0000-0000-0000-000000000702\", \"00000000-0000-0000-0000-000000000703\"]/-";
        await Assert.That(facts).IsEqualTo(expected).Because(caseName);
    }

    /// <summary>
    /// A settlement whose carrier did not record the outcome is stale and writes nothing, and a group that was settled
    /// before is left as it is (U-10, U-17). The broken control is a call that names the carrier that recorded the outcome:
    /// it applies, so the stale case is sensitive to the claim.
    /// </summary>
    /// <param name="work">The carrier work that the call names.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(798)]
    [Arguments(701)]
    public async Task ABatchSettleWithAStaleCarrierWritesNothingAndASettledGroupStaysSettled(int work)
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync(BatchSetup.Replace("{deadline}", "1 hour", StringComparison.Ordinal));
        string before = await db.TextAsync(BatchFacts);
        string call = BatchSettleCall.Replace("{work}", work.ToString(System.Globalization.CultureInfo.InvariantCulture), StringComparison.Ordinal);

        string first = await db.TextAsync(call);
        string after = await db.TextAsync(BatchFacts);
        if (work != 701)
        {
            await Assert.That(first).IsEqualTo("6:").Because("a carrier that did not record the outcome holds no claim");
            await Assert.That(after).IsEqualTo(before).Because("a stale claim writes nothing");
            return;
        }

        await Assert.That(first).IsEqualTo("1:5,1").Because("the carrier that recorded the outcome settles the group");
        await Assert.That(after).IsNotEqualTo(before);
        await Assert.That(await db.TextAsync(call.Replace("kt.u(799)", "kt.u(797)", StringComparison.Ordinal))).IsEqualTo("2:")
            .Because("a settled group is settled once");
        await Assert.That(await db.TextAsync(BatchFacts)).IsEqualTo(after).Because("the second call writes nothing");
    }
}
