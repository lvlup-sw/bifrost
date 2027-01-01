// =============================================================================
// <copyright file="WorkflowCoordinatorTests.DatabaseClock.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
using System.Text.Json;
using Bifrost.Durable.Workflow;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private static readonly TimeSpan HostClockSkew = TimeSpan.FromMinutes(10);

    private static readonly TimeSpan RecordedDeadlineOffset = TimeSpan.FromHours(1);

    /// <summary>
    /// The recorded instant of a plan comes from the database clock (U-16, DR-4). The host clock of the case is ten
    /// minutes ahead. The deadline function of each step is the recorded instant of the outcome plus one hour, so the
    /// deadline that the hand-off stores shows which clock the planner used. Each checkpoint that a hand-off wrote
    /// stores that deadline in its staged dispatch and the clock sample of the function in <c>recorded_at</c>. The
    /// deadline is at most one hour after the sample, and not one hour and ten minutes.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The workflow <c>three</c> runs its steps in one pool, so its hand-offs go through the step lane, which sends the
    /// same staged dispatch to <c>hand_off_lease_v2</c> and, for a carrier, the same deadline to <c>hand_off_v2</c>.
    /// The workflow <c>cross</c> hands its first step to a step of another pool through <c>hand_off_cross_pool_v1</c>.
    /// Before the fix the planner took the instant of the host clock, and both cases failed by ten minutes. The start
    /// checkpoint stages the first step with the captured instant of the run, which also comes from the database clock,
    /// so the case checks it too.
    /// </para>
    /// <para>
    /// Broken control (<paramref name="hostClock"/> true): the host registers <see cref="HostClockPlanInstant"/>, so its
    /// planner takes the instant of the host clock. Each stored deadline is then one hour and ten minutes after the
    /// sample, and the case sees it.
    /// </para>
    /// </remarks>
    /// <param name="workflow">The workflow of the case.</param>
    /// <param name="handOffs">The number of checkpoints that stage a step: the start, and each hand-off of the workflow.</param>
    /// <param name="hostClock">True for the broken control.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("three", 3, false)]
    [Arguments("cross", 2, false)]
    [Arguments("three", 3, true)]
    [Arguments("cross", 2, true)]
    public async Task AHostClockTenMinutesWrongMovesNoDeadlineThatAHandOffStores(string workflow, int handOffs, bool hostClock)
    {
        await using var bench = await CountBench.StartAsync(
            clock: new SkewedClock(HostClockSkew),
            bindings: RecordedInstantDeadlineBindings,
            services: hostClock ? static services => services.AddSingleton(new HostClockPlanInstant()) : null);
        var run = await bench.StartAsync(workflow);
        await bench.WaitForStatusAsync(run.Receipt.Scope, "Succeeded");

        var stored = await ReadHandOffDeadlinesAsync(bench.Observer, bench.Tenant, run.Receipt.Scope, bench.Token);

        await Assert.That(stored.Count).IsEqualTo(handOffs);
        if (hostClock)
        {
            foreach (var (node, recordedAt, deadline) in stored)
            {
                await Assert.That(deadline - recordedAt).IsGreaterThan(RecordedDeadlineOffset + HostClockSkew - TimeSpan.FromMinutes(1))
                    .Because($"the broken control plans {node} on the host clock, which is {HostClockSkew} ahead, and the case sees it");
            }

            return;
        }

        foreach (var (node, recordedAt, deadline) in stored)
        {
            TimeSpan ahead = deadline - recordedAt;
            await Assert.That(ahead).IsLessThanOrEqualTo(RecordedDeadlineOffset + TimeSpan.FromSeconds(1))
                .Because($"the deadline of {node} is {deadline:O} and the hand-off sampled {recordedAt:O}: a host clock ahead by {HostClockSkew} moved it");
            await Assert.That(ahead).IsGreaterThan(RecordedDeadlineOffset - TimeSpan.FromMinutes(1))
                .Because($"the deadline of {node} derives from an instant shortly before the hand-off");
        }
    }

    /// <summary>
    /// The bindings of the count gates, except that each deadline is the recorded instant of the outcome plus one hour,
    /// or the captured instant of the run plus one hour for the first step, which has no outcome.
    /// </summary>
    private static JsonElement RecordedInstantDeadlineBindings(BindingReference binding, ImmutableArray<JsonElement> args, WorkflowActivationContext context) =>
        binding.Id == "kcp.dl"
            ? JsonSerializer.SerializeToElement((context.OutcomeRecordedAt ?? context.CapturedAt) + RecordedDeadlineOffset)
            : InvokeCompositionProtocolBindings(binding, args, context);

    /// <summary>
    /// Reads the checkpoints of the run that stage a step: the start and each hand-off. The staged dispatch of each holds
    /// the deadline of its step.
    /// </summary>
    private static async Task<IReadOnlyList<(string Node, DateTimeOffset RecordedAt, DateTimeOffset Deadline)>> ReadHandOffDeadlinesAsync(
        NpgsqlDataSource source,
        string tenant,
        string scope,
        CancellationToken cancellationToken)
    {
        await using var command = source.CreateCommand("""
            SELECT c.node_key, c.recorded_at, NULLIF(c.staged_dispatch, '')::jsonb ->> 'u'
            FROM bifrost_server.workflow_checkpoint AS c
            JOIN bifrost_server.workflow_run AS r ON r.run_id = c.run_id
            WHERE r.tenant = $1 AND r.scope = $2 AND NULLIF(c.staged_dispatch, '')::jsonb ? 'u'
            ORDER BY c.revision
            """);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(scope);
        List<(string, DateTimeOffset, DateTimeOffset)> rows = [];
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add((
                reader.GetString(0),
                await reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken),
                DateTimeOffset.Parse(reader.GetString(2), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind)));
        }

        return rows;
    }

    /// <summary>A host clock that is ahead of the real time by a fixed amount. Its timers and its monotonic time are real.</summary>
    private sealed class SkewedClock(TimeSpan skew) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => System.GetUtcNow() + skew;
    }
}
