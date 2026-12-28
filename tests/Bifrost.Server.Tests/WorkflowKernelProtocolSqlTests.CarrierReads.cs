// =============================================================================
// <copyright file="WorkflowKernelProtocolSqlTests.CarrierReads.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Postgres;

namespace Bifrost.Server.Tests;

/// <summary>The reads of the server that find a run from the scope of its carrier intent, and a run that has no intent.</summary>
public sealed partial class WorkflowKernelProtocolSqlTests
{
    /// <summary>
    /// The scope of an intent is <c>wf:name@version:scope</c>. A name with an at sign, a scope with both separators and the
    /// largest version all lead back to their run.
    /// </summary>
    /// <param name="workflow">The name of the workflow.</param>
    /// <param name="version">The version of the workflow.</param>
    /// <param name="scope">The scope of the run.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("flow", 1, "x")]
    [Arguments("orders@regional", 3, "x")]
    [Arguments("flow", int.MaxValue, "x")]
    [Arguments("a@b@c", 1_000_000_000, "part:4@5:z")]
    public async Task ACarrierFindsItsRunFromTheScopeOfItsIntent(string workflow, int version, string scope)
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync(StartCarrierForAnHour);
        await using (var rename = db.Source.CreateCommand("""
            WITH run AS (
                UPDATE bifrost_server.workflow_run SET workflow_name = $1, workflow_version = $2, scope = $3 WHERE scope = 'x'
            ), generation AS (
                INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                VALUES ('t', 'wf:' || $1 || '@' || $2::text || ':' || $3, 1)
                ON CONFLICT DO NOTHING
            )
            UPDATE bifrost_allocation.intent SET scope = 'wf:' || $1 || '@' || $2::text || ':' || $3 WHERE work_id = kt.u(102)
            """))
        {
            PgParamBuilder.For(rename.Parameters)
                .Text(workflow)
                .Int(version)
                .Text(scope);
            await rename.ExecuteNonQueryAsync();
        }

        var workId = Guid.Parse(await db.TextAsync("SELECT kt.u(102)::text"));
        var row = await ServerWorkflowStore.ReadCarrierStepHydrationRowAsync(
            db.Source, "t", workId, kernelLease: false, lookupByIntent: true, workflowName: null, workflowVersion: 0, workflowScope: null, CancellationToken.None);

        await Assert.That((row?.WorkflowName, row?.WorkflowVersion, row?.Scope)).IsEqualTo((workflow, version, scope));
    }

    /// <summary>
    /// A server committed a checkpoint with a staged dispatch and lost its process before it admitted the dispatch, so no
    /// intent exists. After the grace period the scan returns the run. An open intent of the run keeps it out.
    /// </summary>
    /// <param name="intentIsOpen">Whether an open intent of the run exists.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task AStaleCheckpointIsRecoveredUnlessAnIntentIsOpen(bool intentIsOpen)
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync(StartCarrierForAnHour);
        await db.ExecuteAsync("""
            UPDATE bifrost_server.workflow_run
            SET staged_dispatch = '{"node":"first"}', updated_at = clock_timestamp() - interval '1 hour'
            WHERE scope = 'x'
            """);
        if (!intentIsOpen)
        {
            await db.ExecuteAsync("DELETE FROM bifrost_allocation.intent WHERE work_id = kt.u(102)");
        }

        var (candidates, sawFresh) = await ServerWorkflowStore.ScanRecoverableWorkflowCandidatesAsync(
            db.Source, ["p1"], 16, shouldScanUnadmitted: true, TimeSpan.FromMinutes(1), unadmittedStartedBeforeUtc: null, CancellationToken.None);

        await Assert.That(string.Join(",", candidates.Select(static candidate => candidate.Scope))).IsEqualTo(intentIsOpen ? string.Empty : "x");
        await Assert.That(sawFresh).IsEqualTo(intentIsOpen);
    }
}
