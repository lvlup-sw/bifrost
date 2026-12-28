// =============================================================================
// <copyright file="RollbackEvidence.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Tests.Shared;

/// <summary>
/// What the store holds after the rollback of a run, as one text with no ids and no node names. A test of the embedded host
/// and a test of the server compare it with the same constant, so the two hosts store the same evidence.
/// </summary>
internal static class RollbackEvidence
{
    /// <summary>
    /// The evidence of a run whose fourth step failed after three applied steps. A job undoes the first and the third step,
    /// and a function undoes the second. The number of a node is its place in the order in which the run came to the nodes.
    /// </summary>
    internal const string OfThreeAppliedSteps =
        "run Failed; checkpoints 1 2 3 4 3 1 -; ledger 1 undone own-effect, 2 undone own-effect, 3 undone own-effect; "
        + "rollback completed Failed no-actor no-active-step attempt-0";

    /// <summary>Reads the evidence of one run.</summary>
    /// <param name="source">The database.</param>
    /// <param name="tenant">The tenant of the run.</param>
    /// <param name="scope">The scope of the run.</param>
    /// <returns>The status, the nodes of the checkpoints, the ledger entries and the rollbacks, each in its order.</returns>
    internal static async Task<string?> ReadAsync(NpgsqlDataSource source, string tenant, string scope)
    {
        await using var command = source.CreateCommand(
            """
            WITH run AS (
                SELECT r.run_id, r.status FROM bifrost_server.workflow_run AS r WHERE r.tenant = $1 AND r.scope = $2
            ), node AS (
                SELECT c.node_key, row_number() OVER (ORDER BY min(c.revision)) AS place
                FROM bifrost_server.workflow_checkpoint AS c JOIN run ON run.run_id = c.run_id
                WHERE c.node_key IS NOT NULL
                GROUP BY c.node_key
            )
            SELECT 'run ' || run.status
                || '; checkpoints ' || (
                    SELECT string_agg(COALESCE(node.place::text, '-'), ' ' ORDER BY c.revision)
                    FROM bifrost_server.workflow_checkpoint AS c LEFT JOIN node ON node.node_key = c.node_key
                    WHERE c.run_id = run.run_id)
                || '; ledger ' || (
                    SELECT string_agg(
                        node.place
                            || CASE WHEN l.rolled_back AND l.rolled_back_at >= l.recorded_at THEN ' undone' ELSE ' open' END
                            || CASE WHEN l.effect_id LIKE '%' || replace(l.invocation_id::text, '-', '') THEN ' own-effect' ELSE ' other-effect' END
                            || CASE WHEN l.fork_id IS NULL AND l.arm_index IS NULL THEN '' ELSE ' of-an-arm' END,
                        ', ' ORDER BY l.step_ord)
                    FROM bifrost_server.workflow_compensation_ledger AS l JOIN node ON node.node_key = l.node_key
                    WHERE l.run_id = run.run_id)
                || '; rollback ' || (
                    SELECT string_agg(
                        CASE WHEN b.completed AND b.completed_at >= b.started_at THEN 'completed ' ELSE 'open ' END
                            || b.final_outcome
                            || CASE WHEN b.actor IS NULL THEN ' no-actor' ELSE ' actor' END
                            || CASE WHEN b.active_step_ord IS NULL AND b.active_comp_invocation_id IS NULL THEN ' no-active-step' ELSE ' active-step' END
                            || ' attempt-' || b.active_attempt,
                        ', ')
                    FROM bifrost_server.workflow_rollback AS b
                    WHERE b.run_id = run.run_id)
            FROM run
            """);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(scope);
        return await command.ExecuteScalarAsync() as string;
    }
}
