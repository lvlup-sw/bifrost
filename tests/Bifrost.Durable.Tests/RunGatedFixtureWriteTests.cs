// =============================================================================
// <copyright file="RunGatedFixtureWriteTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Postgres;

namespace Bifrost.Durable.Tests;

[PostgresAllocatorTests.SkipIfNoAllocationDatabase]
public sealed class RunGatedFixtureWriteTests
{
    private const string RunKeyOfTimer =
        "(t.tenant, t.workflow_name, t.workflow_version, t.scope) = (@tenant, held.workflow_name, held.workflow_version, held.scope)";

    private const string TimerWrite =
        $"""
        UPDATE bifrost_server.workflow_timer AS t SET due_at = @past
        FROM {RunGatedFixtureWrite.Held}
        WHERE {RunKeyOfTimer}
        """;

    private const string QueueWrite =
        $"""
        UPDATE bifrost_server.workflow_queue AS q SET not_before = @past
        FROM {RunGatedFixtureWrite.Held}
        WHERE (q.tenant, q.workflow_name, q.workflow_version, q.scope) = (@tenant, held.workflow_name, held.workflow_version, held.scope)
        """;

    private const string TimerWriteOfAnyRun = "UPDATE bifrost_server.workflow_timer SET due_at = @past WHERE tenant = @tenant";

    private const string QueueWriteThatReadsATimer =
        $"""
        UPDATE bifrost_server.workflow_queue AS q SET not_before = @past
        FROM {RunGatedFixtureWrite.Held}, bifrost_server.workflow_timer AS t
        WHERE (q.tenant, q.workflow_name, q.workflow_version, q.scope) = (@tenant, held.workflow_name, held.workflow_version, held.scope)
          AND t.timer_id = q.invocation_id
        """;

    /// <summary>
    /// Refuses each list that can break the lock order of the kernel: the queue before a timer, a statement that writes
    /// another table than the one it declares (also when it reads the declared table), a text with a second statement,
    /// and a statement that does not join the held runs. The refusal comes before the transaction, so the connection can
    /// start one after it.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task AListThatBreaksTheGateIsRefusedBeforeATransactionStarts()
    {
        var timer = new RunGatedStatement(RunGatedTable.Timer, TimerWrite);
        var queue = new RunGatedStatement(RunGatedTable.Queue, QueueWrite);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(
            Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") ?? throw new InvalidOperationException("The test needs the allocation database."));
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
        var connection = connectionScope.Connection;

        await Assert.That(() => RunGatedFixtureWrite.RunAsync(connection, "gate-tenant", null, [queue, timer])).Throws<ArgumentException>();
        await Assert.That(() => RunGatedFixtureWrite.RunAsync(connection, "gate-tenant", null, [timer with { Sql = QueueWrite }, queue])).Throws<ArgumentException>();
        await Assert.That(() => RunGatedFixtureWrite.RunAsync(connection, "gate-tenant", null, [timer with { Sql = QueueWriteThatReadsATimer }, queue])).Throws<ArgumentException>();
        await Assert.That(() => RunGatedFixtureWrite.RunAsync(connection, "gate-tenant", null, [timer with { Sql = TimerWrite + "; SELECT 1" }, queue])).Throws<ArgumentException>();
        await Assert.That(() => RunGatedFixtureWrite.RunAsync(connection, "gate-tenant", null, [timer with { Sql = TimerWriteOfAnyRun }, queue])).Throws<ArgumentException>();

        await using var free = await connection.BeginTransactionAsync();
    }

    /// <summary>
    /// Refuses a statement that joins the held runs but can write a row of a run that is not held: it filters by the tenant
    /// only, leaves a column out of the run key, matches the key of another row, or has an <c>OR</c> beside the key.
    /// </summary>
    /// <param name="where">The condition of the statement.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("t.tenant = @tenant")]
    [Arguments("(t.tenant, t.workflow_name, t.workflow_version) = (@tenant, held.workflow_name, held.workflow_version)")]
    [Arguments("(saved.tenant, saved.workflow_name, saved.workflow_version, saved.scope) = (@tenant, held.workflow_name, held.workflow_version, held.scope)")]
    [Arguments(RunKeyOfTimer + " OR t.tenant = @tenant")]
    [Arguments(RunKeyOfTimer + " AND (t.status = 'Pending' OR t.status = 'Fired') OR t.tenant = @tenant")]
    public async Task AStatementThatCanWriteARunThatIsNotHeldIsRefused(string where)
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(
            Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") ?? throw new InvalidOperationException("The test needs the allocation database."));
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
        var write = new RunGatedStatement(
            RunGatedTable.Timer,
            $"UPDATE bifrost_server.workflow_timer AS t SET due_at = @past FROM {RunGatedFixtureWrite.Held}, bifrost_server.workflow_timer AS saved WHERE {where}");

        await Assert.That(() => RunGatedFixtureWrite.RunAsync(connectionScope.Connection, "gate-tenant", null, [write])).Throws<ArgumentException>();
    }
}
