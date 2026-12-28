// =============================================================================
// <copyright file="PostgresBeliefStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;

using Bifrost.Abstractions;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Primitives;
using Bifrost.Schema;
using Bifrost.Selection;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Npgsql;

namespace Bifrost.Durable.Selection;

/// <summary>Registers the PostgreSQL-backed <see cref="IBeliefStore"/>.</summary>
public static class PostgresBeliefStoreRegistration
{
    /// <summary>
    /// Registers a <see cref="PostgresBeliefStore"/> backed by <paramref name="dataSource"/> as the
    /// <see cref="IBeliefStore"/>, replacing any belief store registered before it.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="dataSource">A data source for the workload database.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <remarks>
    /// The belief table belongs to the versioned <c>effects</c> store, which depends on the allocator
    /// store in the same database. Provision it with <see cref="PostgresBeliefStore.InitializeAsync(CancellationToken)"/>
    /// or the <c>bifrost-schema</c> tool.
    /// </remarks>
    public static IServiceCollection AddPostgresBeliefStore(
        this IServiceCollection services,
        NpgsqlDataSource dataSource)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(dataSource);
        services.TryAddSingleton(ServiceFactory.Bind(dataSource, static (_, source) => new PostgresBeliefStore(source)));
        services.Replace(ServiceDescriptor.Singleton<IBeliefStore>(provider => provider.GetRequiredService<PostgresBeliefStore>()));
        return services;
    }
}

/// <summary>
/// Keeps Thompson-sampling beliefs in PostgreSQL, the system of record, so they survive cache
/// expiry, eviction and restarts, and concurrent updates from any number of nodes are never lost.
/// </summary>
/// <remarks>
/// <para>
/// Beta(alpha, beta) updates are commutative increments, so <see cref="UpdateBeliefAsync"/> is one
/// atomic <c>INSERT ... ON CONFLICT DO UPDATE</c> that adds to the stored counts: no lock, no
/// read-modify-write. The agent and category queries read the table through its primary key and
/// its <c>task_category</c> index, so every belief is listed as soon as its first write commits.
/// </para>
/// <para>
/// <see cref="ApplyOutcomeAsync"/> applies partial credit the same way. <see cref="SaveBeliefAsync"/>
/// replaces a belief outright and is last-writer-wins by definition; prefer <see cref="UpdateBeliefAsync"/>
/// or <see cref="ApplyOutcomeAsync"/> for observations. Rows live in
/// <c>bifrost_effects.agent_belief</c>. A runtime identity without DDL privileges needs usage on
/// <c>bifrost_effects</c> and select, insert and update on the table.
/// </para>
/// </remarks>
public sealed class PostgresBeliefStore : IBeliefStore
{
    private const string Columns = "agent_id, task_category, alpha, beta, observation_count, updated_at";

    private const string SelectOneSql = $"""
        SELECT {Columns} FROM bifrost_effects.agent_belief
        WHERE agent_id = $1 AND task_category = $2
        """;

    private const string SelectForAgentSql = $"""
        SELECT {Columns} FROM bifrost_effects.agent_belief
        WHERE agent_id = $1
        ORDER BY task_category
        """;

    private const string SelectForCategorySql = $"""
        SELECT {Columns} FROM bifrost_effects.agent_belief
        WHERE task_category = $1
        ORDER BY agent_id
        """;

    // $3/$4: the alpha/beta increments; the prior is added only when the row is created.
    private const string IncrementSql = """
        INSERT INTO bifrost_effects.agent_belief AS b (agent_id, task_category, alpha, beta, observation_count)
        VALUES ($1, $2, $5 + $3, $6 + $4, 1)
        ON CONFLICT (agent_id, task_category) DO UPDATE
        SET alpha = b.alpha + $3,
            beta = b.beta + $4,
            observation_count = b.observation_count + 1,
            updated_at = clock_timestamp()
        """;

    private const string ReplaceSql = """
        INSERT INTO bifrost_effects.agent_belief AS b (agent_id, task_category, alpha, beta, observation_count)
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (agent_id, task_category) DO UPDATE
        SET alpha = EXCLUDED.alpha,
            beta = EXCLUDED.beta,
            observation_count = EXCLUDED.observation_count,
            updated_at = clock_timestamp()
        """;

    private readonly NpgsqlDataSource _dataSource;

    /// <summary>Creates a belief store over the workload database reached by <paramref name="dataSource"/>.</summary>
    /// <param name="dataSource">A data source for the workload database.</param>
    public PostgresBeliefStore(NpgsqlDataSource dataSource)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        _dataSource = dataSource;
    }

    /// <summary>Applies the current <c>effects</c> store migrations, which own the belief table.</summary>
    /// <param name="cancellationToken">A cancellation token.</param>
    /// <returns>A task that completes when the schema is current.</returns>
    public async Task InitializeAsync(CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(_dataSource, cancellationToken);
        await using var transaction = await scope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        await InitializeAsync(transaction, cancellationToken);
        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
    }

    /// <summary>Applies the current <c>effects</c> store migrations inside the caller's read-committed migration transaction.</summary>
    /// <param name="transaction">The caller's migration transaction.</param>
    /// <param name="cancellationToken">A cancellation token.</param>
    /// <returns>A task that completes when the schema is current.</returns>
    public Task InitializeAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        return SchemaMigrator.ApplyAsync("effects", SchemaMigrator.CurrentTarget("effects"), transaction, cancellationToken);
    }

    /// <inheritdoc/>
    public async ValueTask<Result<AgentBelief>> GetBeliefAsync(
        string agentId,
        string taskCategory,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(agentId);
        ArgumentNullException.ThrowIfNull(taskCategory);

        await using var command = _dataSource.CreateCommand(SelectOneSql);
        PgParamBuilder.For(command.Parameters).Text(agentId).Text(taskCategory);
        var beliefs = await ReadBeliefsAsync(command, cancellationToken);
        return Result<AgentBelief>.Success(beliefs.Count > 0 ? beliefs[0] : AgentBelief.CreatePrior(agentId, taskCategory));
    }

    /// <inheritdoc/>
    public async ValueTask<Result<Unit>> UpdateBeliefAsync(
        string agentId,
        string taskCategory,
        bool success,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(agentId);
        ArgumentNullException.ThrowIfNull(taskCategory);

        await ExecuteIncrementAsync(
            agentId,
            taskCategory,
            success ? 1.0 : 0.0,
            success ? 0.0 : 1.0,
            AgentBelief.DefaultPriorAlpha,
            AgentBelief.DefaultPriorBeta,
            cancellationToken);
        return Result<Unit>.Success(Unit.Value);
    }

    /// <summary>
    /// Applies an outcome as one atomic increment: alpha grows by the credit and beta by one minus it.
    /// </summary>
    /// <param name="agentId">The agent identifier.</param>
    /// <param name="taskCategory">The task category.</param>
    /// <param name="outcome">The outcome; <see cref="AgentOutcome.Confidence"/>, when set, is the credit.</param>
    /// <param name="cancellationToken">A cancellation token.</param>
    /// <returns>A result indicating success.</returns>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when the credit is NaN or outside [0, 1].</exception>
    public async ValueTask<Result<Unit>> ApplyOutcomeAsync(
        string agentId,
        string taskCategory,
        AgentOutcome outcome,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(agentId);
        ArgumentNullException.ThrowIfNull(taskCategory);
        ArgumentNullException.ThrowIfNull(outcome);

        var credit = outcome.Confidence ?? (outcome.Success ? 1.0 : 0.0);
        if (!(credit >= 0.0 && credit <= 1.0))
        {
            throw new ArgumentOutOfRangeException(nameof(outcome), credit, "Outcome confidence must be between 0 and 1.");
        }

        await ExecuteIncrementAsync(
            agentId,
            taskCategory,
            credit,
            1.0 - credit,
            AgentBelief.DefaultPriorAlpha,
            AgentBelief.DefaultPriorBeta,
            cancellationToken);
        return Result<Unit>.Success(Unit.Value);
    }

    /// <inheritdoc/>
    public async ValueTask<Result<IReadOnlyList<AgentBelief>>> GetBeliefsForAgentAsync(
        string agentId,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(agentId);
        return Result<IReadOnlyList<AgentBelief>>.Success(await QueryBySingleKeyAsync(SelectForAgentSql, agentId, cancellationToken));
    }

    /// <inheritdoc/>
    public async ValueTask<Result<IReadOnlyList<AgentBelief>>> GetBeliefsForCategoryAsync(
        string taskCategory,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(taskCategory);
        return Result<IReadOnlyList<AgentBelief>>.Success(await QueryBySingleKeyAsync(SelectForCategorySql, taskCategory, cancellationToken));
    }

    /// <inheritdoc/>
    public async ValueTask<Result<Unit>> SaveBeliefAsync(
        AgentBelief belief,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(belief);
        ThrowIfInvalidShape(belief.Alpha, "belief.Alpha");
        ThrowIfInvalidShape(belief.Beta, "belief.Beta");
        ArgumentOutOfRangeException.ThrowIfNegative(belief.ObservationCount, "belief.ObservationCount");

        await using var command = _dataSource.CreateCommand(ReplaceSql);
        PgParamBuilder.For(command.Parameters)
            .Text(belief.AgentId)
            .Text(belief.TaskCategory)
            .Double(belief.Alpha)
            .Double(belief.Beta)
            .BigInt(belief.ObservationCount);
        await command.ExecuteNonQueryAsync(cancellationToken);
        return Result<Unit>.Success(Unit.Value);
    }

    private static void ThrowIfInvalidShape(double value, string paramName)
    {
        if (!double.IsFinite(value) || value <= 0.0)
        {
            throw new ArgumentOutOfRangeException(paramName, value, "Belief parameters must be finite and positive.");
        }
    }

    private async Task ExecuteIncrementAsync(
        string agentId,
        string taskCategory,
        double alphaDelta,
        double betaDelta,
        double priorAlpha,
        double priorBeta,
        CancellationToken cancellationToken)
    {
        await using var command = _dataSource.CreateCommand(IncrementSql);
        PgParamBuilder.For(command.Parameters)
            .Text(agentId)
            .Text(taskCategory)
            .Double(alphaDelta)
            .Double(betaDelta)
            .Double(priorAlpha)
            .Double(priorBeta);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private async Task<IReadOnlyList<AgentBelief>> QueryBySingleKeyAsync(
        string sql,
        string key,
        CancellationToken cancellationToken)
    {
        await using var command = _dataSource.CreateCommand(sql);
        PgParamBuilder.For(command.Parameters).Text(key);
        return await ReadBeliefsAsync(command, cancellationToken);
    }

    private static async Task<List<AgentBelief>> ReadBeliefsAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var beliefs = new List<AgentBelief>();
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            beliefs.Add(new AgentBelief
            {
                AgentId = row.String(0),
                TaskCategory = row.String(1),
                Alpha = row.Double(2),
                Beta = row.Double(3),
                ObservationCount = (int)Math.Min(row.Int64(4), int.MaxValue),
                UpdatedAt = new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(5), DateTimeKind.Utc)),
            });
        }

        return beliefs;
    }
}
