using Npgsql;

namespace Bifrost.Durable.Allocation;

/// <summary>
/// Runs one SQL statement with <c>enable_seqscan = off</c> and <c>jit = off</c> in force for that statement's
/// transaction only, in the same round trip.
/// </summary>
/// <remarks>
/// Bifrost data sources use <c>NoResetOnClose = true</c>, so a session-level <c>SET</c> on a pooled connection
/// leaks to the connection's next user. This command sends <see cref="PinSql"/> as the first statement of an
/// <see cref="NpgsqlBatch"/>. The batch shares one implicit transaction (or the caller's explicit one), and
/// <c>set_config(..., true)</c> ends with it. PostgreSQL plans a statement at Bind, after the pin statement has
/// executed, so custom and cached generic plans are both built with the pinned settings.
/// </remarks>
internal sealed class PlannerPinnedCommand : IAsyncDisposable
{
    /// <summary>The transaction-local planner pin. Add it as the first command of any batch that needs it.</summary>
    internal const string PinSql =
        "SELECT set_config('enable_seqscan', 'off', true) AS " + PinColumn + ", set_config('jit', 'off', true) AS bifrost_planner_pin_jit";

    private const string PinColumn = "bifrost_planner_pin";

    private readonly NpgsqlBatch batch;
    private readonly NpgsqlBatchCommand command;

    /// <summary>Initializes a new instance of the <see cref="PlannerPinnedCommand"/> class.</summary>
    /// <param name="sql">The statement to run behind the pin.</param>
    /// <param name="connection">The open connection.</param>
    /// <param name="transaction">The explicit transaction, if any.</param>
    public PlannerPinnedCommand(string sql, NpgsqlConnection connection, NpgsqlTransaction? transaction = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(sql);
        ArgumentNullException.ThrowIfNull(connection);
        this.batch = new NpgsqlBatch(connection, transaction);
        AddPin(this.batch);
        this.command = new NpgsqlBatchCommand(sql);
        this.batch.BatchCommands.Add(this.command);
    }

    /// <summary>Gets the parameters of the pinned statement.</summary>
    public NpgsqlParameterCollection Parameters => this.command.Parameters;

    /// <summary>Gets the connection the command runs on.</summary>
    public NpgsqlConnection? Connection => this.batch.Connection;

    /// <summary>Gets or sets the explicit transaction the command runs in.</summary>
    public NpgsqlTransaction? Transaction
    {
        get => this.batch.Transaction;
        set => this.batch.Transaction = value;
    }

    /// <summary>Adds the planner pin as the next command of <paramref name="batch"/>.</summary>
    /// <param name="batch">The batch; call before adding the statements the pin must cover.</param>
    public static void AddPin(NpgsqlBatch batch)
    {
        ArgumentNullException.ThrowIfNull(batch);
        batch.BatchCommands.Add(new NpgsqlBatchCommand(PinSql));
    }

    /// <summary>
    /// Moves a batch reader past the pin's result so it is positioned on the next statement's result. It moves only
    /// when the reader is on the pin's result, identified by its column name.
    /// </summary>
    /// <param name="reader">The reader returned for a batch whose first command is the pin.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>A task that completes when the reader is on the next result.</returns>
    public static async Task SkipPinAsync(NpgsqlDataReader reader, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(reader);
        if (reader.FieldCount > 0 && string.Equals(reader.GetName(0), PinColumn, StringComparison.Ordinal))
        {
            await reader.NextResultAsync(cancellationToken);
        }
    }

    /// <summary>Prepares both statements on the connection.</summary>
    /// <param name="cancellationToken">Cancels the prepare.</param>
    /// <returns>A task that completes when the statements are prepared.</returns>
    public Task PrepareAsync(CancellationToken cancellationToken) => this.batch.PrepareAsync(cancellationToken);

    /// <summary>Runs the batch and returns a reader positioned on the pinned statement's result.</summary>
    /// <param name="cancellationToken">Cancels the execution.</param>
    /// <returns>The reader.</returns>
    public async Task<NpgsqlDataReader> ExecuteReaderAsync(CancellationToken cancellationToken)
    {
        var reader = await this.batch.ExecuteReaderAsync(cancellationToken);
        try
        {
            await SkipPinAsync(reader, cancellationToken);
            return reader;
        }
        catch
        {
            await reader.DisposeAsync();
            throw;
        }
    }

    /// <summary>Runs the batch and returns the first column of the pinned statement's first row.</summary>
    /// <param name="cancellationToken">Cancels the execution.</param>
    /// <returns>The value, or <see langword="null"/> when there is no row.</returns>
    public async Task<object?> ExecuteScalarAsync(CancellationToken cancellationToken)
    {
        await using var reader = await this.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) ? reader.GetValue(0) : null;
    }

    /// <summary>Runs the batch and discards any rows.</summary>
    /// <param name="cancellationToken">Cancels the execution.</param>
    /// <returns>A task that completes when the batch has run.</returns>
    public Task ExecuteNonQueryAsync(CancellationToken cancellationToken) => this.batch.ExecuteNonQueryAsync(cancellationToken);

    /// <inheritdoc />
    public ValueTask DisposeAsync() => this.batch.DisposeAsync();
}
