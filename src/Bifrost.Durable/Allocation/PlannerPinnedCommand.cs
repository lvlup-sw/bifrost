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

    private readonly NpgsqlBatch? batch;
    private readonly NpgsqlBatchCommand? command;
    private readonly NpgsqlCommand? directCommand;

    /// <summary>Initializes a new instance of the <see cref="PlannerPinnedCommand"/> class.</summary>
    /// <param name="sql">The statement to run behind the pin.</param>
    /// <param name="connection">The open connection.</param>
    /// <param name="transaction">The explicit transaction, if any.</param>
    /// <param name="alreadyPinnedInFunction">
    /// <see langword="true"/> when <paramref name="sql"/> invokes a PostgreSQL function whose <c>proconfig</c>
    /// already pins <c>enable_seqscan = off</c> and <c>jit = off</c>, allowing single-portal execution without
    /// mutating session state on <c>NoResetOnClose</c> connections. The statement can also call a function without
    /// pins that reads one row of a small table by its key, as <c>allow_grant</c> does, because its plan needs none.
    /// </param>
    public PlannerPinnedCommand(
        string sql,
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction = null,
        bool alreadyPinnedInFunction = false)
    {
        ArgumentException.ThrowIfNullOrEmpty(sql);
        ArgumentNullException.ThrowIfNull(connection);
        if (alreadyPinnedInFunction)
        {
            this.directCommand = new NpgsqlCommand(sql, connection, transaction);
        }
        else
        {
            this.batch = new NpgsqlBatch(connection, transaction);
            AddPin(this.batch);
            this.command = new NpgsqlBatchCommand(sql);
            this.batch.BatchCommands.Add(this.command);
        }
    }

    /// <summary>Gets the parameters of the pinned statement.</summary>
    public NpgsqlParameterCollection Parameters => this.directCommand is { } direct
        ? direct.Parameters
        : (this.command ?? throw new InvalidOperationException("Expected batch command.")).Parameters;

    /// <summary>Gets the connection the command runs on.</summary>
    public NpgsqlConnection? Connection => this.directCommand is { } direct
        ? direct.Connection
        : this.batch?.Connection;

    /// <summary>Gets or sets the explicit transaction the command runs in.</summary>
    public NpgsqlTransaction? Transaction
    {
        get => this.directCommand is { } direct ? direct.Transaction : this.batch?.Transaction;
        set
        {
            if (this.directCommand is { } direct)
            {
                direct.Transaction = value;
            }
            else if (this.batch is { } pinnedBatch)
            {
                pinnedBatch.Transaction = value;
            }
        }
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

    /// <summary>Prepares the statement on the connection.</summary>
    /// <param name="cancellationToken">Cancels the prepare.</param>
    /// <returns>A task that completes when the statement is prepared.</returns>
    public Task PrepareAsync(CancellationToken cancellationToken) => this.directCommand is { } direct
        ? direct.PrepareAsync(cancellationToken)
        : (this.batch ?? throw new InvalidOperationException("Expected batch.")).PrepareAsync(cancellationToken);

    /// <summary>Runs the statement and returns a reader positioned on its result.</summary>
    /// <param name="cancellationToken">Cancels the execution.</param>
    /// <returns>The reader.</returns>
    public async Task<NpgsqlDataReader> ExecuteReaderAsync(CancellationToken cancellationToken)
    {
        if (this.directCommand is { } direct)
        {
            return await direct.ExecuteReaderAsync(cancellationToken);
        }

        var reader = await (this.batch ?? throw new InvalidOperationException("Expected batch.")).ExecuteReaderAsync(cancellationToken);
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

    /// <summary>Runs the statement and returns the first column of its first row.</summary>
    /// <param name="cancellationToken">Cancels the execution.</param>
    /// <returns>The value, or <see langword="null"/> when there is no row.</returns>
    public async Task<object?> ExecuteScalarAsync(CancellationToken cancellationToken)
    {
        if (this.directCommand is { } direct)
        {
            return await direct.ExecuteScalarAsync(cancellationToken);
        }

        await using var reader = await this.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) ? reader.GetValue(0) : null;
    }

    /// <summary>Runs the statement and discards any rows.</summary>
    /// <param name="cancellationToken">Cancels the execution.</param>
    /// <returns>A task that completes when the statement has run.</returns>
    public Task ExecuteNonQueryAsync(CancellationToken cancellationToken) => this.directCommand is { } direct
        ? direct.ExecuteNonQueryAsync(cancellationToken)
        : (this.batch ?? throw new InvalidOperationException("Expected batch.")).ExecuteNonQueryAsync(cancellationToken);

    /// <inheritdoc />
    public ValueTask DisposeAsync() => this.directCommand is { } direct
        ? direct.DisposeAsync()
        : (this.batch ?? throw new InvalidOperationException("Expected batch.")).DisposeAsync();
}
