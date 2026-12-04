using System.Text.Json;

using Bifrost.Schema;

using Npgsql;

if (args is not (["status" or "plan", _] or ["apply", _, _]))
{
    Console.Error.WriteLine("Usage: bifrost-schema status|plan STORE or bifrost-schema apply STORE MIGRATION");
    return 64;
}

var connectionString = Environment.GetEnvironmentVariable("BIFROST_SCHEMA_CONNECTION");
if (string.IsNullOrWhiteSpace(connectionString))
{
    Console.Error.WriteLine("Set BIFROST_SCHEMA_CONNECTION to the selected store's connection string.");
    return 64;
}

try
{
    using var cancel = new CancellationTokenSource();
    Console.CancelKeyPress += (_, e) =>
    {
        e.Cancel = true;
        cancel.Cancel();
    };
    await using var connection = new NpgsqlConnection(connectionString);
    await connection.OpenAsync(cancel.Token).ConfigureAwait(false);
    await using var tx = await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancel.Token).ConfigureAwait(false);
    var operation = args[0];
    SchemaPlan plan;
    if (operation == "apply")
    {
        plan = await SchemaMigrator.ApplyAsync(args[1], args[2], tx, cancel.Token).ConfigureAwait(false);
    }
    else
    {
        await using var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, tx);
        await readOnly.ExecuteNonQueryAsync(cancel.Token).ConfigureAwait(false);
        plan = await SchemaMigrator.PlanAsync(args[1], tx, cancel.Token).ConfigureAwait(false);
    }

    await tx.CommitAsync(cancel.Token).ConfigureAwait(false);
    Console.WriteLine(JsonSerializer.Serialize(new { Operation = operation, Plan = plan }));
    return 0;
}
catch (OperationCanceledException)
{
    return 130;
}
catch (Exception ex) when (ex is NpgsqlException or InvalidOperationException or ArgumentException)
{
    Console.Error.WriteLine(ex.Message);
    return 1;
}
