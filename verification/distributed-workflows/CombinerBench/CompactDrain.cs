using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

// One instance per physical connection, owned by its single drainer.
// The result is all-or-abort. Never use this to acknowledge a partial batch.
internal sealed class CompactDrain(NpgsqlConnection db) : IAsyncDisposable
{
    private readonly NpgsqlCommand command = new("SELECT compact_drain($1,$2,$3,$4,$5)", db);

    internal async Task PrepareAsync()
    {
        var parameters = PgParamBuilder.For(command.Parameters);
        parameters.AddReusableColumn<int>(NpgsqlDbType.Integer);
        parameters.AddReusableColumn<int>(NpgsqlDbType.Integer);
        parameters.AddReusable(NpgsqlDbType.Integer, 0);
        parameters.AddReusable(NpgsqlDbType.Bigint, 0L);
        parameters.AddReusable(NpgsqlDbType.Integer, 0);
        await command.PrepareAsync();
    }

    internal async Task CommitAsync(int[] ids, int term, long version, int next)
    {
        var parameters = PgParamBuilder.For(command.Parameters);
        using var source = PooledUnnestColumn<int>.WrapBorrowed(ids);
        using var keys = parameters.BindColumn(0, source);
        using var attempts = parameters.BindColumn<int>(1, source.Count);
        for (int i = 0; i < source.Count; i++)
        {
            attempts[i] = checked(keys[i] + 100);
        }

        Set(2, term);
        Set(3, version);
        Set(4, next);
        if (await command.ExecuteScalarAsync() is not long confirmed || confirmed != checked(version + 1))
        {
            throw new InvalidOperationException("unconfirmed batch");
        }
    }

    private void Set<T>(int index, T value) =>
        ((NpgsqlParameter<T>)command.Parameters[index]).TypedValue = value;

    public ValueTask DisposeAsync() => command.DisposeAsync();
}
