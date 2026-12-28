using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

// One instance per physical connection, owned by its single drainer.
// The result is all-or-abort. Never use this to acknowledge a partial batch.
internal sealed class CompactDrain(NpgsqlConnection db) : IAsyncDisposable
{
    private readonly NpgsqlCommand command = new("SELECT compact_drain($1,$2,$3,$4,$5)", db);
    private int[] attempts = [];

    internal async Task PrepareAsync()
    {
        command.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = PgParamBuilder.ArrayType(NpgsqlDbType.Integer) });
        command.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = PgParamBuilder.ArrayType(NpgsqlDbType.Integer) });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer });
        command.Parameters.Add(new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlDbType.Bigint });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer });
        await command.PrepareAsync();
    }

    internal async Task CommitAsync(int[] ids, int term, long version, int next)
    {
        if (attempts.Length != ids.Length)
        {
            attempts = new int[ids.Length];
        }

        for (int i = 0; i < ids.Length; i++)
        {
            attempts[i] = checked(ids[i] + 100);
        }

        Set(0, ids);
        Set(1, attempts);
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
