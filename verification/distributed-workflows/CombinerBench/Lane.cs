using System.Diagnostics;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

// Baseline pacing and per-item SQL used by the sustained comparison.
internal static class Lane
{
    internal static async ValueTask PaceAsync(Func<int> depth, int cap)
    {
        int seen = depth();
        long start = Stopwatch.GetTimestamp(), changed = start;
        while (seen > 0 && seen < cap)
        {
            await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
            long now = Stopwatch.GetTimestamp();
            int count = depth();
            if (count != seen)
            {
                seen = count;
                changed = now;
            }
            else if (Stopwatch.GetElapsedTime(changed, now).TotalMicroseconds >= 50)
            {
                return;
            }

            if (Stopwatch.GetElapsedTime(start, now).TotalMicroseconds >= 1000)
            {
                return;
            }
        }
    }

    internal static async Task<string[]> FinishAsync(NpgsqlConnection db, int[] ids, int term,
        long? version = null, int turn = 0)
    {
        await using var command = new NpgsqlCommand(version.HasValue
            ? "SELECT * FROM drain($1,$2,$3,$4,$5)"
            : "SELECT * FROM finish($1,$2,$3)", db);
        using var idsColumn = PooledUnnestColumn<int>.CopyFrom((ReadOnlySpan<int>)ids);
        using var attemptsColumn = PooledUnnestColumn<int>.Rent(ids.Length);
        for (int i = 0; i < ids.Length; i++)
        {
            attemptsColumn[i] = ids[i] + 100;
        }

        var p = PgParamBuilder.For(command.Parameters);
        p.Array(NpgsqlDbType.Integer, idsColumn)
            .Array(NpgsqlDbType.Integer, attemptsColumn)
            .Int(term);
        if (version.HasValue)
        {
            p.BigInt(version.Value)
                .Int(turn);
        }

        var results = new string[ids.Length];
        await using var reader = await command.ExecuteReaderAsync();
        int count = 0;
        while (await reader.ReadAsync())
        {
            if (reader.GetInt64(0) != count + 1)
            {
                throw new InvalidOperationException("ordinal mismatch");
            }

            results[count++] = reader.GetString(1);
        }

        if (count != ids.Length || await reader.NextResultAsync())
        {
            throw new InvalidOperationException("result shape");
        }

        return results;
    }
}
