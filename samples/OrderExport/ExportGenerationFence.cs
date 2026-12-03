using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;

using Npgsql;

namespace Strategos.Samples.OrderExport;

internal sealed class ExportGenerationFence(NpgsqlDataSource source)
{
    internal async Task<T> ExecuteAsync<T>(
        string tenant, string scope, Func<NpgsqlConnection, CancellationToken, Task<T>> work, CancellationToken ct)
    {
        // The sample ingress, worker and publisher serialize generation changes and file acceptance.
        // A key collision only adds serialization. Each caller still checks the full identity.
        long key = BinaryPrimitives.ReadInt64BigEndian(SHA256.HashData(
            Encoding.UTF8.GetBytes($"order-export-publication\0{tenant}\0{scope}")));
        await using var connection = await source.OpenConnectionAsync(ct);
        await using var acquire = new NpgsqlCommand("SELECT pg_advisory_lock($1)", connection);
        acquire.Parameters.AddWithValue(key);
        await acquire.ExecuteNonQueryAsync(ct);
        try
        {
            return await work(connection, ct);
        }
        finally
        {
            await using var release = new NpgsqlCommand("SELECT pg_advisory_unlock($1)", connection);
            release.Parameters.AddWithValue(key);
            await release.ExecuteNonQueryAsync(CancellationToken.None);
        }
    }
}
