using System.Data;
using System.Globalization;
using System.Text;
using Bifrost.Schema.Postgres;
using Npgsql;

namespace Bifrost.Schema.Tool;

internal static class LegacyDependencyDrain
{
    internal static async Task<object> VerifyAsync(NpgsqlConnection connection, string schema, string key,
        string maximum, string burst, string rate, CancellationToken cancellationToken)
    {
        var portable = schema.StartsWith("bifrost_v3_", StringComparison.Ordinal) && schema.Length > "bifrost_v3_".Length;
        if ((!portable && schema != "bifrost_durable") || schema.Length > 63 ||
            schema.Any(c => !char.IsAsciiLetterLower(c) && !char.IsAsciiDigit(c) && c != '_') ||
            string.IsNullOrWhiteSpace(key) || Encoding.UTF8.GetByteCount(key) > 128 ||
            !int.TryParse(maximum, NumberStyles.None, CultureInfo.InvariantCulture, out var maxLive) || maxLive < 1 ||
            !int.TryParse(burst, NumberStyles.None, CultureInfo.InvariantCulture, out var capacity) || capacity < 1 ||
            !decimal.TryParse(rate, NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture, out var refill) || refill <= 0)
        {
            throw new ArgumentException("Supply the original inbox or portable runtime schema, named dependency and positive limits.");
        }

        var owner = PgIdentifier.Quote(schema);
        await using var tx = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        await using var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, tx);
        await readOnly.ExecuteNonQueryAsync(cancellationToken);
        var sql = portable ? $"""
            SELECT current_database(), statement_timestamp(),
                (SELECT count(*) FROM {owner}.work WHERE dependency_key=d.key),
                (SELECT generation::text FROM {owner}.runtime_namespace WHERE singleton)
            FROM {owner}.dependency AS d
            WHERE d.key=$1 AND d.max_live=$2 AND d.burst=$3 AND d.starts_per_second=$4
              AND EXISTS (SELECT FROM {owner}.runtime_namespace WHERE singleton AND namespace_name=$5 AND provider='postgresql' AND schema_version=4)
              AND NOT EXISTS (SELECT FROM {owner}.retained_dependency_permit WHERE dependency_key=$1)
              AND d.refilled_at <= statement_timestamp() AND d.tokens BETWEEN 0 AND d.burst
              AND least(d.burst, d.tokens+d.starts_per_second*extract(epoch FROM statement_timestamp()-d.refilled_at))=d.burst
              AND NOT EXISTS (SELECT FROM {owner}.work w WHERE w.dependency_key=d.key AND
                    (w.state NOT IN (3,4,6) OR w.claim_token IS NOT NULL OR w.claim_expires_at IS NOT NULL OR w.external_may_be_running))
            """ : $"""
            SELECT current_database(), statement_timestamp(),
                (SELECT count(*) FROM {owner}.work WHERE dependency_key=d.key),
                NULL::text
            FROM {owner}.dependency AS d
            WHERE d.key=$1 AND d.max_live=$2 AND d.burst=$3 AND d.starts_per_second=$4
              AND EXISTS (SELECT FROM {owner}.migration WHERE name='007_DependencyLimits.sql')
              AND d.refilled_at <= statement_timestamp() AND d.tokens BETWEEN 0 AND d.burst
              AND least(d.burst, d.tokens+d.starts_per_second*extract(epoch FROM statement_timestamp()-d.refilled_at))=d.burst
              AND NOT EXISTS (SELECT FROM {owner}.work w WHERE w.dependency_key=d.key AND
                    (w.state NOT IN (3,4,6) OR w.claim_token IS NOT NULL OR w.claim_expires_at IS NOT NULL))
            """;
        await using var check = new NpgsqlCommand(sql, connection, tx);
        PgParamBuilder.For(check.Parameters)
            .Text(key)
            .Int(maxLive)
            .Int(capacity)
            .Numeric(refill);
        if (portable) PgParamBuilder.For(check.Parameters).Text(schema);
        await using var rows = await check.ExecuteReaderAsync(cancellationToken);
        if (!await rows.ReadAsync(cancellationToken))
        {
            throw new InvalidOperationException("The source quota, full token balance and settled work or external permits could not be verified.");
        }

        var receipt = new
        {
            Database = rows.GetString(0), SourceSchema = schema, Dependency = key, MaximumConcurrent = maxLive,
            Burst = capacity, StartsPerSecond = refill, AvailableTokens = capacity,
            VerifiedAt = rows.GetDateTime(1), SettledWork = rows.GetInt64(2),
            RuntimeGeneration = PgRowReader.Over(rows).StringOrNull(3),
        };
        await rows.CloseAsync();
        await FencedCommit.CommitOnceAsync(tx, cancellationToken);
        return receipt;
    }
}
