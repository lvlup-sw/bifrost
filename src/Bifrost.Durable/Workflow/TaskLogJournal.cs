using System.Security.Cryptography;
using System.Text;

using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>Immutable attribution supplied by the trusted worker host for one launch.</summary>
public sealed record TaskLogIdentity(Guid RunId, Guid TaskId, Guid LaunchId, string Branch, string Step, int Attempt, string Worker);

/// <summary>Independent, append-only, bounded diagnostic log for one deployment and tenant.</summary>
/// <remarks>Use a trusted redactor before storage. Never pass unfiltered application payloads or credentials.</remarks>
public sealed class TaskLogJournal
{
    private readonly NpgsqlDataSource source;
    private readonly string deployment;
    private readonly string tenant;
    private readonly Func<string, string> redact;
    private readonly int byteLimit;

    /// <summary>Creates a writer using the same deployment name as the operations document schema.</summary>
    public TaskLogJournal(NpgsqlDataSource source, string deployment, string tenant, Func<string, string> redact,
        int byteLimit = 8388608)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentException.ThrowIfNullOrWhiteSpace(deployment);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentNullException.ThrowIfNull(redact);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(byteLimit);
        this.source = source;
        this.deployment = deployment;
        this.tenant = tenant;
        this.redact = redact;
        this.byteLimit = byteLimit;
    }

    /// <summary>Installs log tables before enabling capture.</summary>
    public async Task InstallAsync(CancellationToken cancellationToken = default)
    {
        await using var sql = this.source.CreateCommand("""
            SELECT pg_advisory_xact_lock(581003);
            CREATE SCHEMA IF NOT EXISTS bifrost_diagnostics;
            CREATE TABLE IF NOT EXISTS bifrost_diagnostics.run_budget(
                deployment text NOT NULL, tenant text NOT NULL, run_id uuid NOT NULL, used int NOT NULL,
                PRIMARY KEY(deployment,tenant,run_id));
            CREATE TABLE IF NOT EXISTS bifrost_diagnostics.task_log(
                deployment text NOT NULL, tenant text NOT NULL, launch_id uuid NOT NULL, run_id uuid NOT NULL,
                task_id uuid NOT NULL, branch text NOT NULL, step text NOT NULL, attempt int NOT NULL, worker text NOT NULL,
                expected int NOT NULL DEFAULT 0, complete boolean NOT NULL DEFAULT false, truncated boolean NOT NULL DEFAULT false,
                PRIMARY KEY(deployment,tenant,launch_id));
            CREATE INDEX IF NOT EXISTS run_logs ON bifrost_diagnostics.task_log(deployment,tenant,run_id,task_id,attempt);
            CREATE TABLE IF NOT EXISTS bifrost_diagnostics.segment(
                deployment text NOT NULL, tenant text NOT NULL, launch_id uuid NOT NULL, sequence int NOT NULL,
                bytes bytea NOT NULL, digest bytea NOT NULL, PRIMARY KEY(deployment,tenant,launch_id,sequence));
            """);
        await sql.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Appends one UTF-8 segment at its zero-based sequence. False indicates a retained gap or truncation.</summary>
    public async Task<bool> AppendAsync(TaskLogIdentity task, int sequence, string text, bool final,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(task);
        ArgumentNullException.ThrowIfNull(text);
        ArgumentOutOfRangeException.ThrowIfNegative(sequence);
        if (task.RunId == Guid.Empty || task.TaskId == Guid.Empty || task.LaunchId == Guid.Empty || task.Attempt < 1 ||
            !Valid(task.Branch) || !Valid(task.Step) || !Valid(task.Worker))
            throw new ArgumentException("Invalid log identity.", nameof(task));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(text.Length, 8192);
        var bytes = Encoding.UTF8.GetBytes(this.redact(text));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(bytes.Length, 8192);
        ArgumentOutOfRangeException.ThrowIfZero(bytes.Length);
        var digest = SHA256.HashData(bytes);
        await using var connection = await this.source.OpenConnectionAsync(cancellationToken);
        await using var tx = await connection.BeginTransactionAsync(cancellationToken);
        await using var ensure = Command("""
            INSERT INTO bifrost_diagnostics.task_log(deployment,tenant,launch_id,run_id,task_id,branch,step,attempt,worker)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT DO NOTHING
            """);
        Bind(ensure);
        await ensure.ExecuteNonQueryAsync(cancellationToken);
        await using var load = Command("""
            SELECT expected,complete,truncated FROM bifrost_diagnostics.task_log
            WHERE deployment=$1 AND tenant=$2 AND launch_id=$3 AND run_id=$4 AND task_id=$5
                AND branch=$6 AND step=$7 AND attempt=$8 AND worker=$9 FOR UPDATE
            """);
        Bind(load);
        int expected;
        bool complete;
        bool truncated;
        await using (var row = await load.ExecuteReaderAsync(cancellationToken))
        {
            if (!await row.ReadAsync(cancellationToken)) throw new InvalidOperationException("Log identity mismatch.");
            expected = row.GetInt32(0);
            complete = row.GetBoolean(1);
            truncated = row.GetBoolean(2);
        }

        if (sequence < expected)
        {
            await using var replay = Command("""
                SELECT digest=$5 FROM bifrost_diagnostics.segment
                WHERE deployment=$1 AND tenant=$2 AND launch_id=$3 AND sequence=$4
                """);
            replay.Parameters.AddWithValue(sequence);
            replay.Parameters.AddWithValue(digest);
            if (await replay.ExecuteScalarAsync(cancellationToken) is true && final == (complete && sequence == expected - 1))
                return true;
            throw new InvalidOperationException("Conflicting log segment.");
        }

        if (complete) throw new InvalidOperationException("Log is sealed.");
        if (truncated) return false;
        bool accepted = expected == sequence && bytes.Length <= this.byteLimit;
        if (accepted)
        {
            await using var budget = new NpgsqlCommand("""
                INSERT INTO bifrost_diagnostics.run_budget AS b VALUES ($1,$2,$3,$4)
                ON CONFLICT (deployment,tenant,run_id) DO UPDATE SET used=b.used+$4 WHERE b.used <= $5-$4
                """, connection, tx);
            budget.Parameters.AddWithValue(this.deployment);
            budget.Parameters.AddWithValue(this.tenant);
            budget.Parameters.AddWithValue(task.RunId);
            budget.Parameters.AddWithValue(bytes.Length);
            budget.Parameters.AddWithValue(this.byteLimit);
            accepted = await budget.ExecuteNonQueryAsync(cancellationToken) == 1;
        }

        if (accepted)
        {
            await using var append = Command("INSERT INTO bifrost_diagnostics.segment VALUES ($1,$2,$3,$4,$5,$6)");
            append.Parameters.AddWithValue(sequence);
            append.Parameters.AddWithValue(bytes);
            append.Parameters.AddWithValue(digest);
            await append.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var update = Command("""
            UPDATE bifrost_diagnostics.task_log SET expected=$4, complete=$5, truncated=$6
            WHERE deployment=$1 AND tenant=$2 AND launch_id=$3
            """);
        update.Parameters.AddWithValue(accepted ? expected + 1 : expected);
        update.Parameters.AddWithValue(accepted && final);
        update.Parameters.AddWithValue(!accepted);
        await update.ExecuteNonQueryAsync(cancellationToken);
        await tx.CommitAsync(cancellationToken);
        return accepted;

        NpgsqlCommand Command(string sql)
        {
            var command = new NpgsqlCommand(sql, connection, tx);
            command.Parameters.AddWithValue(this.deployment);
            command.Parameters.AddWithValue(this.tenant);
            command.Parameters.AddWithValue(task.LaunchId);
            return command;
        }

        void Bind(NpgsqlCommand command)
        {
            command.Parameters.AddWithValue(task.RunId);
            command.Parameters.AddWithValue(task.TaskId);
            command.Parameters.AddWithValue(task.Branch);
            command.Parameters.AddWithValue(task.Step);
            command.Parameters.AddWithValue(task.Attempt);
            command.Parameters.AddWithValue(task.Worker);
        }

        static bool Valid(string label) => !string.IsNullOrWhiteSpace(label) && label.Length <= 128;
    }
}
