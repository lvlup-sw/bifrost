using System.Text;

using Bifrost.Buffers;
using Bifrost.Concurrency;
using Bifrost.Postgres;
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
        var digest = Utf8Sha256.Digest(bytes);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.source, cancellationToken);
        var connection = connectionScope.Connection;
        await using var tx = await connection.BeginTransactionAsync(cancellationToken);
        await using var ensure = this.TaskCommand(tx, task.LaunchId, """
            INSERT INTO bifrost_diagnostics.task_log(deployment,tenant,launch_id,run_id,task_id,branch,step,attempt,worker)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT DO NOTHING
            """);
        Bind(ensure, task);
        await ensure.ExecuteNonQueryAsync(cancellationToken);
        await using var load = this.TaskCommand(tx, task.LaunchId, """
            SELECT expected,complete,truncated FROM bifrost_diagnostics.task_log
            WHERE deployment=$1 AND tenant=$2 AND launch_id=$3 AND run_id=$4 AND task_id=$5
                AND branch=$6 AND step=$7 AND attempt=$8 AND worker=$9 FOR UPDATE
            """);
        Bind(load, task);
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
            await using var replay = this.TaskCommand(tx, task.LaunchId, """
                SELECT digest=$5 FROM bifrost_diagnostics.segment
                WHERE deployment=$1 AND tenant=$2 AND launch_id=$3 AND sequence=$4
                """);
            PgParamBuilder.For(replay.Parameters)
                .Int(sequence)
                .Bytea(digest);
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
            PgParamBuilder.For(budget.Parameters)
                .Text(this.deployment)
                .Text(this.tenant)
                .Uuid(task.RunId)
                .Int(bytes.Length)
                .Int(this.byteLimit);
            accepted = await budget.ExecuteNonQueryAsync(cancellationToken) == 1;
        }

        if (accepted)
        {
            await using var append = this.TaskCommand(tx, task.LaunchId, "INSERT INTO bifrost_diagnostics.segment VALUES ($1,$2,$3,$4,$5,$6)");
            PgParamBuilder.For(append.Parameters)
                .Int(sequence)
                .Bytea(bytes)
                .Bytea(digest);
            await append.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var update = this.TaskCommand(tx, task.LaunchId, """
            UPDATE bifrost_diagnostics.task_log SET expected=$4, complete=$5, truncated=$6
            WHERE deployment=$1 AND tenant=$2 AND launch_id=$3
            """);
        PgParamBuilder.For(update.Parameters)
            .Int(accepted ? expected + 1 : expected)
            .Bool(accepted && final)
            .Bool(!accepted);
        await update.ExecuteNonQueryAsync(cancellationToken);
        await FencedCommit.CommitOnceAsync(tx, cancellationToken);
        return accepted;

        static void Bind(NpgsqlCommand command, TaskLogIdentity task)
        {
            PgParamBuilder.For(command.Parameters)
                .Uuid(task.RunId)
                .Uuid(task.TaskId)
                .Text(task.Branch)
                .Text(task.Step)
                .Int(task.Attempt)
                .Text(task.Worker);
        }

        static bool Valid(string label) => !string.IsNullOrWhiteSpace(label) && label.Length <= 128;
    }

    private NpgsqlCommand TaskCommand(NpgsqlTransaction transaction, Guid launchId, string sql)
    {
        using var setup = ResourceAcquisition.Own(new NpgsqlCommand(sql, transaction.Connection, transaction));
        PgParamBuilder.For(setup.Value.Parameters)
            .Text(this.deployment)
            .Text(this.tenant)
            .Uuid(launchId);
        return setup.Transfer();
    }
}
