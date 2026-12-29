using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Services;
using Npgsql;
using Wolverine;

namespace Bifrost.PrAssurance;

/// <summary>The review worker's verified evidence for this head.</summary>
public sealed record ReviewAssessed(Guid EmissionId, ReviewSnapshot Snapshot, ArtifactRefV1 Evidence) : IWorkflowTerminalMessage;

/// <summary>The winning gate closed the repair without publication.</summary>
public sealed record RepairClosed(Guid EmissionId, ReviewSnapshot Snapshot, TerminalApproval Decision) : IWorkflowTerminalMessage;

/// <summary>The apply authority approved the exact isolated worker candidate for this base and head.</summary>
public sealed record PatchAuthorized(Guid EmissionId, ReviewSnapshot Snapshot, ArtifactRefV1 Candidate, TerminalApproval Decision)
    : IWorkflowTerminalMessage;

/// <summary>The case service's record of a terminal message accepted for the current generation.</summary>
public sealed record AssuranceCaseUpdate(Guid Id, Guid RunId, string Schema, string PayloadDigest);

/// <summary>The private candidate and winning authority retained for the trusted patch publisher.</summary>
public sealed record PatchPublicationIntent(Guid Id, ReviewSnapshot Snapshot, ArtifactRefV1 Candidate, TerminalApproval Decision);

internal static class AssuranceCaseStore
{
    internal static async Task MigrateAsync(NpgsqlDataSource dataSource, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand($"""
            CREATE SCHEMA IF NOT EXISTS {AssuranceHostDefinition.DocumentSchema};
            CREATE TABLE IF NOT EXISTS {AssuranceHostDefinition.DocumentSchema}.case_update (
                id uuid PRIMARY KEY,
                run_id uuid NOT NULL,
                payload jsonb NOT NULL
            );
            CREATE TABLE IF NOT EXISTS {AssuranceHostDefinition.DocumentSchema}.patch_publication_intent (
                id uuid PRIMARY KEY,
                payload jsonb NOT NULL
            );
            """);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    internal static async Task<AssuranceCaseUpdate?> LoadCaseUpdateAsync(NpgsqlTransaction tx, Guid id, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            $"SELECT payload::text FROM {AssuranceHostDefinition.DocumentSchema}.case_update WHERE id = $1",
            tx.Connection,
            tx);
        PgParamBuilder.For(cmd.Parameters).Uuid(id);
        return await cmd.ExecuteScalarAsync(ct) is string json
            ? JsonSerializer.Deserialize<AssuranceCaseUpdate>(json, AssuranceJson.Options)
            : null;
    }

    internal static async Task InsertCaseUpdateAsync(NpgsqlTransaction tx, AssuranceCaseUpdate update, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            $"INSERT INTO {AssuranceHostDefinition.DocumentSchema}.case_update (id, run_id, payload) VALUES ($1, $2, $3::jsonb)",
            tx.Connection,
            tx);
        PgParamBuilder.For(cmd.Parameters)
            .Uuid(update.Id)
            .Uuid(update.RunId)
            .Text(JsonSerializer.Serialize(update, AssuranceJson.Options));
        await cmd.ExecuteNonQueryAsync(ct);
    }

    internal static async Task InsertPublicationIntentAsync(NpgsqlTransaction tx, PatchPublicationIntent intent, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            $"INSERT INTO {AssuranceHostDefinition.DocumentSchema}.patch_publication_intent (id, payload) VALUES ($1, $2::jsonb)",
            tx.Connection,
            tx);
        PgParamBuilder.For(cmd.Parameters)
            .Uuid(intent.Id)
            .Text(JsonSerializer.Serialize(intent, AssuranceJson.Options));
        await cmd.ExecuteNonQueryAsync(ct);
    }

    internal static async Task<AssuranceCaseUpdate?> FindCaseUpdateByRunAsync(NpgsqlDataSource dataSource, Guid runId, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand(
            $"SELECT payload::text FROM {AssuranceHostDefinition.DocumentSchema}.case_update WHERE run_id = $1 LIMIT 1");
        PgParamBuilder.For(cmd.Parameters).Uuid(runId);
        return await cmd.ExecuteScalarAsync(ct) is string json
            ? JsonSerializer.Deserialize<AssuranceCaseUpdate>(json, AssuranceJson.Options)
            : null;
    }

    internal static async Task<PatchPublicationIntent?> LoadPublicationIntentAsync(NpgsqlDataSource dataSource, Guid id, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand(
            $"SELECT payload::text FROM {AssuranceHostDefinition.DocumentSchema}.patch_publication_intent WHERE id = $1");
        PgParamBuilder.For(cmd.Parameters).Uuid(id);
        return await cmd.ExecuteScalarAsync(ct) is string json
            ? JsonSerializer.Deserialize<PatchPublicationIntent>(json, AssuranceJson.Options)
            : null;
    }

    internal static async Task<IReadOnlyList<WorkflowEmissionReceipt>> ListEmissionsAsync(NpgsqlDataSource dataSource, string serviceSchema, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand(
            "SELECT payload::text FROM bifrost_server.workflow_emission_receipt WHERE service_schema = $1 ORDER BY emission_id");
        PgParamBuilder.For(cmd.Parameters).Text(serviceSchema);
        var list = new List<WorkflowEmissionReceipt>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var receipt = JsonSerializer.Deserialize<WorkflowEmissionReceipt>(reader.GetString(0), AssuranceJson.Options);
            if (receipt is not null)
            {
                list.Add(receipt);
            }
        }

        return list;
    }
}

/// <summary>Accepts each committed terminal occurrence once for its current case.</summary>
public static class AssuranceCaseHandler
{
    internal const string Assessed = "assurance.review-assessed.v1";
    internal const string Closed = "assurance.repair-closed.v1";
    internal const string Authorized = "assurance.patch-authorized.v1";

    /// <summary>Records the assessment and its evidence.</summary>
    public static Task Handle(ReviewAssessed message, Envelope envelope, WorkflowTransactions transactions, CancellationToken ct) =>
        RecordAsync(message, Assessed, envelope, transactions, ct);

    /// <summary>Records the gate that closed the repair.</summary>
    public static Task Handle(RepairClosed message, Envelope envelope, WorkflowTransactions transactions, CancellationToken ct) =>
        RecordAsync(message, Closed, envelope, transactions, ct);

    /// <summary>Records the exact candidate authorized for publication.</summary>
    public static Task Handle(PatchAuthorized message, Envelope envelope, WorkflowTransactions transactions, CancellationToken ct) =>
        RecordAsync(message, Authorized, envelope, transactions, ct);

    private static Task RecordAsync(IWorkflowTerminalMessage message, string schema, Envelope envelope, WorkflowTransactions transactions, CancellationToken ct) =>
        transactions.ExecuteAsync(ExecutionTransaction.Resume, message.EmissionId, envelope, async (context, token) =>
        {
            var receipt = await WorkflowEmissionReceipt.ReadCurrentAsync(context, message.EmissionId, envelope.Body, token);
            if (receipt is null)
            {
                return false;
            }

            if (receipt.Schema != schema || receipt.MessageVersion != 1)
            {
                throw new InvalidDataException("The terminal contract differs from the committed receipt.");
            }

            var update = new AssuranceCaseUpdate(receipt.Id, receipt.Completion.RunId, schema, receipt.PayloadDigest);
            if (await AssuranceCaseStore.LoadCaseUpdateAsync(context.Transaction, receipt.Id, token) is { } existing)
            {
                return existing == update ? false : throw new InvalidDataException("Conflicting terminal message.");
            }

            if (message is PatchAuthorized patch)
            {
                if (patch.Snapshot.Tenant != receipt.Completion.Tenant || patch.Snapshot.Scope != receipt.Completion.Scope ||
                    patch.Snapshot.Generation != receipt.Completion.Generation || patch.Decision != receipt.Completion.Approval ||
                    patch.Decision is not { Node: "approve-patch", Grant: RepairFinding.ApplyGrant, Outcome: "Approved" })
                {
                    throw new InvalidDataException("The candidate and its approval must belong to this case.");
                }

                await AssuranceCaseStore.InsertPublicationIntentAsync(
                    context.Transaction,
                    new PatchPublicationIntent(receipt.Id, patch.Snapshot, patch.Candidate, patch.Decision),
                    token);
            }

            await AssuranceCaseStore.InsertCaseUpdateAsync(context.Transaction, update, token);
            return true;
        }, ct);
}
