using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Wolverine;
using Bifrost.Services;

namespace Bifrost.Durable.Tests;

// Private spike contracts. The transport ID identifies an attempt, EmissionId identifies the application fact.
public sealed record ProbePatchAuthorized(Guid EmissionId, WorkflowRunIdentity Run, long Revision, string End,
    Guid Cursor, Guid Decision, string Actor, string Grant, string Candidate) : IWorkflowTerminalMessage;
public sealed record ProbeRepairClosed(Guid EmissionId, WorkflowRunIdentity Run, long Revision, string End, Guid Cursor,
    Guid Decision, DurableApprovalOutcome Outcome, string? Actor, string Grant) : IWorkflowTerminalMessage;
public sealed record ProbePublicationIntent(Guid Id, string Tenant, string Candidate);
public sealed record ProbeCase(Guid Id, Guid AuthorizedBy);
public sealed record ProbePublishPatch(Guid EmissionId);
public sealed record ProbePublisherDelivery(Guid Id, Guid EmissionId);
public sealed record ProbeCaseDelivery(Guid Id, Guid EmissionId, string? DeduplicationId);

internal static class TerminalEmissionProbe
{
    internal const string SpendGate = "authorize-repair";
    internal const string SpendGrant = "assurance.repair.spend";
    internal const string PatchGate = "approve-patch";
    internal const string Grant = "assurance.repair.apply";
    internal const string PatchEnd = "publication-authorized";
    internal const string ClosedEnd = "closed-without-change";
    internal const string PatchSchema = "assurance.patch-authorized.v1";

    internal static string ArtifactDigest { get; } = HashProjectionAssembly();

    private static string HashProjectionAssembly()
    {
        using var file = File.OpenRead(typeof(TerminalEmissionProbe).Assembly.Location);
        return Convert.ToHexStringLower(SHA256.HashData(file));
    }

    internal const string ClosedSchema = "assurance.repair-closed.v1";

    internal static WorkflowRunIdentity Run(CompletionReceipt receipt) =>
        new(receipt.Tenant, receipt.Scope, receipt.Generation, receipt.Workflow, receipt.GraphDigest) { ActivationId = receipt.ActivationId };

    internal static ProbePatchAuthorized Authorize(string candidate, CompletionReceipt receipt)
    {
        if (candidate.Length != 64 || candidate.Any(ch => !char.IsAsciiHexDigitLower(ch)))
        {
            throw new JsonException("The candidate must be a lowercase SHA-256 digest.");
        }

        var ticket = receipt.Approval ?? throw new InvalidOperationException("Expected non-null value.");
        return ticket is { Node: PatchGate, Grant: Grant, Outcome: "Approved", Actor: { } actor }
            ? new(receipt.EmissionId, Run(receipt), receipt.Revision, receipt.End, ticket.CursorId, ticket.DecisionId, actor, Grant, candidate)
            : throw new InvalidOperationException("A winning apply decision is required.");
    }

    internal static ProbeRepairClosed Close(string candidate, CompletionReceipt receipt)
    {
        var ticket = receipt.Approval ?? throw new InvalidOperationException("Expected non-null value.");
        return new(receipt.EmissionId, Run(receipt), receipt.Revision, receipt.End, ticket.CursorId, ticket.DecisionId,
            Enum.Parse<DurableApprovalOutcome>(ticket.Outcome), ticket.Actor, ticket.Grant);
    }

    // The run key includes tenant, scope (also forked rerun scopes), generation and workflow version.
    internal static Guid EmissionId(WorkflowRunDocument run, string end)
    {
        var identity = FormattableString.Invariant($"bifrost:end:v1:{run.Id:N}:{run.Run.ActivationId}:{run.Revision}:{end}");
        return new Guid(SHA256.HashData(Encoding.UTF8.GetBytes(identity)).AsSpan(0, 16));
    }

    internal static Task<ProbePatchAuthorized> RecoverPatchAsync(WorkflowTransactions transactions, WorkflowRunIdentity run,
        Guid cursor, Guid decisionId, CancellationToken ct) =>
        transactions.ExecuteAsync(ExecutionTransaction.Resume, cursor, null, async (context, token) =>
        {
            await PostgresAllocator.LockGenerationAsync(context.Transaction, run.Tenant, run.Scope, token);
            var patch = await ReadPatchAsync(context, run, cursor, token);
            return patch.Decision == decisionId ? patch : throw new InvalidDataException("A different approval won.");
        }, ct);

    internal static async Task<ProbePatchAuthorized> ReadPatchAsync(WorkflowTransactionContext context, WorkflowRunIdentity run,
        Guid cursor, CancellationToken token)
    {
        string serviceSchema = SqlDeliveryAndEmissionStore.SchemaOf(context);
        var kernelRow = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
            dataSource: null,
            context.Transaction.Connection!,
            context.Transaction,
            run.Tenant,
            run.Workflow.Name,
            run.Workflow.Version,
            run.Scope,
            token);
        var finished = kernelRow is null ? null : EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(kernelRow);
        var decision = await EmbeddedWorkflowKernelStore.TryFindKernelApprovalDocumentOnConnectionAsync(
            context.Transaction.Connection!,
            context.Transaction,
            serviceSchema,
            cursor,
            token);
        if (finished?.Run != run || finished.NextNode is not null || decision?.Run != run ||
            decision.Node != PatchGate || decision.Outcome != DurableApprovalOutcome.Approved || decision.DecisionId is null || decision.Actor is null)
        {
            throw new InvalidDataException("The winning approval and terminal run are required.");
        }

        var id = EmissionId(finished, PatchEnd);
        var receipt = await SqlDeliveryAndEmissionStore.LoadEmissionAsync(context, id, token);
        if (receipt is null || receipt.Schema != PatchSchema || receipt.PayloadDigest != Digest(receipt.Payload))
        {
            throw new InvalidDataException("Missing or inconsistent committed emission receipt.");
        }

        var patch = JsonSerializer.Deserialize<ProbePatchAuthorized>(receipt.Payload, JsonSerializerOptions.Web);
        if (patch is null || patch.EmissionId != id || patch.Run != run || patch.Revision != finished.Revision ||
            patch.End != PatchEnd || patch.Cursor != cursor || patch.Decision != decision.DecisionId || patch.Actor != decision.Actor ||
            patch.Grant != Grant || patch.Candidate != finished.State.GetString())
        {
            throw new InvalidDataException("The committed receipt does not identify the approved candidate.");
        }

        return patch;
    }

    internal static string Digest(string text) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text)));
}

internal static class TerminalProbeStore
{
    internal static async Task EnsureTableAsync(Npgsql.NpgsqlConnection conn, Npgsql.NpgsqlTransaction? tx, string schema, CancellationToken ct)
    {
        await using var cmd = new Npgsql.NpgsqlCommand(
            $"""
            CREATE TABLE IF NOT EXISTS {PgIdentifier.Quote(schema)}.terminal_probe_record (
                kind text NOT NULL,
                id uuid NOT NULL,
                payload jsonb NOT NULL,
                PRIMARY KEY (kind, id)
            )
            """,
            conn,
            tx);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    internal static async Task<T?> LoadAsync<T>(Npgsql.NpgsqlConnection conn, Npgsql.NpgsqlTransaction? tx, string schema, Guid id, CancellationToken ct) where T : class
    {
        await using var cmd = new Npgsql.NpgsqlCommand(
            $"""SELECT payload::text FROM {PgIdentifier.Quote(schema)}.terminal_probe_record WHERE kind = $1 AND id = $2""",
            conn,
            tx);
        PgParamBuilder.For(cmd.Parameters)
            .Text(typeof(T).Name)
            .Uuid(id);
        return await cmd.ExecuteScalarAsync(ct) is string json
            ? JsonSerializer.Deserialize<T>(json, JsonSerializerOptions.Web)
            : null;
    }

    internal static async Task<List<T>> ListAsync<T>(Npgsql.NpgsqlDataSource source, string schema, CancellationToken ct) where T : class
    {
        await using var cmd = source.CreateCommand(
            $"""SELECT payload::text FROM {PgIdentifier.Quote(schema)}.terminal_probe_record WHERE kind = $1 ORDER BY id""");
        PgParamBuilder.For(cmd.Parameters).Text(typeof(T).Name);
        var list = new List<T>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            if (JsonSerializer.Deserialize<T>(reader.GetString(0), JsonSerializerOptions.Web) is { } item)
            {
                list.Add(item);
            }
        }

        return list;
    }

    internal static async Task StoreAsync<T>(WorkflowTransactionContext context, Guid id, T value, bool insertOnly, CancellationToken ct) where T : class
    {
        string schema = context.Documents.DocumentStore.SchemaName;
        string sql = insertOnly
            ? $"""INSERT INTO {PgIdentifier.Quote(schema)}.terminal_probe_record (kind, id, payload) VALUES ($1, $2, $3::jsonb)"""
            : $"""INSERT INTO {PgIdentifier.Quote(schema)}.terminal_probe_record (kind, id, payload) VALUES ($1, $2, $3::jsonb) ON CONFLICT (kind, id) DO UPDATE SET payload = EXCLUDED.payload""";
        await using var cmd = new Npgsql.NpgsqlCommand(sql, context.Transaction.Connection!, context.Transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(typeof(T).Name)
            .Uuid(id)
            .Text(JsonSerializer.Serialize(value, JsonSerializerOptions.Web));
        await cmd.ExecuteNonQueryAsync(ct);
    }
}

public static class TerminalProbeCaseHandler
{
    public static Task Handle(ProbePatchAuthorized message, Envelope envelope, WorkflowTransactions transactions, CancellationToken ct) =>
        ConsumeAsync(message, envelope, transactions, ct);

    internal static Task ConsumeAsync(ProbePatchAuthorized message, Envelope? envelope, WorkflowTransactions transactions, CancellationToken ct) =>
        transactions.ExecuteAsync(ExecutionTransaction.Resume, message.EmissionId, envelope, async (context, token) =>
        {
            var run = message.Run;
            var generation = await PostgresAllocator.LockGenerationAsync(context.Transaction, run.Tenant, run.Scope, token);
            var authorized = await TerminalEmissionProbe.ReadPatchAsync(context, run, message.Cursor, token);
            if (authorized != message || (envelope is not null &&
                !envelope.Body.Span.SequenceEqual(JsonSerializer.SerializeToUtf8Bytes(authorized, JsonSerializerOptions.Web))))
            {
                throw new InvalidDataException("The delivered payload conflicts with the original approval or pinned codec.");
            }

            if (envelope is not null)
            {
                await TerminalProbeStore.StoreAsync(context, envelope.Id, new ProbeCaseDelivery(envelope.Id, message.EmissionId, envelope.DeduplicationId), insertOnly: false, token);
            }

            if (generation != run.Generation)
            {
                return false;
            }

            var intent = new ProbePublicationIntent(message.EmissionId, run.Tenant, message.Candidate);
            if (await TerminalProbeStore.LoadAsync<ProbePublicationIntent>(context.Transaction.Connection!, context.Transaction, context.Documents.DocumentStore.SchemaName, intent.Id, token) is { } original)
            {
                return original == intent ? false : throw new InvalidDataException("Conflicting publication intent.");
            }

            await TerminalProbeStore.StoreAsync(context, intent.Id, intent, insertOnly: true, token);
            await TerminalProbeStore.StoreAsync(context, WorkflowRunDocument.Key(run), new ProbeCase(WorkflowRunDocument.Key(run), intent.Id), insertOnly: true, token);
            await context.Outbox.SendAsync(new ProbePublishPatch(intent.Id));
            return true;
        }, ct);
}

// The probe stops at the publisher boundary. Count each physical delivery by envelope ID.
public static class TerminalProbePublisherHandler
{
    public static Task Handle(ProbePublishPatch command, Envelope envelope, WorkflowTransactions transactions, CancellationToken ct) =>
        transactions.ExecuteAsync(ExecutionTransaction.Resume, command.EmissionId, envelope, async (context, token) =>
        {
            await TerminalProbeStore.StoreAsync(context, envelope.Id, new ProbePublisherDelivery(envelope.Id, command.EmissionId), insertOnly: false, token);
            return true;
        }, ct);
}
