using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Strategos.Services;
using Strategos.Durable.Workflow;
using Strategos.Execution.Continuation;
using Marten;
using Npgsql;

namespace Strategos.Samples.OrderExport;

internal enum PublicationDisposition
{
    Superseded,
    Waiting,
    Paused,
    Advisory,
    Created,
    Existing,
}

internal sealed record PublicationResult(PublicationDisposition Disposition, string? Path = null, string? Sha256 = null);

internal sealed class ExportPublication(NpgsqlDataSource source, IDocumentStore documents, string candidates, string destination)
{
    // The fixture's ingress and publisher share this session lock. Publication does not hold a database transaction.
    internal Task<DispatchIntent?> StartAsync(
        DurableCoordinator coordinator, WorkflowRunIdentity run, ExportState initial, WorkflowActivationInputs inputs, CancellationToken ct) =>
        this.WithGenerationGuardAsync(run, (_, token) =>
            coordinator.StartAsync(run, JsonSerializer.SerializeToElement(initial, ExportJson.Default.ExportState), inputs, token), ct);

    internal Task<PublicationResult> PublishAsync(WorkflowRunIdentity run, bool paused, bool advisory, CancellationToken ct) =>
        this.WithGenerationGuardAsync(run, async (connection, token) =>
        {
            await using var active = new NpgsqlCommand(
                """
                SELECT generation FROM strategos_allocation.generation
                WHERE tenant = $1 AND scope = $2
                """, connection);
            active.Parameters.AddWithValue(run.Tenant);
            active.Parameters.AddWithValue(run.Scope);
            if (await active.ExecuteScalarAsync(token) is not long generation || generation != run.Generation)
            {
                return new PublicationResult(PublicationDisposition.Superseded);
            }

            await using var session = documents.QuerySession();
            var work = await session.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(run), token);
            if (work is null || work.Run with { ActivationId = run.ActivationId } != run
                || work.State.Deserialize(ExportJson.Default.ExportState) is not { Result: { } output } state)
            {
                return new PublicationResult(PublicationDisposition.Waiting);
            }

            if (paused)
            {
                return new PublicationResult(PublicationDisposition.Paused);
            }

            if (output.Source != state.Source || output.Rows != state.Rows.Length ||
                !ExportSourceSnapshot.Matches(state.Source, state.Rows))
            {
                throw new InvalidOperationException("The committed export does not identify the pinned source snapshot.");
            }

            var artifact = output.Artifact;
            string prefix = new OperationKey(run.Tenant).Value + "/";
            if (!artifact.Location.StartsWith(prefix, StringComparison.Ordinal) || output.EffectId == Guid.Empty)
            {
                throw new InvalidOperationException("The result has no eligible tenant artifact.");
            }

            var bytes = await File.ReadAllBytesAsync(LocalExportWorker.FilePath(candidates, artifact.Location), token);
            string digest = LocalExportWorker.Digest(bytes);
            if (artifact.Sha256 != digest || bytes.LongLength != artifact.Length)
            {
                throw new InvalidOperationException("The committed candidate does not match immutable artifact metadata.");
            }

            if (advisory)
            {
                return new PublicationResult(PublicationDisposition.Advisory, Sha256: digest);
            }

            string relative = $"{prefix}{new OperationKey(run.Scope).Value}/{run.Generation}/{output.EffectId:N}.csv";
            string path = LocalExportWorker.FilePath(destination, relative);
            bool created = await LocalExportWorker.StoreImmutableAsync(path, bytes, token);
            return new PublicationResult(created ? PublicationDisposition.Created : PublicationDisposition.Existing, path, digest);
        }, ct);

    private async Task<T> WithGenerationGuardAsync<T>(
        WorkflowRunIdentity run, Func<NpgsqlConnection, CancellationToken, Task<T>> work, CancellationToken ct)
    {
        // A collision only serializes another scope. The authoritative generation read still uses the full tenant and scope.
        long key = BinaryPrimitives.ReadInt64BigEndian(SHA256.HashData(
            Encoding.UTF8.GetBytes($"order-export-publication\0{run.Tenant}\0{run.Scope}")));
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
