using System.Collections.Immutable;
using System.Text.Json;

using Npgsql;

using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow.Recovery;

internal static partial class RecoveryPostgresSnapshot
{
    private static async Task ReadSupervisorArtifactsAsync(NpgsqlTransaction snapshot, string schema, string documentSchema,
        ImmutableArray<RecoveryArtifactRegistration>.Builder output, CancellationToken cancellationToken)
    {
        const string diagnostic = "snapshot-supervisor-artifact-unregistered";
        await using (var sqlExists = Command(snapshot, "SELECT to_regclass('bifrost_allocation.supervisor_launch') IS NOT NULL"))
        {
            if (await sqlExists.ExecuteScalarAsync(cancellationToken) is true)
            {
                await using var sqlCmd = Command(
                    snapshot,
                    "SELECT payload::text FROM bifrost_allocation.supervisor_launch WHERE service_schema = $1 ORDER BY launch_id");
                sqlCmd.Parameters.AddWithValue(documentSchema);
                await ReadSupervisorArtifactRowsAsync(sqlCmd, diagnostic, output, cancellationToken);
            }
        }

        var table = $"{schema}.mt_doc_workflowsupervisorlaunch";
        await using (var exists = Command(snapshot, "SELECT to_regclass($1) IS NOT NULL"))
        {
            exists.Parameters.AddWithValue(table);
            if (await exists.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return;
            }
        }

        await using var command = Command(snapshot, $"SELECT data::text FROM {table} ORDER BY id");
        await ReadSupervisorArtifactRowsAsync(command, diagnostic, output, cancellationToken);
    }

    private static async Task ReadSupervisorArtifactRowsAsync(
        NpgsqlCommand command, string diagnostic, ImmutableArray<RecoveryArtifactRegistration>.Builder output,
        CancellationToken cancellationToken)
    {
        await using var rows = await command.ExecuteReaderAsync(cancellationToken);
        while (await rows.ReadAsync(cancellationToken))
        {
            using var document = Parse(rows.GetString(0), diagnostic);
            var artifactJson = ReadMember(document.RootElement, "Artifact", diagnostic, insensitive: true);
            var registrationJson = ReadMember(document.RootElement, "ArtifactRegistration", diagnostic, insensitive: true);
            if (artifactJson.ValueKind is JsonValueKind.Undefined or JsonValueKind.Null &&
                registrationJson.ValueKind is JsonValueKind.Undefined or JsonValueKind.Null)
            {
                continue;
            }

            try
            {
                var request = ReadMember(document.RootElement, "Request", diagnostic, insensitive: true);
                var addressJson = ReadMember(request, "Address", diagnostic, insensitive: true);
                var address = addressJson.Deserialize(SupervisorArtifactJsonContext.Default.DispatchAddress);
                var artifact = artifactJson.Deserialize(SupervisorArtifactJsonContext.Default.WorkerResultArtifact);
                var registration = registrationJson.Deserialize(SupervisorArtifactJsonContext.Default.RecoveryArtifactRegistration);
                if (address is null || artifact?.Reference is null || registration?.Reference is not { } reference ||
                    !RecoveryReference.IsSha256(registration.Id) || registration.RegisteredAt == default ||
                    registration.RetainUntil <= registration.RegisteredAt || !RecoveryWorkerArtifactRegistrar.Matches(address, artifact, reference))
                {
                    throw new RecoveryAssemblyFailure(diagnostic, address?.Tenant, RecoveryReferenceKind.Object);
                }

                output.Add(registration);
            }
            catch (Exception error) when (error is JsonException or ArgumentException or InvalidOperationException)
            {
                throw new RecoveryAssemblyFailure(diagnostic, kind: RecoveryReferenceKind.Object);
            }
        }
    }
}
