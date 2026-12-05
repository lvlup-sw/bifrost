using System.Collections.Immutable;
using System.Text.Json;

using Npgsql;

using Strategos.Durable.Workflow.Supervisor;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow.Recovery;

internal static partial class RecoveryPostgresSnapshot
{
    private static readonly JsonSerializerOptions SupervisorArtifactJson = new() { PropertyNameCaseInsensitive = true };

    private static async Task ReadSupervisorArtifactsAsync(NpgsqlTransaction snapshot, string schema,
        ImmutableArray<RecoveryArtifactRegistration>.Builder output, CancellationToken ct)
    {
        const string diagnostic = "snapshot-supervisor-artifact-unregistered";
        var table = $"{schema}.mt_doc_workflowsupervisorlaunch";
        await using (var exists = Command(snapshot, "SELECT to_regclass($1) IS NOT NULL"))
        {
            exists.Parameters.AddWithValue(table);
            if (await exists.ExecuteScalarAsync(ct).ConfigureAwait(false) is not true)
            {
                return;
            }
        }

        await using var command = Command(snapshot, $"SELECT data::text FROM {table} ORDER BY id");
        await using var rows = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await rows.ReadAsync(ct).ConfigureAwait(false))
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
                var address = addressJson.Deserialize<DispatchAddress>(SupervisorArtifactJson);
                var artifact = artifactJson.Deserialize<WorkerResultArtifact>(SupervisorArtifactJson);
                var registration = registrationJson.Deserialize<RecoveryArtifactRegistration>(SupervisorArtifactJson);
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
