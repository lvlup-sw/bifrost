using System.Collections.Immutable;
using System.Text.Json;

using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Workflow.Recovery;

internal static partial class RecoveryPostgresSnapshot
{
    private static async Task ReadSupervisorArtifactsAsync(NpgsqlTransaction snapshot, string documentSchema,
        ImmutableArray<RecoveryArtifactRegistration>.Builder output, CancellationToken cancellationToken)
    {
        const string diagnostic = "snapshot-supervisor-artifact-unregistered";
        await using var sqlExists = Command(snapshot, "SELECT to_regclass('bifrost_allocation.supervisor_launch') IS NOT NULL");
        if (await sqlExists.ExecuteScalarAsync(cancellationToken) is not true)
        {
            return;
        }

        await using var sqlCmd = Command(
            snapshot,
            "SELECT convert_to(payload::text, 'UTF8') FROM bifrost_allocation.supervisor_launch WHERE service_schema = $1 ORDER BY launch_id");
        PgParamBuilder.For(sqlCmd.Parameters).Text(documentSchema);
        await ReadSupervisorArtifactRowsAsync(sqlCmd, diagnostic, output, cancellationToken);
    }

    private static async Task ReadSupervisorArtifactRowsAsync(
        NpgsqlCommand command, string diagnostic, ImmutableArray<RecoveryArtifactRegistration>.Builder output,
        CancellationToken cancellationToken)
    {
        await using var rows = await command.ExecuteReaderAsync(cancellationToken);
        while (await rows.ReadAsync(cancellationToken))
        {
            byte[] utf8 = PgRowReader.Over(rows).Utf8Bytes(0);
            if (TryParseSupervisorArtifactRegistrationUtf8(utf8, diagnostic, out var registration) && registration is not null)
            {
                output.Add(registration);
            }
        }
    }

    private const int MissingObject = -1;
    private const int NullObject = -2;

    internal static bool TryParseSupervisorArtifactRegistrationUtf8(
        ReadOnlySpan<byte> utf8,
        string diagnostic,
        out RecoveryArtifactRegistration? registration)
    {
        registration = null;
        try
        {
            var reader = new Utf8JsonReader(utf8);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                throw new RecoveryAssemblyFailure(diagnostic, kind: RecoveryReferenceKind.Object);
            }

            int artifactStart = MissingObject;
            int artifactLen = 0;
            int regStart = MissingObject;
            int regLen = 0;
            int addressStart = -1;
            int addressLen = 0;
            bool hasRequest = false;

            while (reader.Read() && reader.TokenType != JsonTokenType.EndObject)
            {
                if (reader.TokenType != JsonTokenType.PropertyName)
                {
                    throw new RecoveryAssemblyFailure(diagnostic, kind: RecoveryReferenceKind.Object);
                }

                ReadSupervisorLaunchField(
                    ref reader,
                    diagnostic,
                    ref artifactStart,
                    ref artifactLen,
                    ref regStart,
                    ref regLen,
                    ref hasRequest,
                    ref addressStart,
                    ref addressLen);
            }

            if (reader.Read())
            {
                throw new RecoveryAssemblyFailure(diagnostic, kind: RecoveryReferenceKind.Object);
            }

            if (artifactStart < 0 && regStart < 0)
            {
                return false;
            }

            if (artifactStart < 0 || regStart < 0 || addressStart < 0)
            {
                throw new RecoveryAssemblyFailure(diagnostic, kind: RecoveryReferenceKind.Object);
            }

            var address = JsonSerializer.Deserialize(utf8.Slice(addressStart, addressLen), SupervisorArtifactJsonContext.Default.DispatchAddress);
            var artifact = JsonSerializer.Deserialize(utf8.Slice(artifactStart, artifactLen), SupervisorArtifactJsonContext.Default.WorkerResultArtifact);
            var parsedReg = JsonSerializer.Deserialize(utf8.Slice(regStart, regLen), SupervisorArtifactJsonContext.Default.RecoveryArtifactRegistration);
            if (address is null || artifact?.Reference is null || parsedReg?.Reference is not { } reference ||
                !RecoveryReference.IsSha256(parsedReg.Id) || parsedReg.RegisteredAt == default ||
                parsedReg.RetainUntil <= parsedReg.RegisteredAt || !RecoveryWorkerArtifactRegistrar.Matches(address, artifact, reference))
            {
                throw new RecoveryAssemblyFailure(diagnostic, address?.Tenant, RecoveryReferenceKind.Object);
            }

            registration = parsedReg;
            return true;
        }
        catch (Exception error) when (error is JsonException or ArgumentException or InvalidOperationException)
        {
            throw new RecoveryAssemblyFailure(diagnostic, kind: RecoveryReferenceKind.Object);
        }
    }

    private static void ReadSupervisorLaunchField(
        ref Utf8JsonReader reader,
        string diagnostic,
        ref int artifactStart,
        ref int artifactLen,
        ref int regStart,
        ref int regLen,
        ref bool hasRequest,
        ref int addressStart,
        ref int addressLen)
    {
        if (NameEquals(ref reader, "Artifact"u8, "artifact"u8))
        {
            ReadOptionalRawObjectBounds(ref reader, ref artifactStart, ref artifactLen, diagnostic);
            return;
        }

        if (NameEquals(ref reader, "ArtifactRegistration"u8, "artifactRegistration"u8))
        {
            ReadOptionalRawObjectBounds(ref reader, ref regStart, ref regLen, diagnostic);
            return;
        }

        if (NameEquals(ref reader, "Request"u8, "request"u8))
        {
            if (hasRequest || !reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                throw new RecoveryAssemblyFailure(diagnostic, kind: RecoveryReferenceKind.Object);
            }

            hasRequest = true;
            ReadRequestAddressBounds(ref reader, ref addressStart, ref addressLen, diagnostic);
            return;
        }

        reader.Skip();
    }

    private static void ReadOptionalRawObjectBounds(ref Utf8JsonReader reader, ref int start, ref int length, string diagnostic)
    {
        if (start != MissingObject || !reader.Read())
        {
            throw new RecoveryAssemblyFailure(diagnostic, kind: RecoveryReferenceKind.Object);
        }

        if (reader.TokenType == JsonTokenType.Null)
        {
            start = NullObject;
            return;
        }

        start = (int)reader.TokenStartIndex;
        if (reader.TokenType is JsonTokenType.StartObject or JsonTokenType.StartArray)
        {
            reader.Skip();
        }

        length = (int)reader.BytesConsumed - start;
    }

    private static void ReadRequestAddressBounds(ref Utf8JsonReader reader, ref int addressStart, ref int addressLen, string diagnostic)
    {
        while (reader.Read() && reader.TokenType != JsonTokenType.EndObject)
        {
            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                throw new RecoveryAssemblyFailure(diagnostic, kind: RecoveryReferenceKind.Object);
            }

            if (NameEquals(ref reader, "Address"u8, "address"u8))
            {
                if (addressStart >= 0)
                {
                    throw new RecoveryAssemblyFailure(diagnostic, kind: RecoveryReferenceKind.Object);
                }

                ReadRawValueBounds(ref reader, out addressStart, out addressLen, diagnostic);
                continue;
            }

            reader.Skip();
        }
    }
}
