using System.Collections.Immutable;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>Assembles persisted workload and physical-restore data against an independent recovery catalog.</summary>
[InventoryAssemblyFixtureRequired]
public sealed class RecoveryInventoryAssemblyTests
{
    internal const string TargetVariable = "BIFROST_INVENTORY_RECOVERY_TARGET";

    /// <summary>Seals exact executable and artifact requirements and rejects missing typed coverage or redirected versions.</summary>
    /// <returns>The test task.</returns>
    [Test]
    public async Task BuildsInventoryFromThreePostgresInstances()
    {
        var fields = Environment.GetEnvironmentVariable(TargetVariable)!.Split('|');
        var point = new RecoveryPosition(fields[0], uint.Parse(fields[1], CultureInfo.InvariantCulture), fields[2]);
        var target = new RecoveryAssemblyTarget("physical_fixture", fields[3], point, "inventory_fixture_point",
            DateTimeOffset.Parse(fields[4], CultureInfo.InvariantCulture));
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_INVENTORY_PROTECTED")!);
        await using var isolated = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_INVENTORY_ISOLATED")!);
        await using var independent = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_INVENTORY_CATALOG")!);
        var authority = new FixtureAuthority();
        var catalog = new PostgresRecoveryCatalog(independent, new RecoveryInventoryVerifier(authority));
        await catalog.InitializeAsync(point);
        var assembly = new RecoveryInventoryAssembly(source, isolated, catalog, authority);
        var success = await assembly.SealAsync(target);
        await Assert.That(success.Failures.Length).IsEqualTo(0).Because(string.Join(", ", success.Failures.Select(failure => failure.Code)));
        var references = success.Point!.Inventory.References;
        await Assert.That(references.Select(item => item.Kind).Distinct().Count()).IsEqualTo(8);
        var registered = references.Single(item => item.Kind == RecoveryReferenceKind.Object);
        await Assert.That(registered.Version).IsEqualTo("object_version_1");
        await Assert.That(registered.KeyVersion).IsEqualTo("key_version_1");
        await Assert.That(success.Point.RetainUntil < authority.Horizon).IsTrue();

        authority.OmitCoverage = true;
        var missing = await assembly.SealAsync(target);
        await Assert.That(missing.Failures.Single().Code).IsEqualTo("application-result-schema-uncovered");
        authority.OmitCoverage = false;
        authority.RedirectIsolatedReader = true;
        var redirected = await assembly.SealAsync(target);
        await Assert.That(redirected.Failures.Single().Code).IsEqualTo("restored-references-mismatch");
        authority.RedirectIsolatedReader = false;
        authority.RemoveKey = true;
        var missingKey = await assembly.SealAsync(target);
        await Assert.That(missingKey.Failures.Single().Code).IsEqualTo("artifact-key-unavailable");
        authority.RemoveKey = false;

        authority.AttestRetention = false;
        var noRetention = await assembly.SealAsync(target);
        await Assert.That(noRetention.Failures.Single().Code).IsEqualTo("artifact-retention-unverified");
        authority.AttestRetention = true;
        authority.ShortVersionRetention = true;
        var shortVersion = await assembly.SealAsync(target);
        await Assert.That(shortVersion.Failures.Single().Code).IsEqualTo("artifact-retention-insufficient");
        authority.ShortVersionRetention = false;
        authority.ShortKeyRetention = true;
        var shortKey = await assembly.SealAsync(target);
        await Assert.That(shortKey.Failures.Single().Code).IsEqualTo("artifact-key-retention-insufficient");
        authority.ShortKeyRetention = false;
        authority.RedirectRetention = true;
        var redirectedRetention = await assembly.SealAsync(target);
        await Assert.That(redirectedRetention.Failures.Single().Code).IsEqualTo("artifact-retention-mismatch");
        authority.RedirectRetention = false;

        await using var resultRedirect = source.CreateCommand("""
            UPDATE bifrost_allocation.work_result
            SET payload = convert_to(jsonb_set(convert_from(payload, 'UTF8')::jsonb, '{Schema}', '"other.schema.v1"')::text, 'UTF8')
            WHERE service_schema = 'fixture_documents'
            """);
        await resultRedirect.ExecuteNonQueryAsync();
        var wrongResultReader = await assembly.SealAsync(target);
        await Assert.That(wrongResultReader.Failures.Single().Code).IsEqualTo("result-activation-uncovered");
        await using var resetResult = source.CreateCommand("""
            UPDATE bifrost_allocation.work_result
            SET payload = convert_to(jsonb_set(convert_from(payload, 'UTF8')::jsonb, '{Schema}', '"fixture.result.v1"')::text, 'UTF8')
            WHERE service_schema = 'fixture_documents'
            """);
        await resetResult.ExecuteNonQueryAsync();

        await using var readResult = source.CreateCommand("SELECT payload FROM bifrost_allocation.work_result WHERE service_schema = 'fixture_documents'");
        const string UpdateResult = "UPDATE bifrost_allocation.work_result SET payload = convert_to((";
        const string FixtureScope = ")::text, 'UTF8') WHERE service_schema = 'fixture_documents'";
        var originalResult = (byte[])(await readResult.ExecuteScalarAsync())!;
        await RejectResultAsync(UpdateResult + "jsonb_set(convert_from(payload, 'UTF8')::jsonb, '{Address,Scope}', '\"wrong-scope\"')" + FixtureScope, "result-activation-uncovered");
        await RejectResultAsync(UpdateResult + "jsonb_set(convert_from(payload, 'UTF8')::jsonb, '{Payload}', '43')" + FixtureScope, "result-digest-mismatch");
        await RejectResultAsync(UpdateResult + "convert_from(payload, 'UTF8')::jsonb || jsonb_build_object('Payload', 43, 'Digest', $1)" + FixtureScope, "result-outcome-uncovered",
            Convert.ToHexStringLower(SHA256.HashData("43"u8)));

        async Task RejectResultAsync(string update, string diagnostic, string? digest = null)
        {
            await using var change = source.CreateCommand(update);
            if (digest is not null)
            {
                PgParamBuilder.For(change.Parameters).Text(digest);
            }

            await change.ExecuteNonQueryAsync();
            var rejected = await assembly.SealAsync(target);
            await Assert.That(rejected.Failures.Single().Code).IsEqualTo(diagnostic);
            await using var restore = source.CreateCommand("UPDATE bifrost_allocation.work_result SET payload = $1 WHERE service_schema = 'fixture_documents'");
            PgParamBuilder.For(restore.Parameters).Bytea(originalResult);
            await restore.ExecuteNonQueryAsync();
        }

        await using var artifactRedirect = source.CreateCommand("""
            UPDATE bifrost_allocation.supervisor_launch
            SET payload = jsonb_set(payload, '{Artifact,ObjectVersion}', '"other_object_version"')
            WHERE service_schema = 'fixture_documents' AND launch_id = '33333333-3333-4333-8333-333333333333'
            """);
        await Assert.That(await artifactRedirect.ExecuteNonQueryAsync()).IsEqualTo(1);
        var wrongArtifact = await assembly.SealAsync(target);
        await Assert.That(wrongArtifact.Failures.Single().Code).IsEqualTo("snapshot-supervisor-artifact-unregistered");
        await using var restoreArtifact = source.CreateCommand("""
            UPDATE bifrost_allocation.supervisor_launch
            SET payload = jsonb_set(payload, '{Artifact,ObjectVersion}', '"object_version_1"')
            WHERE service_schema = 'fixture_documents' AND launch_id = '33333333-3333-4333-8333-333333333333'
            """);
        await Assert.That(await restoreArtifact.ExecuteNonQueryAsync()).IsEqualTo(1);

        await using var mismatch = independent.CreateCommand("UPDATE bifrost_recovery.artifact_registration SET reference = '\\x00'::bytea");
        await mismatch.ExecuteNonQueryAsync();
        var staleReceipt = await assembly.SealAsync(target);
        await Assert.That(staleReceipt.Failures.Single().Code).IsEqualTo("artifact-registration-unverified");
    }

    private sealed class FixtureAuthority : IRecoveryInventoryAssemblyAuthority, IRecoveryArtifactReader
    {
        private readonly Dictionary<RecoveryReference, byte[]> bytes = [];
        private RecoverySnapshotRole role;

        internal DateTimeOffset Horizon { get; } = DateTimeOffset.UtcNow.AddHours(1);

        internal bool RedirectIsolatedReader { get; set; }

        internal bool OmitCoverage { get; set; }

        internal bool RemoveKey { get; set; }

        internal bool AttestRetention { get; set; } = true;

        internal bool ShortVersionRetention { get; set; }

        internal bool ShortKeyRetention { get; set; }

        internal bool RedirectRetention { get; set; }

        public ValueTask<RecoverySnapshotWitness?> VerifySnapshotAsync(RecoveryAssemblyTarget target, RecoverySnapshotRole snapshotRole,
            CancellationToken cancellationToken)
        {
            string instance = snapshotRole == RecoverySnapshotRole.Protected ? "protected_fixture" : "isolated_fixture";
            return ValueTask.FromResult<RecoverySnapshotWitness?>(new(target, snapshotRole, instance, $"observed-{instance}", target.Position,
                this.Horizon, new("fixture_documents", ["fixture_documents", "bifrost_allocation", "bifrost_server", "fixture_bus"], ["fixture_application"]),
                WorkloadWritesSettled: true, SourceDenied: snapshotRole == RecoverySnapshotRole.Isolated));
        }

        public ValueTask<RecoveryRetainedReference?> ResolveComponentAsync(RecoveryComponentRequirement component, CancellationToken cancellationToken)
        {
            byte[] content = Encoding.UTF8.GetBytes(component.CanonicalJson ?? ComponentPayload(component));
            string version = this.RedirectIsolatedReader && this.role == RecoverySnapshotRole.Isolated && component.Kind == RecoveryReferenceKind.SchemaReader
                ? "another_version" : "component_version";
            var reference = new RecoveryReference(component.Scope, component.Kind, component.Sha256, version, content.LongLength, Digest(content));
            this.bytes[reference] = content;
            return ValueTask.FromResult<RecoveryRetainedReference?>(new(reference, this.Horizon));
        }

        public async ValueTask<RecoveryApplicationReferenceEvidence?> EnumerateApplicationReferencesAsync(string domain,
            RecoveryApplicationReferenceContext snapshot, CancellationToken cancellationToken)
        {
            this.role = snapshot.Witness.Role;
            var references = ImmutableArray.CreateBuilder<RecoveryArtifactRegistration>();
            await using var query = new NpgsqlCommand("SELECT registration::text FROM fixture_bus.artifacts ORDER BY id",
                snapshot.Snapshot.Connection, snapshot.Snapshot);
            await using var rows = await query.ExecuteReaderAsync(cancellationToken);
            while (await rows.ReadAsync(cancellationToken))
            {
                references.Add(JsonSerializer.Deserialize<RecoveryArtifactRegistration>(rows.GetString(0))!);
            }

            return new(domain, snapshot.Witness.Target, snapshot.Witness.Role,
                "fixture-domain-proof", references.ToImmutable(), this.OmitCoverage ? [] : snapshot.ResultSchemas);
        }

        public ValueTask<RecoveryArtifactRead> OpenVerifiedVersionAsync(RecoveryReference reference, CancellationToken cancellationToken)
        {
            if (reference.Kind == RecoveryReferenceKind.Object && this.RemoveKey)
            {
                return ValueTask.FromResult<RecoveryArtifactRead>(new RecoveryArtifactRead.KeyUnavailable());
            }

            var payload = reference.Kind == RecoveryReferenceKind.Object ? Encoding.UTF8.GetBytes("fixture artifact") : this.bytes.GetValueOrDefault(reference);
            if (payload is null)
            {
                return ValueTask.FromResult<RecoveryArtifactRead>(new RecoveryArtifactRead.VersionUnavailable());
            }

            bool isObject = reference.Kind == RecoveryReferenceKind.Object;
            var attestedReference = isObject && this.RedirectRetention
                ? new RecoveryReference(reference.Scope, reference.Kind, reference.Location, reference.Version, reference.Size,
                    reference.Sha256, "another-key")
                : reference;
            DateTimeOffset? keyUntil = isObject ? this.Horizon : null;
            if (isObject && this.ShortKeyRetention)
            {
                keyUntil = this.Horizon.AddHours(-1);
            }

            var versionUntil = isObject && this.ShortVersionRetention ? this.Horizon.AddHours(-1) : this.Horizon;
            return ValueTask.FromResult<RecoveryArtifactRead>(new RecoveryArtifactRead.Available(new MemoryStream(payload))
            {
                Retention = !isObject || this.AttestRetention ? new(attestedReference, versionUntil, keyUntil) : null,
            });
        }

        private static string ComponentPayload(RecoveryComponentRequirement component) => component.Kind switch
        {
            RecoveryReferenceKind.CoordinatorExecutable => "fixture coordinator",
            RecoveryReferenceKind.CoordinatorBinding => "fixture binding",
            RecoveryReferenceKind.WorkerExecutable => "fixture worker",
            RecoveryReferenceKind.WorkerHandler => "fixture handler",
            _ => "fixture reader",
        };

        private static string Digest(byte[] content) => Convert.ToHexStringLower(SHA256.HashData(content));
    }
}

internal sealed class InventoryAssemblyFixtureRequiredAttribute() : SkipAttribute("Requires protected and isolated PostgreSQL snapshots and an independent catalog")
{
    public override Task<bool> ShouldSkip(TestRegisteredContext testContext) =>
        Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(RecoveryInventoryAssemblyTests.TargetVariable)));
}
