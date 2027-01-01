using System.Security.Cryptography;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Postgres;

namespace Bifrost.Durable.Tests;

/// <summary>Verifies that the isolated restore and off-site reference inventory close the same recovery point.</summary>
public sealed class RecoveryInventoryTests
{
    private static readonly RecoveryPosition Target = new("7398472037850231724", 2, "1/0000001a");
    private static readonly DateTimeOffset RecordedAt = new(2026, 11, 28, 14, 0, 0, TimeSpan.Zero);

    /// <summary>Null is an allowed value for an optional object but still consumes its one field.</summary>
    [Test]
    public async Task SupervisorSnapshotRequiresUniqueFieldsAndOneDocument()
    {
        const string diagnostic = "invalid-launch";
        await Assert.That(RecoveryPostgresSnapshot.TryParseSupervisorArtifactRegistrationUtf8(
            """{"Artifact":null,"artifactRegistration":null}"""u8, diagnostic, out _)).IsFalse();
        await Assert.That(() => RecoveryPostgresSnapshot.TryParseSupervisorArtifactRegistrationUtf8(
            """{"Artifact":null,"artifact":null}"""u8, diagnostic, out _)).Throws<RecoveryAssemblyFailure>();
        await Assert.That(() => RecoveryPostgresSnapshot.TryParseSupervisorArtifactRegistrationUtf8(
            """{"artifactRegistration":null,"ArtifactRegistration":null}"""u8, diagnostic, out _)).Throws<RecoveryAssemblyFailure>();
        await Assert.That(() => RecoveryPostgresSnapshot.TryParseSupervisorArtifactRegistrationUtf8(
            "{} {}"u8, diagnostic, out _)).Throws<RecoveryAssemblyFailure>();
    }

    /// <summary>Rejects another timeline or a WAL gap before opening retained objects.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task RequiresExactTargetAndContinuousArchiveCoverage()
    {
        var reader = new FixtureReader();
        var verifier = new RecoveryInventoryVerifier(reader);
        var reference = Artifact("orders", "export", "v1", "key-v1", [1, 2]);
        var proposed = new RecoveryInventory("backup-v7", new string('a', 64), Target, "point-v1", RecordedAt, [reference]);
        var restored = Restored(proposed);

        var result = await verifier.VerifyAsync(proposed, restored with { RestoredAt = new(Target.SystemIdentifier, 3, "1/1A") });
        await Assert.That(result.Single().Code).IsEqualTo("restore-target-mismatch");
        result = await verifier.VerifyAsync(proposed, restored with { BackupManifestSha256 = new string('b', 64) });
        await Assert.That(result.Single().Code).IsEqualTo("backup-manifest-mismatch");
        result = await verifier.VerifyAsync(proposed, restored with { ArchivedThrough = new(Target.SystemIdentifier, 2, "1/19") });
        await Assert.That(result.Single().Code).IsEqualTo("wal-coverage-incomplete");
        result = await verifier.VerifyAsync(proposed, restored with { References = [] });
        await Assert.That(result.Single().Code).IsEqualTo("restored-references-mismatch");
        await Assert.That(reader.Reads).IsEqualTo(0);
    }

    /// <summary>Checks exact version, key, size and digest and attaches failures to the owning scope.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task FindsCorruptAndUnavailableArtifactsIndependently()
    {
        var orders = Artifact("orders", "export", "v1", "key-v1", [1, 2]);
        var reviews = Artifact("reviews", "review", "v2", "key-v2", [3, 4]);
        var executions = Artifact("executions", "report", "v3", "key-v3", [5, 6]);
        var reader = new FixtureReader();
        reader.Versions[(orders.Location, orders.Version, orders.KeyVersion)] = [4, 2];
        reader.Versions[(reviews.Location, reviews.Version, "new-key")] = [3, 4];
        var verifier = new RecoveryInventoryVerifier(reader);
        var proposed = new RecoveryInventory("backup-v7", new string('a', 64), Target, "point-v1", RecordedAt, [reviews, orders, executions]);

        var failures = await verifier.VerifyAsync(proposed, Restored(proposed));
        await Assert.That(failures.Select(failure => (failure.Scope, failure.Code))).IsEquivalentTo(new (string?, string)[]
        {
            ("orders", "artifact-integrity-mismatch"),
            ("reviews", "artifact-key-unavailable"),
            ("executions", "artifact-version-unavailable"),
        });

        reader.Versions[(orders.Location, orders.Version, orders.KeyVersion)] = [1, 2, 3];
        reader.Versions[(reviews.Location, reviews.Version, reviews.KeyVersion)] = [3, 4];
        reader.Versions[(executions.Location, executions.Version, executions.KeyVersion)] = [5, 6];
        failures = await verifier.VerifyAsync(proposed, Restored(proposed));
        await Assert.That(failures.Single().Scope).IsEqualTo("orders");
        reader.Versions[(orders.Location, orders.Version, orders.KeyVersion)] = [1, 2];
        await Assert.That(await verifier.VerifyAsync(proposed, Restored(proposed))).IsEmpty();
    }

    /// <summary>
    /// The inventory lists the published programs that a service needs, and a changed byte fails it (task 4.2). The
    /// snapshot of a database lists the program that a pointer of the service selects and the program that a run of the
    /// service pins, each with the SHA-256 of its stored bytes, and no program of another service. The retained copy of a
    /// program verifies when its bytes are the same, and a copy with one changed byte fails. A restored database whose
    /// program bytes no longer match their key fails the snapshot.
    /// </summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task TheInventoryListsPublishedProgramsAndAChangedByteFailsIt()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var token = deadline.Token;
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(source, token))
        {
            var connection = connectionScope.Connection;
            await using (var allocator = await connection.BeginTransactionAsync(token))
            {
                await new Bifrost.Durable.Allocation.PostgresAllocator().InitializeAsync(allocator, token);
                await FencedCommit.CommitOnceAsync(allocator, token);
            }

            await using var workflow = await connection.BeginTransactionAsync(token);
            await Bifrost.Schema.SchemaMigrator.ApplyAsync("workflow", Bifrost.Schema.SchemaMigrator.CurrentTarget("workflow"), workflow, token);
            await FencedCommit.CommitOnceAsync(workflow, token);
        }

        byte[] selected = "program selected by the pointer"u8.ToArray();
        byte[] pinned = "program pinned by a run"u8.ToArray();
        byte[] other = "program of another service"u8.ToArray();
        byte[] foreignOnly = "program referenced only by another service"u8.ToArray();
        string selectedKey = Convert.ToHexStringLower(SHA256.HashData(selected));
        string pinnedKey = Convert.ToHexStringLower(SHA256.HashData(pinned));
        foreach (var bytes in new[] { selected, pinned, other, foreignOnly })
        {
            await using var publish = source.CreateCommand("""
                INSERT INTO bifrost_server.portable_program (tenant, graph_digest, program, format, semantics_version, publisher)
                VALUES ('t', encode(sha256($1), 'hex'), $1, 4, 1, 'amy')
                """);
            PgParamBuilder.For(publish.Parameters).Bytea(bytes);
            await publish.ExecuteNonQueryAsync(token);
        }

        await using (var pointer = source.CreateCommand("""
            INSERT INTO bifrost_server.portable_program_pointer (tenant, service_schema, service_key, graph_digest, activation_id, activated_by)
            VALUES ('t', 'svc', 'orders', $1, 'a1', 'amy'),
                   ('t', 'elsewhere', 'other', encode(sha256($2), 'hex'), 'a2', 'amy'),
                   ('t', 'elsewhere', 'foreign-only', encode(sha256($3), 'hex'), 'a3', 'amy')
            """))
        {
            PgParamBuilder.For(pointer.Parameters)
                .Text(selectedKey)
                .Bytea(other)
                .Bytea(foreignOnly);
            await pointer.ExecuteNonQueryAsync(token);
        }

        await using (var run = source.CreateCommand("""
            INSERT INTO bifrost_server.workflow_run
                (run_id, service_schema, tenant, workflow_name, workflow_version, scope, generation, deployment_id, graph_digest, status, revision, format)
            VALUES (gen_random_uuid(), 'svc', 't', 'flow', 1, 'pinned', 1, 'a0', $1, 'Waiting', 1, 4),
                   (gen_random_uuid(), 'svc', 't', 'flow', 1, 'kernel-pinned', 1, 'a0', encode(sha256($2), 'hex'), 'Running', 1, 0),
                   (gen_random_uuid(), 'svc', 't', 'compiled', 1, 'compiled-only', 1, 'a-compiled', repeat('f', 64), 'Running', 1, 0),
                   (gen_random_uuid(), 'elsewhere', 't', 'foreign-flow', 1, 'foreign-pinned', 1, 'a3', encode(sha256($3), 'hex'), 'Running', 1, 4)
            """))
        {
            PgParamBuilder.For(run.Parameters)
                .Text(pinnedKey)
                .Bytea(other)
                .Bytea(foreignOnly);
            await run.ExecuteNonQueryAsync(token);
        }

        string otherKey = Convert.ToHexStringLower(SHA256.HashData(other));
        var listed = await ReadProgramsAsync(source, token);
        await Assert.That(listed.Select(program => (program.Scope, program.Kind, program.Component, program.Sha256))).IsEquivalentTo(
            new[]
            {
                ("t", RecoveryReferenceKind.PublishedProgram, "program:" + selectedKey, selectedKey),
                ("t", RecoveryReferenceKind.PublishedProgram, "program:" + pinnedKey, pinnedKey),
                ("t", RecoveryReferenceKind.PublishedProgram, "program:" + otherKey, otherKey),
            });

        var reader = new FixtureReader();
        var reference = new RecoveryReference("t", RecoveryReferenceKind.PublishedProgram, "programs/" + selectedKey, "v1", selected.LongLength, selectedKey);
        reader.Versions[(reference.Location, reference.Version, null)] = selected;
        var verifier = new RecoveryInventoryVerifier(reader);
        var proposed = new RecoveryInventory("backup-v7", new string('a', 64), Target, "point-v1", RecordedAt, [reference]);
        await Assert.That(await verifier.VerifyAsync(proposed, Restored(proposed))).IsEmpty();
        byte[] changed = [.. selected];
        changed[7] ^= 0x01;
        reader.Versions[(reference.Location, reference.Version, null)] = changed;
        var failures = await verifier.VerifyAsync(proposed, Restored(proposed));
        await Assert.That(failures.Select(failure => (failure.Scope, failure.Kind, failure.Code))).IsEquivalentTo(
            new (string?, RecoveryReferenceKind?, string)[] { ("t", RecoveryReferenceKind.PublishedProgram, "artifact-integrity-mismatch") });

        await using (var dropCheck = source.CreateCommand("ALTER TABLE bifrost_server.portable_program DROP CONSTRAINT portable_program_digest_check"))
        {
            await dropCheck.ExecuteNonQueryAsync(token);
        }

        await using (var damage = source.CreateCommand(
            "UPDATE bifrost_server.portable_program SET program = set_byte(program, 7, get_byte(program, 7) # 1) WHERE graph_digest = $1"))
        {
            PgParamBuilder.For(damage.Parameters).Text(pinnedKey);
            await damage.ExecuteNonQueryAsync(token);
        }

        var refused = await Assert.ThrowsAsync<RecoveryAssemblyFailure>(() => ReadProgramsAsync(source, token));
        await Assert.That(refused!.Failure.Code).IsEqualTo("snapshot-program-invalid");
        await Assert.That(refused.Failure.Kind).IsEqualTo(RecoveryReferenceKind.PublishedProgram);
    }

    private static async Task<System.Collections.Immutable.ImmutableArray<RecoveryComponentRequirement>> ReadProgramsAsync(
        Npgsql.NpgsqlDataSource source, CancellationToken cancellationToken)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, cancellationToken);
        var connection = connectionScope.Connection;
        await using var snapshot = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
        return await RecoveryPostgresSnapshot.ReadPublishedProgramsAsync(snapshot, "svc", cancellationToken);
    }

    private static RecoveryReference Artifact(string scope, string location, string version, string key, byte[] bytes) =>
        new(scope, RecoveryReferenceKind.Object, location, version, bytes.LongLength,
            Convert.ToHexStringLower(SHA256.HashData(bytes)), key);

    private static IsolatedRecoveryInventory Restored(RecoveryInventory proposed) =>
        new(proposed.BackupId, proposed.BackupManifestSha256, new(Target.SystemIdentifier, Target.Timeline, "1/1F"),
            new(Target.SystemIdentifier, Target.Timeline, "1/1A"), proposed.NamedPoint, proposed.References);

    private sealed class FixtureReader : IRecoveryArtifactReader
    {
        public Dictionary<(string Location, string Version, string? Key), byte[]> Versions { get; } = new();

        public int Reads { get; private set; }

        public ValueTask<RecoveryArtifactRead> OpenVerifiedVersionAsync(RecoveryReference reference, CancellationToken cancellationToken)
        {
            this.Reads++;
            RecoveryArtifactRead read;
            if (this.Versions.TryGetValue((reference.Location, reference.Version, reference.KeyVersion), out var bytes))
            {
                read = new RecoveryArtifactRead.Available(new MemoryStream(bytes, writable: false));
            }
            else if (this.Versions.Keys.Any(key => key.Location == reference.Location && key.Version == reference.Version))
            {
                read = new RecoveryArtifactRead.KeyUnavailable();
            }
            else
            {
                read = new RecoveryArtifactRead.VersionUnavailable();
            }

            return ValueTask.FromResult(read);
        }
    }
}
