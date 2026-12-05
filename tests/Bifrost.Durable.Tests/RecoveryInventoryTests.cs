using System.Security.Cryptography;
using Strategos.Durable.Workflow.Recovery;

namespace Strategos.Durable.Tests;

/// <summary>Verifies that the isolated restore and off-site reference inventory close the same recovery point.</summary>
public sealed class RecoveryInventoryTests
{
    private static readonly RecoveryPosition Target = new("7398472037850231724", 2, "1/0000001a");
    private static readonly DateTimeOffset RecordedAt = new(2026, 11, 28, 14, 0, 0, TimeSpan.Zero);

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
