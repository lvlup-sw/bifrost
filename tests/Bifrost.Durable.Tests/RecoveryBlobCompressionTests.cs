// =============================================================================
// <copyright file="RecoveryBlobCompressionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers.Binary;
using System.Collections.Immutable;
using System.IO.Compression;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Compression;
using Bifrost.Configuration;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;

using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Tests for opt-in version-tagged blob compression in <see cref="PostgresRecoveryCatalog"/>
/// (recovery artifacts and sealed inventory snapshots) across <c>net10.0</c> and <c>net11.0</c>.
/// </summary>
public sealed class RecoveryBlobCompressionTests
{
    private static readonly string SampleSha = new('a', 64);

    [Test]
    public async Task DefaultOptions_CompressionIsDisabled_AndThresholdIs512()
    {
        var options = new PostgresRecoveryCatalogOptions();

        await Assert.That(options.Compression).IsNotNull();
        await Assert.That(options.Compression.Enabled).IsFalse();
        await Assert.That(options.Compression.CompressionThresholdBytes).IsEqualTo(512);
        await Assert.That(options.Compression.Codec).IsEqualTo(BlobCompressionCodecKind.Brotli);
    }

    [Test]
    public async Task PostgresRecoveryCatalog_WithCompressionDisabled_PreservesRawUntaggedJson()
    {
        await using var dataSource = NpgsqlDataSource.Create("Host=localhost;Database=unused");
        var catalog = new PostgresRecoveryCatalog(dataSource, new RecoveryInventoryVerifier(new StubArtifactReader()));

        var reference = CreateReference(0);
        byte[] rawJson = JsonSerializer.SerializeToUtf8Bytes(
            reference, DurableDefaultJsonContext.Default.RecoveryReference);

        byte[] encoded = catalog.EncodeCatalogBlob(rawJson);
        await Assert.That(encoded[0]).IsEqualTo((byte)'{');
        await Assert.That(encoded.AsSpan().SequenceEqual(rawJson)).IsTrue();
        await Assert.That(catalog.DecodeCatalogBlob(encoded).AsSpan().SequenceEqual(rawJson)).IsTrue();
    }

    [Test]
    public async Task PostgresRecoveryCatalog_SmallRecoveryReferenceBelow512Bytes_StaysRaw0x00()
    {
        await using var dataSource = NpgsqlDataSource.Create("Host=localhost;Database=unused");
        var catalog = CreateCompressedCatalog(dataSource, BlobCompressionCodecKind.Brotli);

        var reference = CreateReference(1);
        byte[] rawJson = JsonSerializer.SerializeToUtf8Bytes(
            reference, DurableDefaultJsonContext.Default.RecoveryReference);
        await Assert.That(rawJson.Length).IsLessThan(512);

        byte[] encoded = catalog.EncodeCatalogBlob(rawJson);
        await Assert.That(encoded[0]).IsEqualTo((byte)BlobCompressionCodecKind.Raw);
        await Assert.That(encoded.Length).IsEqualTo(1 + rawJson.Length);

        byte[] decoded = catalog.DecodeCatalogBlob(encoded);
        await Assert.That(decoded.AsSpan().SequenceEqual(rawJson)).IsTrue();

        var roundTrip = JsonSerializer.Deserialize(decoded, DurableDefaultJsonContext.Default.RecoveryReference);
        await Assert.That(roundTrip).IsEqualTo(reference);
    }

    [Test]
    public async Task PostgresRecoveryCatalog_LargeSnapshotPayload_CompressesWith0x01Brotli_AndPreservesSha256()
    {
        await using var dataSource = NpgsqlDataSource.Create("Host=localhost;Database=unused");
        var catalog = CreateCompressedCatalog(dataSource, BlobCompressionCodecKind.Brotli);

        var payload = CreateLargeCatalogPayload(referenceCount: 24);
        byte[] rawJson = JsonSerializer.SerializeToUtf8Bytes(
            payload, DurableDefaultJsonContext.Default.CatalogPayload);
        string expectedSha256 = Convert.ToHexStringLower(SHA256.HashData(rawJson));
        await Assert.That(rawJson.Length).IsGreaterThan(4096);

        byte[] encoded = catalog.EncodeCatalogBlob(rawJson);
        await Assert.That(encoded[0]).IsEqualTo((byte)BlobCompressionCodecKind.Brotli);
        await Assert.That(encoded.Length).IsLessThan(rawJson.Length / 4);

        byte[] decoded = catalog.DecodeCatalogBlob(encoded);
        await Assert.That(Convert.ToHexStringLower(SHA256.HashData(decoded))).IsEqualTo(expectedSha256);

        var roundTrip = JsonSerializer.Deserialize(decoded, DurableDefaultJsonContext.Default.CatalogPayload);
        await Assert.That(roundTrip).IsNotNull();
        await Assert.That(roundTrip!.Inventory.References.Length).IsEqualTo(24);
        await Assert.That(roundTrip.Inventory.BackupId).IsEqualTo(payload.Inventory.BackupId);
    }

    [Test]
    public async Task PostgresRecoveryCatalog_DecodeCatalogBlob_ReadsLegacyUntaggedJson_AndRejectsCorrupt0x00Sentinel()
    {
        await using var dataSource = NpgsqlDataSource.Create("Host=localhost;Database=unused");
        var compressedCatalog = CreateCompressedCatalog(dataSource, BlobCompressionCodecKind.Brotli);
        var defaultCatalog = new PostgresRecoveryCatalog(dataSource, new RecoveryInventoryVerifier(new StubArtifactReader()));

        var reference = CreateReference(2);
        byte[] legacyJson = JsonSerializer.SerializeToUtf8Bytes(
            reference, DurableDefaultJsonContext.Default.RecoveryReference);

        // Both default and compression-enabled catalogs read legacy untagged JSON.
        await Assert.That(compressedCatalog.DecodeCatalogBlob(legacyJson).AsSpan().SequenceEqual(legacyJson)).IsTrue();
        await Assert.That(defaultCatalog.DecodeCatalogBlob(legacyJson).AsSpan().SequenceEqual(legacyJson)).IsTrue();

        // Corrupt 1-byte '\x00' sentinel (as used in RecoveryInventoryAssemblyTests) yields empty payload and never matches reference JSON.
        byte[] decodedSentinel = compressedCatalog.DecodeCatalogBlob([0x00]);
        await Assert.That(decodedSentinel.Length).IsEqualTo(0);
        await Assert.That(decodedSentinel.AsSpan().SequenceEqual(legacyJson)).IsFalse();
    }

    [Test]
    public async Task MixedVersionRollingDeploy_CatalogReadsBrotliAndRawWrittenAcrossRuntimes()
    {
        await using var dataSource = NpgsqlDataSource.Create("Host=localhost;Database=unused");
        var brotliCatalog = CreateCompressedCatalog(dataSource, BlobCompressionCodecKind.Brotli);
        var defaultCatalog = new PostgresRecoveryCatalog(dataSource, new RecoveryInventoryVerifier(new StubArtifactReader()));

        var snapshot = CreateLargeCatalogPayload(referenceCount: 16);
        byte[] rawJson = JsonSerializer.SerializeToUtf8Bytes(
            snapshot, DurableDefaultJsonContext.Default.CatalogPayload);

        // Simulate a peer node writing 0x01 Brotli (identical wire format on net10.0 and net11.0).
        byte[] peerBrotliEnvelope = EncodeWithBrotliPeer(rawJson);
        await Assert.That(peerBrotliEnvelope[0]).IsEqualTo((byte)BlobCompressionCodecKind.Brotli);

        // Both default (uncompressed-write) and compressed catalogs can decode 0x01 Brotli and 0x00 raw.
        await Assert.That(defaultCatalog.DecodeCatalogBlob(peerBrotliEnvelope).AsSpan().SequenceEqual(rawJson)).IsTrue();
        await Assert.That(brotliCatalog.DecodeCatalogBlob(peerBrotliEnvelope).AsSpan().SequenceEqual(rawJson)).IsTrue();

        byte[] rawTagged = [0x00, .. rawJson];
        await Assert.That(defaultCatalog.DecodeCatalogBlob(rawTagged).AsSpan().SequenceEqual(rawJson)).IsTrue();
        await Assert.That(brotliCatalog.DecodeCatalogBlob(rawTagged).AsSpan().SequenceEqual(rawJson)).IsTrue();
    }

#if !NET11_0_OR_GREATER
    [Test]
    public async Task Net10_CatalogZstandardBlob_ThrowsClearNotSupportedException()
    {
        await using var dataSource = NpgsqlDataSource.Create("Host=localhost;Database=unused");
        var catalog = CreateCompressedCatalog(dataSource, BlobCompressionCodecKind.Brotli);
        byte[] zstdHeaderOnly = [(byte)BlobCompressionCodecKind.Zstandard, 0x01, 0x00, 0x00, 0x00, 0x28, 0xB5, 0x2F, 0xFD];

        var exception = await Assert.ThrowsAsync<NotSupportedException>(
            () => Task.FromResult(catalog.DecodeCatalogBlob(zstdHeaderOnly)));

        await Assert.That(exception!.Message).Contains("0x02");
        await Assert.That(exception.Message).Contains("Zstandard");
    }
#endif

#if NET11_0_OR_GREATER
    [Test]
    public async Task Net11_PostgresRecoveryCatalog_ZstandardWithTrainedDictionary_CompressesSnapshotAndArtifact()
    {
        using var dictionary = TrainRecoveryDictionary();
        const uint dictId = 0x52454301u;

        await using var dataSource = NpgsqlDataSource.Create("Host=localhost;Database=unused");
        var catalog = new PostgresRecoveryCatalog(
            dataSource,
            new RecoveryInventoryVerifier(new StubArtifactReader()),
            new PostgresRecoveryCatalogOptions
            {
                Compression = new BlobCompressionOptions
                {
                    Enabled = true,
                    CompressionThresholdBytes = 512,
                    Codec = BlobCompressionCodecKind.Zstandard,
                    ZstandardDictionary = dictionary,
                    ZstandardDictionaryId = dictId,
                },
            });

        // 1) Large snapshot (> 512 B) compresses with 0x02 + dictId and achieves high ratio.
        var snapshot = CreateLargeCatalogPayload(referenceCount: 24);
        byte[] rawSnapshotJson = JsonSerializer.SerializeToUtf8Bytes(
            snapshot, DurableDefaultJsonContext.Default.CatalogPayload);
        string snapshotDigest = Convert.ToHexStringLower(SHA256.HashData(rawSnapshotJson));

        byte[] encodedSnapshot = catalog.EncodeCatalogBlob(rawSnapshotJson);
        await Assert.That(encodedSnapshot[0]).IsEqualTo((byte)BlobCompressionCodecKind.Zstandard);
        await Assert.That(BinaryPrimitives.ReadUInt32LittleEndian(encodedSnapshot.AsSpan(1, 4))).IsEqualTo(dictId);
        await Assert.That(encodedSnapshot.Length).IsLessThan(rawSnapshotJson.Length / 5);

        byte[] decodedSnapshot = catalog.DecodeCatalogBlob(encodedSnapshot);
        await Assert.That(Convert.ToHexStringLower(SHA256.HashData(decodedSnapshot))).IsEqualTo(snapshotDigest);
        var roundTripSnapshot = JsonSerializer.Deserialize(decodedSnapshot, DurableDefaultJsonContext.Default.CatalogPayload);
        await Assert.That(roundTripSnapshot!.Inventory.References.Length).IsEqualTo(24);

        // 2) Small artifact registration (< 512 B) stays raw 0x00 under default 512 B threshold.
        var artifactRef = CreateReference(7);
        byte[] rawArtifactJson = JsonSerializer.SerializeToUtf8Bytes(
            artifactRef, DurableDefaultJsonContext.Default.RecoveryReference);
        await Assert.That(rawArtifactJson.Length).IsLessThan(512);

        byte[] encodedArtifact = catalog.EncodeCatalogBlob(rawArtifactJson);
        await Assert.That(encodedArtifact[0]).IsEqualTo((byte)BlobCompressionCodecKind.Raw);
        await Assert.That(catalog.DecodeCatalogBlob(encodedArtifact).AsSpan().SequenceEqual(rawArtifactJson)).IsTrue();

        // 3) Large artifact registration (> 512 B) compresses with 0x02 + dictId.
        var largeArtifactRef = new RecoveryReference(
            "tenant-prod/orders/2026-12",
            RecoveryReferenceKind.Object,
            "s3://bifrost-recovery-artifacts/prod/tenant-prod/orders/2026-12/executions/" + new string('x', 360),
            "version-2026-12-06-0007",
            1024 * 1024,
            SampleSha,
            "kms/prod/key-v12");
        byte[] rawLargeArtifactJson = JsonSerializer.SerializeToUtf8Bytes(
            largeArtifactRef, DurableDefaultJsonContext.Default.RecoveryReference);
        await Assert.That(rawLargeArtifactJson.Length).IsGreaterThan(512);

        byte[] encodedLargeArtifact = catalog.EncodeCatalogBlob(rawLargeArtifactJson);
        await Assert.That(encodedLargeArtifact[0]).IsEqualTo((byte)BlobCompressionCodecKind.Zstandard);
        await Assert.That(BinaryPrimitives.ReadUInt32LittleEndian(encodedLargeArtifact.AsSpan(1, 4))).IsEqualTo(dictId);
        await Assert.That(encodedLargeArtifact.Length).IsLessThan(rawLargeArtifactJson.Length / 2);

        byte[] decodedLargeArtifact = catalog.DecodeCatalogBlob(encodedLargeArtifact);
        await Assert.That(JsonSerializer.Deserialize(decodedLargeArtifact, DurableDefaultJsonContext.Default.RecoveryReference))
            .IsEqualTo(largeArtifactRef);
    }

    private static ZstandardDictionary TrainRecoveryDictionary()
    {
        var samples = new List<byte>();
        var lengths = new List<int>();
        for (int i = 0; i < 48; i++)
        {
            byte[] utf8 = JsonSerializer.SerializeToUtf8Bytes(
                CreateReference(i),
                DurableDefaultJsonContext.Default.RecoveryReference);
            samples.AddRange(utf8);
            lengths.Add(utf8.Length);
        }

        byte[] trained = ZstandardDictionary.Train(
            samples.ToArray(),
            lengths.ToArray(),
            maxDictionarySize: 8192);
        return ZstandardDictionary.Create(trained);
    }
#endif

    private static PostgresRecoveryCatalog CreateCompressedCatalog(
        NpgsqlDataSource dataSource,
        BlobCompressionCodecKind codec) =>
        new(
            dataSource,
            new RecoveryInventoryVerifier(new StubArtifactReader()),
            new PostgresRecoveryCatalogOptions
            {
                Compression = new BlobCompressionOptions
                {
                    Enabled = true,
                    CompressionThresholdBytes = 512,
                    Codec = codec,
                },
            });

    private static byte[] EncodeWithBrotliPeer(ReadOnlySpan<byte> raw)
    {
        byte[] buf = new byte[BrotliEncoder.GetMaxCompressedLength(raw.Length)];
        if (!BrotliEncoder.TryCompress(raw, buf, out int written, quality: 4, window: 22))
        {
            throw new InvalidOperationException("Brotli compression failed.");
        }

        byte[] envelope = new byte[1 + written];
        envelope[0] = (byte)BlobCompressionCodecKind.Brotli;
        buf.AsSpan(0, written).CopyTo(envelope.AsSpan(1));
        return envelope;
    }

    private static RecoveryReference CreateReference(int index) =>
        new(
            $"tenant-prod-scope-{index:D4}",
            RecoveryReferenceKind.Object,
            $"s3://bifrost-recovery-artifacts/prod/tenant-prod/orders/object-{index:D4}",
            $"v{index:D4}",
            4096 + index,
            SampleSha,
            $"kms-key-v{index % 4}");

    private static PostgresRecoveryCatalog.CatalogPayload CreateLargeCatalogPayload(int referenceCount)
    {
        var refs = ImmutableArray.CreateBuilder<RecoveryReference>(referenceCount);
        for (int i = 0; i < referenceCount; i++)
        {
            refs.Add(CreateReference(i));
        }

        var now = new DateTimeOffset(2026, 12, 6, 12, 0, 0, TimeSpan.Zero);
        var position = new RecoveryPosition("7398472037850231724", 1, "1/0000001a");
        var inventory = new RecoveryInventory("backup-2026-12-06", SampleSha, position, "pt-2026-12-06", now, refs.ToImmutable());
        return new PostgresRecoveryCatalog.CatalogPayload(inventory, position, now.AddDays(30));
    }

    private sealed class StubArtifactReader : IRecoveryArtifactReader
    {
        public ValueTask<RecoveryArtifactRead> OpenVerifiedVersionAsync(
            RecoveryReference reference,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult<RecoveryArtifactRead>(new RecoveryArtifactRead.VersionUnavailable());
    }
}
