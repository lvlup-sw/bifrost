// =============================================================================
// <copyright file="InMemoryArtifactStoreCompressionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers.Binary;
using System.IO.Compression;
using System.Text;
using System.Text.Json;

using Bifrost.Compression;

using Microsoft.Extensions.Logging.Abstractions;

namespace Bifrost.Infrastructure.Tests.ArtifactStores;

/// <summary>
/// Tests for opt-in version-tagged blob compression in <see cref="InMemoryArtifactStore"/>
/// and <see cref="VersionedBlobCodec"/> across <c>net10.0</c> and <c>net11.0</c>.
/// </summary>
[Property("Category", "Unit")]
public sealed class InMemoryArtifactStoreCompressionTests
{
    private const string GoldenNet11BrotliEnvelopeBase64 =
        "ARsIAgDESreqfmvM629K7CbZFw1w8O4GRwFrgEm4DfoyAA84qQ7OsSIYksPQPPzwi52ooMG3hfIud23RtBBzo28es2vhtVjMwzHjMfm+hEmUFH6cAFY6jZ8G9PZ3IwjRdXFdVmNIS9u6E1XenLZoYq+Fk/f1IZb9Osx01JOeNvq8b7w+HP0oTtIsL8qq9pFs8ccf";

    private const string GoldenJsonPayload =
        """{"Data":"{\"tenant\":\"acme-corp\",\"scope\":\"orders/2026-12\",\"step\":\"verify-payment\",\"status\":\"succeeded\",\"attempt\":1,\"payload\":\"repetitive-envelope-0123456789-repetitive-envelope-0123456789-repetitive-envelope-0123456789-repetitive-envelope-0123456789-repetitive-envelope-0123456789-repetitive-envelope-0123456789-repetitive-envelope-0123456789-repetitive-envelope-0123456789-repetitive-envelope-0123456789-repetitive-envelope-0123456789-repetitive-envelope-0123456789-repetitive-envelope-0123456789\"}"}""";

    [Test]
    public async Task DefaultOptions_CompressionIsDisabled_AndThresholdIs512()
    {
        var options = new InMemoryArtifactStoreOptions();

        await Assert.That(options.Compression).IsNotNull();
        await Assert.That(options.Compression.Enabled).IsFalse();
        await Assert.That(options.Compression.CompressionThresholdBytes).IsEqualTo(512);
        await Assert.That(options.Compression.Codec).IsEqualTo(BlobCompressionCodecKind.Brotli);
        await Assert.That(options.Compression.ForceMixedClusterBrotli).IsFalse();
        await Assert.That(options.Compression.FallbackToBrotliWhenUnsupported).IsTrue();
    }

    [Test]
    public async Task StoreAsync_WithCompressionDisabled_StoresUntaggedUtf8Json()
    {
        var store = new InMemoryArtifactStore();
        var artifact = CreateRepetitiveArtifact(repeatCount: 20);

        var uri = await store.StoreAsync(artifact, "workflow-artifacts", CancellationToken.None);
        var found = store.TryGetStoredBytes(uri, out var storedBytes);

        await Assert.That(found).IsTrue();
        await Assert.That(storedBytes[0]).IsEqualTo((byte)'{');

        var roundTrip = await store.RetrieveAsync<TestArtifact>(uri, CancellationToken.None);
        await Assert.That(roundTrip.Data).IsEqualTo(artifact.Data);
    }

    [Test]
    public async Task StoreAsync_SmallPayloadBelow512Bytes_StaysRaw0x00()
    {
        var store = CreateCompressedStore(BlobCompressionCodecKind.Brotli);
        var artifact = new TestArtifact { Data = "small-payload-under-512-bytes" };
        byte[] rawJson = JsonSerializer.SerializeToUtf8Bytes(artifact);
        await Assert.That(rawJson.Length).IsLessThan(512);

        var uri = await store.StoreAsync(artifact, "small-artifacts", CancellationToken.None);
        var found = store.TryGetStoredBytes(uri, out var storedBytes);

        await Assert.That(found).IsTrue();
        await Assert.That(storedBytes[0]).IsEqualTo((byte)BlobCompressionCodecKind.Raw);
        await Assert.That(storedBytes.Length).IsEqualTo(1 + rawJson.Length);
        await Assert.That(storedBytes.AsSpan(1).SequenceEqual(rawJson)).IsTrue();

        var roundTrip = await store.RetrieveAsync<TestArtifact>(uri, CancellationToken.None);
        await Assert.That(roundTrip.Data).IsEqualTo(artifact.Data);
    }

    [Test]
    public async Task Encode_Exact512ByteBoundary_StaysRaw0x00_And513BytesCompressesTo0x01()
    {
        var options = new BlobCompressionOptions
        {
            Enabled = true,
            CompressionThresholdBytes = 512,
            Codec = BlobCompressionCodecKind.Brotli,
        };

        byte[] atThreshold = Encoding.UTF8.GetBytes(new string('A', 512));
        byte[] encodedAtThreshold = VersionedBlobCodec.Encode(atThreshold, options);
        await Assert.That(encodedAtThreshold[0]).IsEqualTo((byte)BlobCompressionCodecKind.Raw);
        await Assert.That(encodedAtThreshold.Length).IsEqualTo(513);
        await Assert.That(VersionedBlobCodec.Decode(encodedAtThreshold).AsSpan().SequenceEqual(atThreshold)).IsTrue();

        byte[] aboveThreshold = Encoding.UTF8.GetBytes(new string('A', 513));
        byte[] encodedAboveThreshold = VersionedBlobCodec.Encode(aboveThreshold, options);
        await Assert.That(encodedAboveThreshold[0]).IsEqualTo((byte)BlobCompressionCodecKind.Brotli);
        await Assert.That(encodedAboveThreshold.Length).IsLessThan(64);
        await Assert.That(VersionedBlobCodec.Decode(encodedAboveThreshold).AsSpan().SequenceEqual(aboveThreshold)).IsTrue();
    }

    [Test]
    public async Task StoreAsync_BrotliAbove512Bytes_CompressesWith0x01Header_AndRoundTrips()
    {
        var store = CreateCompressedStore(BlobCompressionCodecKind.Brotli);
        var artifact = CreateRepetitiveArtifact(repeatCount: 24);
        byte[] rawJson = JsonSerializer.SerializeToUtf8Bytes(artifact);
        await Assert.That(rawJson.Length).IsGreaterThan(512);

        var uri = await store.StoreAsync(artifact, "brotli-artifacts", CancellationToken.None);
        var found = store.TryGetStoredBytes(uri, out var storedBytes);

        await Assert.That(found).IsTrue();
        await Assert.That(storedBytes[0]).IsEqualTo((byte)BlobCompressionCodecKind.Brotli);
        await Assert.That(storedBytes.Length).IsLessThan(rawJson.Length / 2);

        var roundTrip = await store.RetrieveAsync<TestArtifact>(uri, CancellationToken.None);
        await Assert.That(roundTrip.Data).IsEqualTo(artifact.Data);
    }

    [Test]
    public async Task MixedVersionRollingDeploy_ReadsRaw0x00AndBrotli0x01WrittenByPeerRuntime()
    {
        var store = CreateCompressedStore(BlobCompressionCodecKind.Brotli);

        byte[] peerBrotliBlob = Convert.FromBase64String(GoldenNet11BrotliEnvelopeBase64);
        await Assert.That(peerBrotliBlob[0]).IsEqualTo((byte)BlobCompressionCodecKind.Brotli);

        byte[] decodedPeerBrotli = VersionedBlobCodec.Decode(peerBrotliBlob);
        var brotliResult = JsonSerializer.Deserialize<TestArtifact>(decodedPeerBrotli)!;
        var expectedPayload = JsonSerializer.Deserialize<TestArtifact>(GoldenJsonPayload)!;
        await Assert.That(brotliResult.Data).IsEqualTo(expectedPayload.Data);

        var storedBrotliUri = await store.StoreAsync(expectedPayload, "rolling-deploy", CancellationToken.None);
        var roundTripBrotli = await store.RetrieveAsync<TestArtifact>(storedBrotliUri, CancellationToken.None);
        await Assert.That(roundTripBrotli.Data).IsEqualTo(expectedPayload.Data);

        byte[] rawJsonBytes = Encoding.UTF8.GetBytes("""{"Data":"raw-from-peer-node"}""");
        byte[] peerRawBlob = new byte[1 + rawJsonBytes.Length];
        peerRawBlob[0] = (byte)BlobCompressionCodecKind.Raw;
        rawJsonBytes.CopyTo(peerRawBlob.AsSpan(1));

        byte[] decodedPeerRaw = VersionedBlobCodec.Decode(peerRawBlob);
        var rawResult = JsonSerializer.Deserialize<TestArtifact>(decodedPeerRaw)!;
        await Assert.That(rawResult.Data).IsEqualTo("raw-from-peer-node");

        var rawUri = await store.StoreAsync(new TestArtifact { Data = "raw-from-peer-node" }, "rolling-deploy", CancellationToken.None);
        var roundTripRaw = await store.RetrieveAsync<TestArtifact>(rawUri, CancellationToken.None);
        await Assert.That(roundTripRaw.Data).IsEqualTo("raw-from-peer-node");
    }

#if !NET11_0_OR_GREATER
    [Test]
    public async Task Net10_ZstandardDecode_ThrowsNotSupportedWithClearDiagnostic()
    {
        var fakeZstdBlob = new byte[] { (byte)BlobCompressionCodecKind.Zstandard, 0x2A, 0x00, 0x00, 0x00, 0x28, 0xB5, 0x2F, 0xFD };

        var exception = await Assert.ThrowsAsync<NotSupportedException>(
            () => Task.FromResult(VersionedBlobCodec.Decode(fakeZstdBlob)));

        await Assert.That(exception!.Message).Contains("0x02");
        await Assert.That(exception.Message).Contains("Zstandard");
        await Assert.That(exception.Message).Contains(".NET 11");
    }

    [Test]
    public async Task Net10_ZstandardEncode_FallsBackToBrotliWhenConfigured_OrThrowsWhenDisabled()
    {
        byte[] payload = Encoding.UTF8.GetBytes(GoldenJsonPayload);

        var fallbackOptions = new BlobCompressionOptions
        {
            Enabled = true,
            CompressionThresholdBytes = 128,
            Codec = BlobCompressionCodecKind.Zstandard,
            FallbackToBrotliWhenUnsupported = true,
        };

        byte[] encoded = VersionedBlobCodec.Encode(payload, fallbackOptions);
        await Assert.That(encoded[0]).IsEqualTo((byte)BlobCompressionCodecKind.Brotli);
        await Assert.That(VersionedBlobCodec.Decode(encoded).AsSpan().SequenceEqual(payload)).IsTrue();

        var strictOptions = new BlobCompressionOptions
        {
            Enabled = true,
            CompressionThresholdBytes = 128,
            Codec = BlobCompressionCodecKind.Zstandard,
            FallbackToBrotliWhenUnsupported = false,
        };

        await Assert.ThrowsAsync<NotSupportedException>(
            () => Task.FromResult(VersionedBlobCodec.Encode(payload, strictOptions)));
    }
#endif

#if NET11_0_OR_GREATER
    [Test]
    public async Task StoreAsync_ZstandardWithoutDictionary_CompressesWith0x02HeaderAndZeroDictId()
    {
        var store = CreateCompressedStore(BlobCompressionCodecKind.Zstandard);
        var artifact = CreateRepetitiveArtifact(repeatCount: 24);
        byte[] rawJson = JsonSerializer.SerializeToUtf8Bytes(artifact);

        var uri = await store.StoreAsync(artifact, "zstd-artifacts", CancellationToken.None);
        var found = store.TryGetStoredBytes(uri, out var storedBytes);

        await Assert.That(found).IsTrue();
        await Assert.That(storedBytes[0]).IsEqualTo((byte)BlobCompressionCodecKind.Zstandard);
        uint dictId = BinaryPrimitives.ReadUInt32LittleEndian(storedBytes.AsSpan(1, 4));
        await Assert.That(dictId).IsEqualTo(0u);
        await Assert.That(storedBytes.Length).IsLessThan(rawJson.Length / 3);

        var roundTrip = await store.RetrieveAsync<TestArtifact>(uri, CancellationToken.None);
        await Assert.That(roundTrip.Data).IsEqualTo(artifact.Data);
    }

    [Test]
    public async Task StoreAsync_ZstandardWithTrainedDictionary_CompressesWithDictIdHeader_AndImprovesRatio()
    {
        using var dictionary = TrainArtifactDictionary();
        const uint explicitDictId = 0x10203040u;

        var options = new InMemoryArtifactStoreOptions
        {
            Compression = new BlobCompressionOptions
            {
                Enabled = true,
                CompressionThresholdBytes = 512,
                Codec = BlobCompressionCodecKind.Zstandard,
                ZstandardDictionary = dictionary,
                ZstandardDictionaryId = explicitDictId,
            },
        };

        var store = new InMemoryArtifactStore(
            NullLogger<InMemoryArtifactStore>.Instance,
            Options.Create(options));

        var artifact = CreateRepetitiveArtifact(repeatCount: 24);
        byte[] rawJson = JsonSerializer.SerializeToUtf8Bytes(artifact);

        var uri = await store.StoreAsync(artifact, "zstd-dict", CancellationToken.None);
        var found = store.TryGetStoredBytes(uri, out var storedBytes);

        await Assert.That(found).IsTrue();
        await Assert.That(storedBytes[0]).IsEqualTo((byte)BlobCompressionCodecKind.Zstandard);
        uint headerDictId = BinaryPrimitives.ReadUInt32LittleEndian(storedBytes.AsSpan(1, 4));
        await Assert.That(headerDictId).IsEqualTo(explicitDictId);
        await Assert.That(storedBytes.Length).IsLessThan(rawJson.Length / 4);

        var roundTrip = await store.RetrieveAsync<TestArtifact>(uri, CancellationToken.None);
        await Assert.That(roundTrip.Data).IsEqualTo(artifact.Data);

        byte[] smallEnvelope = Encoding.UTF8.GetBytes(
            """{"tenant":"acme-corp","scope":"orders/2026-12","step":"verify-payment","status":"succeeded","attempt":42,"correlationId":"corr-0042"}""");

        byte[] noDictEncoded = VersionedBlobCodec.Encode(
            smallEnvelope,
            new BlobCompressionOptions
            {
                Enabled = true,
                CompressionThresholdBytes = 0,
                Codec = BlobCompressionCodecKind.Zstandard,
            });
        byte[] dictEncoded = VersionedBlobCodec.Encode(
            smallEnvelope,
            new BlobCompressionOptions
            {
                Enabled = true,
                CompressionThresholdBytes = 0,
                Codec = BlobCompressionCodecKind.Zstandard,
                ZstandardDictionary = dictionary,
            });

        await Assert.That(dictEncoded[0]).IsEqualTo((byte)BlobCompressionCodecKind.Zstandard);
        await Assert.That(BinaryPrimitives.ReadUInt32LittleEndian(dictEncoded.AsSpan(1, 4))).IsNotEqualTo(0u);
        await Assert.That(dictEncoded.Length).IsLessThan(noDictEncoded.Length);
        await Assert.That(VersionedBlobCodec.Decode(dictEncoded, new BlobCompressionOptions { ZstandardDictionary = dictionary })
            .AsSpan().SequenceEqual(smallEnvelope)).IsTrue();
    }

    [Test]
    public async Task Net11_ZstandardDictionaryResolver_AndForceMixedClusterBrotli_WorkCorrectly()
    {
        using var dictionary = TrainArtifactDictionary();
        const uint rotatedId = 0xCAFEBABEu;
        byte[] payload = Encoding.UTF8.GetBytes(GoldenJsonPayload);

        byte[] zstdBlob = VersionedBlobCodec.Encode(
            payload,
            new BlobCompressionOptions
            {
                Enabled = true,
                CompressionThresholdBytes = 128,
                Codec = BlobCompressionCodecKind.Zstandard,
                ZstandardDictionary = dictionary,
                ZstandardDictionaryId = rotatedId,
            });

        await Assert.ThrowsAsync<InvalidDataException>(
            () => Task.FromResult(VersionedBlobCodec.Decode(zstdBlob)));

        var rotated = new BlobCompressionOptions
        {
            ZstandardDictionaryResolver = id => id == rotatedId ? dictionary : null,
        };
        var configured = new BlobCompressionOptions
        {
            ZstandardDictionary = dictionary,
            ZstandardDictionaryId = rotatedId,
            ZstandardDictionaryResolver = static _ => null,
        };
        foreach (var options in new[] { rotated, configured, rotated })
        {
            byte[] decoded = VersionedBlobCodec.Decode(zstdBlob, options);
            await Assert.That(decoded.AsSpan().SequenceEqual(payload)).IsTrue();
        }

        byte[] mixedClusterBlob = VersionedBlobCodec.Encode(
            payload,
            new BlobCompressionOptions
            {
                Enabled = true,
                CompressionThresholdBytes = 128,
                Codec = BlobCompressionCodecKind.Zstandard,
                ZstandardDictionary = dictionary,
                ForceMixedClusterBrotli = true,
            });
        await Assert.That(mixedClusterBlob[0]).IsEqualTo((byte)BlobCompressionCodecKind.Brotli);
        await Assert.That(VersionedBlobCodec.Decode(mixedClusterBlob).AsSpan().SequenceEqual(payload)).IsTrue();
    }

    private static ZstandardDictionary TrainArtifactDictionary()
    {
        var samples = new List<byte>();
        var lengths = new List<int>();
        for (int i = 0; i < 48; i++)
        {
            string sample =
                $"{{\"tenant\":\"acme-corp\",\"scope\":\"orders/2026-12\",\"step\":\"verify-payment\",\"status\":\"succeeded\",\"attempt\":{i},\"correlationId\":\"corr-{i:D4}\",\"payload\":\"repetitive-envelope-{i:D4}\"}}";
            byte[] utf8 = Encoding.UTF8.GetBytes(sample);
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

    [Test]
    public async Task Decode_InvalidOrOversizedPayloads_ThrowsExpectedExceptions()
    {
        await Assert.ThrowsAsync<InvalidDataException>(
            () => Task.FromResult(VersionedBlobCodec.Decode(ReadOnlySpan<byte>.Empty.ToArray())));

        await Assert.ThrowsAsync<NotSupportedException>(
            () => Task.FromResult(VersionedBlobCodec.Decode([0x7F, 0x01, 0x02])));

        await Assert.ThrowsAsync<InvalidDataException>(
            () => Task.FromResult(VersionedBlobCodec.Decode([(byte)BlobCompressionCodecKind.Brotli, 0xFF, 0xFF, 0xFF])));

        byte[] largePayload = Encoding.UTF8.GetBytes(new string('Z', 2048));
        byte[] encoded = VersionedBlobCodec.Encode(
            largePayload,
            new BlobCompressionOptions
            {
                Enabled = true,
                CompressionThresholdBytes = 512,
                Codec = BlobCompressionCodecKind.Brotli,
            });

        await Assert.ThrowsAsync<InvalidDataException>(
            () => Task.FromResult(VersionedBlobCodec.Decode(
                encoded,
                new BlobCompressionOptions { MaxDecompressedBytes = 512 })));
    }

    private static InMemoryArtifactStore CreateCompressedStore(BlobCompressionCodecKind codec) =>
        new(
            NullLogger<InMemoryArtifactStore>.Instance,
            Options.Create(new InMemoryArtifactStoreOptions
            {
                Compression = new BlobCompressionOptions
                {
                    Enabled = true,
                    CompressionThresholdBytes = 512,
                    Codec = codec,
                },
            }));

    private static TestArtifact CreateRepetitiveArtifact(int repeatCount)
    {
        var sb = new StringBuilder(repeatCount * 96);
        for (int i = 0; i < repeatCount; i++)
        {
            sb.Append("{\"tenant\":\"acme-corp\",\"scope\":\"orders/2026-12\",\"step\":\"verify-payment\",\"status\":\"succeeded\"}");
        }

        return new TestArtifact { Data = sb.ToString() };
    }

    private sealed class TestArtifact
    {
        public string Data { get; init; } = string.Empty;
    }
}
