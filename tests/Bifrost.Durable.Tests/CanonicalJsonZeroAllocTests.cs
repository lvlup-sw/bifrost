// =============================================================================
// <copyright file="CanonicalJsonZeroAllocTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using Bifrost.Buffers;
using Bifrost.Durable.Workflow;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Differential fuzz and zero-allocation guards for <see cref="CanonicalJsonDigest"/>:
/// proves <see cref="CanonicalJsonDigest.ContainsJsonNullEscapeUtf8"/> matches UTF-16 unescaping
/// across backslash runs and surrogate pairs, proves <c>0 B</c> managed allocation on 32 KiB escaped JSON
/// in <see cref="CanonicalJsonDigest.MatchesHex(ReadOnlySpan{byte}, JsonElement, string)"/>,
/// and verifies <see cref="BifrostJsonOptions"/> preserves relaxed UTF-8 escaping.
/// </summary>
public sealed class CanonicalJsonZeroAllocTests
{
    [Test]
    public async Task OutcomeDepthCountsContainersAndAllowsScalarsAtTheLimit()
    {
        using var valid = JsonDocument.Parse(new string('[', 64) + "0" + new string(']', 64));
        DurableOutcomeWriter.ValidateNoDuplicateProperties(valid.RootElement);

        using var tooDeep = JsonDocument.Parse(
            new string('[', 64) + "{}" + new string(']', 64),
            new JsonDocumentOptions { MaxDepth = 65 });
        await Assert.That(() => DurableOutcomeWriter.ValidateNoDuplicateProperties(tooDeep.RootElement)).Throws<JsonException>();
    }

    [Test]
    public async Task ContainsJsonNullEscapeUtf8MatchesUtf16UnescapeAcrossEdgeCases()
    {
        string[] rawJsonStrings =
        [
            "\"plain-ascii\"",
            "\"with+plus/slash=equals\"",
            "\"literal\\\\u0000not-null\"",
            "\"odd-slashes\\\\\\u0000is-null\"",
            "\"even-slashes\\\\\\\\u0000not-null\"",
            "\"direct\\u0000null\"",
            "\"mixed\\n\\t\\r\\\\\\\"\\u002B\\u002f\"",
            "\"emoji\\uD83D\\uDE00ok\"",
            "\"emoji-then-null\\uD83D\\uDE00\\u0000\"",
            "\"null-then-emoji\\u0000\\uD83D\\uDE00\"",
            "\"escaped-quote\\\"\\u0000end\"",
        ];

        foreach (string rawJson in rawJsonStrings)
        {
            using var doc = JsonDocument.Parse(rawJson);
            bool expectedNull = (doc.RootElement.GetString() ?? string.Empty).Contains('\0', StringComparison.Ordinal);
            bool actualNull = CanonicalJsonDigest.ContainsJsonNullEscapeUtf8(Encoding.UTF8.GetBytes(rawJson), stripQuotes: true);
            await Assert.That(actualNull).IsEqualTo(expectedNull)
                .Because($"UTF-8 scan must match UTF-16 unescape for {rawJson}.");
        }
    }

    [Test]
    public async Task MatchesHexAllocatesZeroBytesOn32KiBEscapedPayload()
    {
        var sb = new StringBuilder(34_000);
        sb.Append("{\"payload\":\"");
        for (int i = 0; i < 4096; i++)
        {
            sb.Append("ab+c/d\\\\\\u002B");
        }

        sb.Append("\"}");
        byte[] payloadUtf8 = Encoding.UTF8.GetBytes(sb.ToString());
        using var doc = JsonDocument.Parse(payloadUtf8);
        JsonElement root = doc.RootElement;
        string rawHex = CanonicalJsonDigest.ComputeRawUtf8Hex(payloadUtf8);

        await Assert.That(CanonicalJsonDigest.MatchesHex(payloadUtf8, root, rawHex)).IsTrue();
        await Assert.That(CanonicalJsonDigest.MatchesHex(root, rawHex)).IsTrue();

        long before = GC.GetAllocatedBytesForCurrentThread();
        bool matchedRaw = CanonicalJsonDigest.MatchesHex(payloadUtf8, root, rawHex);
        bool matchedElement = CanonicalJsonDigest.MatchesHex(root, rawHex);
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        await Assert.That(matchedRaw).IsTrue();
        await Assert.That(matchedElement).IsTrue();
        await Assert.That(allocated).IsEqualTo(0L)
            .Because($"MatchesHex on 32 KiB escaped JSON must allocate 0 bytes (allocated {allocated} B).");
    }

    [Test]
    public async Task NestedAndReusedWritersKeepIdentityAndWireBytesSeparateFromCompactJson()
    {
        const string sample = "dest-<é+&>";
        string expected = JsonSerializer.Serialize(sample);
        for (int i = 0; i < 3; i++)
        {
            using var identity = PooledJsonWriterScope.RentDefaultEscaping();
            using var compact = PooledJsonWriterScope.RentValidatedRelaxed();
            using var bounded = PooledJsonWriterScope.RentBounded(Encoding.UTF8.GetByteCount(expected));
            using var destination = new PooledByteBufferWriter();
            using var wire = PooledJsonWriterScope.RentForTarget(destination, PooledJsonWriterScope.DefaultEscapingOptions);
            using var measured = PooledJsonWriterScope.RentForMeasurement();
            identity.Writer.WriteStringValue(sample);
            compact.Writer.WriteStringValue(sample);
            bounded.Writer.WriteStringValue(sample);
            wire.Writer.WriteStringValue(sample);
            wire.Writer.Flush();
            measured.Writer.WriteStringValue(sample);
            compact.Writer.Flush();
            measured.Writer.Flush();
            bounded.Writer.Flush();
            identity.Writer.Flush();

            await Assert.That(Encoding.UTF8.GetString(identity.WrittenSpan)).IsEqualTo(expected);
            await Assert.That(Encoding.UTF8.GetString(bounded.WrittenSpan)).IsEqualTo(expected);
            await Assert.That(Encoding.UTF8.GetString(destination.WrittenSpan)).IsEqualTo(expected);
            await Assert.That(measured.Writer.BytesCommitted).IsEqualTo((long)bounded.WrittenCount);
            await Assert.That(measured.WrittenCount).IsEqualTo(0);
            await Assert.That(Encoding.UTF8.GetString(compact.WrittenSpan)).IsEqualTo($"\"{sample}\"");
        }
    }

    [Test]
    public async Task BifrostJsonOptionsAndPooledWriterPreserveRelaxedBase64WithoutUnicodeEscaping()
    {
        string sample = "a+b/c=d<e>&f'g";
        string serialized = JsonSerializer.Serialize(new { v = sample }, BifrostJsonOptions.WebRelaxed);
        await Assert.That(serialized).Contains("a+b/c=d<e>&f'g");
        await Assert.That(serialized).DoesNotContain("\\u002B");

        using var relaxed = PooledJsonWriterScope.RentValidatedRelaxed();
        relaxed.Writer.WriteStartObject();
        relaxed.Writer.WriteString("v", sample);
        relaxed.Writer.WriteEndObject();
        relaxed.Writer.Flush();
        string writtenRelaxed = Encoding.UTF8.GetString(relaxed.WrittenSpan);
        await Assert.That(writtenRelaxed).Contains("a+b/c=d<e>&f'g");
        await Assert.That(writtenRelaxed).DoesNotContain("\\u002B");

        using var identity = PooledJsonWriterScope.RentDefaultEscaping();
        identity.Writer.WriteStartObject();
        identity.Writer.WriteString("v", sample);
        identity.Writer.WriteEndObject();
        identity.Writer.Flush();
        string writtenIdentity = Encoding.UTF8.GetString(identity.WrittenSpan);
        await Assert.That(writtenIdentity).Contains("\\u002B");
        await Assert.That(ReferenceEquals(BifrostJsonOptions.WebRelaxed.Encoder, JavaScriptEncoder.UnsafeRelaxedJsonEscaping)).IsTrue();
    }
}
