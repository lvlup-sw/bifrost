using System.Collections.Immutable;
using System.Globalization;
using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Effects;
using Strategos.Durable.Workflow.Recovery;
using Strategos.Execution.Continuation;
using Strategos.Services;

namespace Strategos.Durable.Tests;

/// <summary>Verifies byte-level parity, boundary handling, and fault isolation of durable runtime hot-path optimizations.</summary>
public sealed class DurableRuntimeOptimizationTests
{
    private static readonly DateTimeOffset BaseUtc = new(2031, 7, 1, 12, 0, 0, TimeSpan.Zero);
    private static readonly RecoveryPosition TargetPos = new("7398472037850231724", 2, "1/0000001a");

    /// <summary>Verifies <see cref="RecoveryEffectDestination.Key"/> matches <see cref="JsonSerializer"/> across all ASCII code points, Unicode, and buffer boundaries.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task DestinationKeyMatchesJsonSerializerAcrossEveryAsciiCharacterUnicodeAndLengthBoundaries()
    {
        await Assert.That(RecoveryEffectDestination.Key("dest-`", "acct", "v1"))
            .IsEqualTo("01e79e143fe1528ccd674dd618e9e32ecd93821580c95c2dd52e34ac62f65299");

        for (int code = 1; code <= 127; code++)
        {
            char ch = (char)code;
            string dest = $"dest-{ch}-end";
            string acct = $"acct-{ch}-end";
            string ver = $"ver-{ch}-end";
            string expected = ReferenceDestinationKey(dest, acct, ver);
            await Assert.That(RecoveryEffectDestination.Key(dest, acct, ver)).IsEqualTo(expected);
        }

        string[] specialCases =
        [
            "plain-ascii-123_.-/~!@#$%^*()=[]{}|;:,.?",
            "backtick`here",
            "html<tag>&amp;+plus'quote\"slash\\",
            "unicode-émoji-🚀-日本語-\u212A-\u017F",
            new string('a', 165),
            new string('b', 170),
            new string('c', 600),
            new string('`', 200),
            string.Concat(Enumerable.Repeat("🚀", 300)),
        ];

        foreach (string left in specialCases)
        {
            foreach (string right in specialCases)
            {
                string expected = ReferenceDestinationKey(left, right, "v2.0");
                await Assert.That(RecoveryEffectDestination.Key(left, right, "v2.0")).IsEqualTo(expected);
            }
        }
    }

    /// <summary>Verifies <c>RuntimeRewindReconciliation.Assess</c> preserves exact reason parity on ambiguous destinations.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task RewindReconciliationPreservesAmbiguousDestinationParityAndRejectsUnlistedDestinations()
    {
        string?[] ambiguousCases = ["ingress", "workload", "", "   ", null];
        foreach (string? ambiguous in ambiguousCases)
        {
            var evidence = BuildRewindEvidence(
                requiredDestinations: ["dest-valid", ambiguous!],
                extraAuthorities: ["dest-valid"],
                effectDestination: ambiguous!);
            var reasons = RuntimeRewindReconciliation.Assess(evidence);
            await Assert.That(reasons).IsEquivalentTo(["The required destination inventory is ambiguous."]);
        }

        var duplicateDestEvidence = BuildRewindEvidence(
            requiredDestinations: ["dest-dup", "dest-dup"],
            extraAuthorities: ["dest-dup"],
            effectDestination: "dest-dup");
        await Assert.That(RuntimeRewindReconciliation.Assess(duplicateDestEvidence))
            .IsEquivalentTo(["The required destination inventory is ambiguous."]);

        var unlistedEffectEvidence = BuildRewindEvidence(
            requiredDestinations: ["dest-valid"],
            extraAuthorities: ["dest-valid"],
            effectDestination: "dest-unlisted");
        await Assert.That(RuntimeRewindReconciliation.Assess(unlistedEffectEvidence))
            .IsEquivalentTo(["An original effect lacks exact destination proof, identity or horizon."]);
    }

    /// <summary>Verifies <c>RecoveryPostgresSnapshot.ReadMember</c> across ASCII bitwise boundaries, JSON escapes, Unicode case-folding, and duplicate detection.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task SnapshotPropertyMatchingHandlesAsciiCaseFoldingEscapesUnicodeAndDuplicates()
    {
        var readMember = typeof(RecoveryInventory).Assembly
            .GetType("Strategos.Durable.Workflow.Recovery.RecoveryPostgresSnapshot", throwOnError: true)!
            .GetMethod("ReadMember", BindingFlags.NonPublic | BindingFlags.Static)!;

        using (var boundaryDoc = JsonDocument.Parse("""{"`":1,"{":2,"tenant":"ok"}"""))
        {
            var atSign = (JsonElement)readMember.Invoke(null, [boundaryDoc.RootElement, "@", "diag", true])!;
            var openBracket = (JsonElement)readMember.Invoke(null, [boundaryDoc.RootElement, "[", "diag", true])!;
            var tenantUpper = (JsonElement)readMember.Invoke(null, [boundaryDoc.RootElement, "TENANT", "diag", true])!;
            var tenantCaseSensitive = (JsonElement)readMember.Invoke(null, [boundaryDoc.RootElement, "TENANT", "diag", false])!;
            await Assert.That(atSign.ValueKind).IsEqualTo(JsonValueKind.Undefined);
            await Assert.That(openBracket.ValueKind).IsEqualTo(JsonValueKind.Undefined);
            await Assert.That(tenantUpper.GetString()).IsEqualTo("ok");
            await Assert.That(tenantCaseSensitive.ValueKind).IsEqualTo(JsonValueKind.Undefined);
        }

        using (var escapedDoc = JsonDocument.Parse("""{"\u0074enant":"from-escape"}"""))
        {
            var matched = (JsonElement)readMember.Invoke(null, [escapedDoc.RootElement, "Tenant", "diag", true])!;
            await Assert.That(matched.GetString()).IsEqualTo("from-escape");
        }

        using (var unicodeDoc = JsonDocument.Parse("{\"Δέλτα\":\"greek-match\",\"café\":\"accent\",\"\u212Aelvin\":\"kelvin-sign\"}"))
        {
            var greek = (JsonElement)readMember.Invoke(null, [unicodeDoc.RootElement, "δέλτα", "diag", true])!;
            var cafe = (JsonElement)readMember.Invoke(null, [unicodeDoc.RootElement, "CAFÉ", "diag", true])!;
            var kelvinAscii = (JsonElement)readMember.Invoke(null, [unicodeDoc.RootElement, "kelvin", "diag", true])!;
            var kelvinExact = (JsonElement)readMember.Invoke(null, [unicodeDoc.RootElement, "\u212AELVIN", "diag", true])!;
            await Assert.That(greek.GetString()).IsEqualTo("greek-match");
            await Assert.That(cafe.GetString()).IsEqualTo("accent");
            await Assert.That(kelvinAscii.ValueKind).IsEqualTo(JsonValueKind.Undefined);
            await Assert.That(kelvinExact.GetString()).IsEqualTo("kelvin-sign");
        }

        using (var dupDoc = JsonDocument.Parse("""{"\u0074enant":"a","Tenant":"b"}"""))
        {
            await Assert.That(() => readMember.Invoke(null, [dupDoc.RootElement, "tenant", "dup-code", true]))
                .Throws<TargetInvocationException>();
        }
    }

    /// <summary>Verifies <c>RecoveryPostgresSnapshot.ReadActivation</c> caches valid manifests and rejects tampered rows sharing a cached activation ID.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task SnapshotActivationCacheVerifiesCanonicalJsonAndRejectsTamperedManifests()
    {
        var readActivation = typeof(RecoveryInventory).Assembly
            .GetType("Strategos.Durable.Workflow.Recovery.RecoveryPostgresSnapshot", throwOnError: true)!
            .GetMethod("ReadActivation", BindingFlags.NonPublic | BindingFlags.Static)!;

        string graphDigest = new('d', 64);
        string manifestJson = JsonSerializer.Serialize(new
        {
            formatVersion = 1,
            graphDigest,
            coordinatorArtifact = new string('1', 64),
            coordinatorBindings = new Dictionary<string, string> { ["bind.a"] = new string('2', 64) },
            coordinatorReaders = new Dictionary<string, string> { ["schema.a"] = new string('3', 64) },
            workers = Array.Empty<object>(),
            settings = new { path = "a/b", env = "prod" },
        });
        string identity = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(manifestJson)));
        string rowStandard = JsonSerializer.Serialize(new
        {
            run = new { tenant = "tenant-cache", graphDigest, activationId = identity },
            activationManifest = manifestJson,
        });
        string rowAlternateRawEscape = rowStandard.Replace("a/b", @"a\/b");

        using var doc1 = JsonDocument.Parse(rowStandard);
        using var doc2 = JsonDocument.Parse(rowStandard);
        using var doc3 = JsonDocument.Parse(rowAlternateRawEscape);

        var first = ((IEnumerable<RecoveryComponentRequirement>)readActivation.Invoke(null, [doc1.RootElement])!).ToArray();
        var second = ((IEnumerable<RecoveryComponentRequirement>)readActivation.Invoke(null, [doc2.RootElement])!).ToArray();
        var third = ((IEnumerable<RecoveryComponentRequirement>)readActivation.Invoke(null, [doc3.RootElement])!).ToArray();
        await Assert.That(second.SequenceEqual(first)).IsTrue();
        await Assert.That(third.SequenceEqual(first)).IsTrue();

        string tamperedRow = JsonSerializer.Serialize(new
        {
            run = new { tenant = "tenant-cache", graphDigest, activationId = identity },
            activationManifest = manifestJson.Replace("prod", "stag"),
        });
        using var badDoc = JsonDocument.Parse(tamperedRow);
        await Assert.That(() => ((IEnumerable<RecoveryComponentRequirement>)readActivation.Invoke(null, [badDoc.RootElement])!).ToArray())
            .Throws<TargetInvocationException>();
    }

    /// <summary>Verifies <c>WorkflowEffectJournal.Identity</c> and <c>DurableCoordinator.CompensationIdentity</c> across 7-bit varint and buffer-pool boundaries.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task EffectAndCompensationIdentitiesMatchReferenceAcrossVarintAndBufferBoundaries()
    {
        var effectIdentity = typeof(WorkflowEffectJournal).GetMethod("Identity", BindingFlags.NonPublic | BindingFlags.Static)!;
        var compIdentity = typeof(DurableCoordinator).GetMethod("CompensationIdentity", BindingFlags.NonPublic | BindingFlags.Static)!;
        var invocationId = Guid.Parse("11223344-5566-7788-99aa-bbccddeeff00");
        var occurrenceId = Guid.Parse("ffeeddcc-bbaa-9988-7766-554433221100");

        int[] utf8Lengths = [1, 127, 128, 129, 255, 256, 511, 512, 513, 1025, 16383, 16384];
        foreach (int len in utf8Lengths)
        {
            string value = new('x', len);
            var address = new DispatchAddress(value, "scope-fixed", 9L, invocationId);
            Guid actualNullKey = (Guid)effectIdentity.Invoke(null, [address, null])!;
            await Assert.That(actualNullKey).IsEqualTo(ReferenceEffectIdentity(address, null));

            var effectKey = new WorkflowEffectKey(occurrenceId, value);
            Guid actualWithKey = (Guid)effectIdentity.Invoke(null, [address, effectKey])!;
            await Assert.That(actualWithKey).IsEqualTo(ReferenceEffectIdentity(address, effectKey));

            Guid actualComp = (Guid)compIdentity.Invoke(null, ["visit", value, invocationId])!;
            await Assert.That(actualComp).IsEqualTo(ReferenceCompensationIdentity("visit", value, invocationId));
        }

        string multibyteTenant = "tenant-🚀-日本語-é";
        var mbAddress = new DispatchAddress(multibyteTenant, "scope-🚀", 77L, invocationId);
        var mbKey = new WorkflowEffectKey(occurrenceId, "item-🚀-key");
        await Assert.That((Guid)effectIdentity.Invoke(null, [mbAddress, mbKey])!)
            .IsEqualTo(ReferenceEffectIdentity(mbAddress, mbKey));
        await Assert.That((Guid)compIdentity.Invoke(null, ["decision", multibyteTenant, invocationId])!)
            .IsEqualTo(ReferenceCompensationIdentity("decision", multibyteTenant, invocationId));
    }

    /// <summary>Verifies <see cref="RecoveryInventoryVerifier"/> resets its pooled <see cref="IncrementalHash"/> after oversized or throwing streams.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task InventoryVerifierResetsIncrementalHashAfterOversizedAndThrowingStreams()
    {
        byte[] validBytes = Encoding.UTF8.GetBytes("clean-artifact-payload-after-partial-hash-failures");
        string validSha = Convert.ToHexStringLower(SHA256.HashData(validBytes));

        var refOversized = new RecoveryReference("01-oversized", RecoveryReferenceKind.Object, "loc-1", "v1", 4, validSha);
        var refIoThrow = new RecoveryReference("02-io-throw", RecoveryReferenceKind.Object, "loc-2", "v1", 1024, validSha);
        var refCryptoThrow = new RecoveryReference("03-crypto-throw", RecoveryReferenceKind.Object, "loc-3", "v1", 1024, validSha);
        var refValid = new RecoveryReference("04-valid", RecoveryReferenceKind.Object, "loc-4", "v1", validBytes.LongLength, validSha);

        var reader = new FaultyArtifactReader(new Dictionary<string, Func<Stream>>(StringComparer.Ordinal)
        {
            ["loc-1"] = static () => new MemoryStream([1, 2, 3, 4, 5, 6, 7, 8], writable: false),
            ["loc-2"] = static () => new PartialThenThrowStream([9, 10, 11, 12], new IOException("simulated disk error")),
            ["loc-3"] = static () => new PartialThenThrowStream([13, 14, 15, 16], new CryptographicException("simulated mac error")),
            ["loc-4"] = () => new MemoryStream(validBytes, writable: false),
        });

        var verifier = new RecoveryInventoryVerifier(reader);
        ImmutableArray<RecoveryReference> refs = [refValid, refCryptoThrow, refIoThrow, refOversized];
        var proposed = new RecoveryInventory("backup-1", new string('a', 64), TargetPos, "pt-1", BaseUtc, refs);
        var isolated = new IsolatedRecoveryInventory("backup-1", new string('a', 64), TargetPos, TargetPos, "pt-1", refs);

        var failures = await verifier.VerifyAsync(proposed, isolated);
        await Assert.That(failures.Select(f => (f.Scope, f.Code))).IsEquivalentTo(new (string?, string)[]
        {
            ("01-oversized", "artifact-integrity-mismatch"),
            ("02-io-throw", "artifact-unreadable"),
            ("03-crypto-throw", "artifact-unreadable"),
        });
    }

    /// <summary>Verifies strict single-value JSON parsing and <c>InvokeJoinMerge</c> output equivalence.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task ParseSingleJsonValueAndJoinMergePreserveStrictJsonSemantics()
    {
        var singleElement = DurableCoordinator.ParseSingleJsonValue("""{"ok":42}"""u8);
        await Assert.That(singleElement.GetProperty("ok").GetInt32()).IsEqualTo(42);

        await Assert.That(() => DurableCoordinator.ParseSingleJsonValue("""{"ok":42} {"extra":1}"""u8.ToArray()))
            .Throws<JsonException>();
        await Assert.That(() => DurableCoordinator.ParseSingleJsonValue("""{"ok":42} 99"""u8.ToArray()))
            .Throws<JsonException>();

        var invokeJoinMerge = typeof(DurableCoordinator).GetMethod("InvokeJoinMerge", BindingFlags.NonPublic | BindingFlags.Static)!;
        using var seedDoc = JsonDocument.Parse("""{"seed":true}""");
        using var arm0Doc = JsonDocument.Parse("""{"nested":[1,"two`three"],"ok":true}""");
        using var arm1Doc = JsonDocument.Parse("""{"unicode":"🚀","count":0}""");
        ImmutableArray<WorkflowForkArmState> arms =
        [
            new("arm-alpha", arm0Doc.RootElement.Clone(), ImmutableDictionary<string, int>.Empty, "join", null, null, "succeeded"),
            new("arm-beta`1", arm1Doc.RootElement.Clone(), ImmutableDictionary<string, int>.Empty, "join", null, null, "failed"),
        ];

        var capture = new CaptureMergeArgumentBindings();
        var mergeRef = new BindingReference("test.merge", ["s", PlatformSchemas.JoinArms], "s");
        var returned = (JsonElement)invokeJoinMerge.Invoke(null, [capture, mergeRef, seedDoc.RootElement, arms])!;

        var expected = JsonSerializer.SerializeToElement(
            arms.Select(a => new JoinedWorkflowArm<JsonElement>(a.Label, a.Terminal!, a.State)).ToArray(),
            JsonSerializerOptions.Web);
        await Assert.That(JsonElement.DeepEquals(returned, expected)).IsTrue();
    }

    private static string ReferenceDestinationKey(string d, string a, string v) =>
        Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new[] { d, a, v })));

    private static Guid ReferenceEffectIdentity(DispatchAddress address, WorkflowEffectKey? key)
    {
        using var stream = new MemoryStream();
        using (var writer = new BinaryWriter(stream, Encoding.UTF8, leaveOpen: true))
        {
            writer.Write(address.Tenant);
            writer.Write(address.Scope);
            writer.Write(address.Generation);
            writer.Write(address.InvocationId.ToByteArray());
            writer.Write(key is not null);
            if (key is not null)
            {
                writer.Write(key.OccurrenceId.ToByteArray());
                writer.Write(key.ItemKey);
            }
        }

        return new Guid(SHA256.HashData(stream.GetBuffer().AsSpan(0, (int)stream.Length)).AsSpan(0, 16));
    }

    private static Guid ReferenceCompensationIdentity(string kind, string tenant, Guid identity) =>
        new(SHA256.HashData(Encoding.UTF8.GetBytes(
            string.Create(CultureInfo.InvariantCulture, $"strategos-compensation:{kind}:{tenant.Length}:{tenant}:{identity:N}"))).AsSpan(0, 16));

    private static RecoveryScopeEvidence BuildRewindEvidence(
        string[] requiredDestinations,
        string[] extraAuthorities,
        string effectDestination)
    {
        var restore = BaseUtc;
        var through = BaseUtc.AddMinutes(5);
        string[] allAuthorities = ["ingress", "workload", .. extraAuthorities];
        var enumerations = allAuthorities
            .Select(auth => new RecoveryEnumeration(auth, restore.AddMinutes(-1), through.AddMinutes(1), Complete: true))
            .ToArray();
        var opId = Guid.Parse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
        var effId = Guid.Parse("11111111-2222-3333-4444-555555555555");
        var mutations = new[]
        {
            new RecoveryMutationEvidence(opId, "rcpt-1", RecoveryEvidenceDisposition.Applied, MatchedInRestoredState: true),
        };
        var effects = new[]
        {
            new RecoveryEffectEvidence(
                effId,
                opId,
                effectDestination,
                new string('f', 64),
                restore.AddSeconds(5),
                restore.AddHours(1),
                "proof-1",
                RecoveryEvidenceDisposition.Applied,
                null,
                MatchedInRestoredState: true),
        };
        return new RecoveryScopeEvidence(
            new RecoveryEpoch("inst-1", 2),
            new RecoveryScope("tenant-1", "scope-1"),
            "ev-1",
            "rp-1",
            restore,
            through,
            requiredDestinations,
            enumerations,
            mutations,
            effects);
    }

    private sealed class CaptureMergeArgumentBindings : IContinuationBindings
    {
        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments) => arguments[1];
    }

    private sealed class FaultyArtifactReader(Dictionary<string, Func<Stream>> factories) : IRecoveryArtifactReader
    {
        public ValueTask<RecoveryArtifactRead> OpenVerifiedVersionAsync(RecoveryReference reference, CancellationToken cancellationToken) =>
            ValueTask.FromResult<RecoveryArtifactRead>(new RecoveryArtifactRead.Available(factories[reference.Location]()));
    }

    private sealed class PartialThenThrowStream(byte[] initialChunk, Exception failure) : Stream
    {
        private bool sentFirstChunk;

        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count) =>
            throw new NotSupportedException();

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (!this.sentFirstChunk)
            {
                this.sentFirstChunk = true;
                initialChunk.AsMemory().CopyTo(buffer);
                return ValueTask.FromResult(initialChunk.Length);
            }

            return ValueTask.FromException<int>(failure);
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
