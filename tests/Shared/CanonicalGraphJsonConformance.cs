// =============================================================================
// <copyright file="CanonicalGraphJsonConformance.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace Bifrost.Tests.Shared;

/// <summary>A compiler diagnostic in a form that does not depend on the assembly that produced it.</summary>
/// <param name="Code">The stable diagnostic id.</param>
/// <param name="Path">The path of the diagnostic in the declaration.</param>
/// <param name="Message">The message.</param>
/// <param name="Line">The source line, counted from 1, when the diagnostic has one.</param>
/// <param name="Column">The source column, counted from 1, when the diagnostic has one.</param>
/// <param name="JsonPointer">The JSON pointer of the source location, when the diagnostic has one.</param>
public sealed record ReportedDiagnostic(string Code, string Path, string Message, int? Line, int? Column, string? JsonPointer);

/// <summary>
/// The conformance cases of the RFC 8785 codec and of the header probe. The service compiler is compiled twice,
/// into the runtime and into the generator, so each of the two test projects derives this class and gives its copy.
/// </summary>
public abstract class CanonicalGraphJsonConformance
{
    private const string EmptyLegacyDeclaration =
        "{\"serviceKey\":\"probe\",\"formatVersion\":1,\"pools\":[],\"jobs\":[],\"workflows\":[],\"schedules\":[]," +
        "\"requiredCapabilities\":[],\"roleContracts\":[],\"imports\":[]}";

    private const string EmptyLegacyDeclarationWithTheVersionLast =
        "{\"serviceKey\":\"probe\",\"pools\":[],\"jobs\":[],\"workflows\":[],\"schedules\":[]," +
        "\"requiredCapabilities\":[],\"roleContracts\":[],\"imports\":[],\"formatVersion\":1}";

    private const string AdapterRoot = "ServiceSchemaAdapterV4";

    private const int NumberSeed = 8785;
    private const int NumberCount = 20_000;

    /// <summary>Gets the names of the vectors that RFC 8785 prints.</summary>
    /// <returns>The names.</returns>
    public static IEnumerable<string> PublishedNames() => CanonicalJsonVectors.Published.Select(vector => vector.Name);

    /// <summary>Gets the names of the further rule cases.</summary>
    /// <returns>The names.</returns>
    public static IEnumerable<string> RuleNames() => CanonicalJsonVectors.Rules.Select(vector => vector.Name);

    /// <summary>Gets the names of the shared format 4 fixtures.</summary>
    /// <returns>The names.</returns>
    /// <exception cref="InvalidOperationException">The fixture directory is absent or holds no case.</exception>
    public static IEnumerable<string> FixtureNames() => PortableDeclarationFixtures.Load().Select(fixture => fixture.Name);

    /// <summary>Each vector that RFC 8785 prints gives its published bytes.</summary>
    /// <param name="name">The vector name.</param>
    /// <returns>A task that completes after the assertion.</returns>
    [Test]
    [MethodDataSource(nameof(PublishedNames))]
    public async Task PublishedVectorGivesItsCanonicalBytes(string name)
    {
        await Assert.That(CanonicalJsonVectors.Check(CanonicalJsonVectors.Find(name), this.Canonicalize)).IsNull();
    }

    /// <summary>Each further rule case gives its canonical bytes or is refused.</summary>
    /// <param name="name">The vector name.</param>
    /// <returns>A task that completes after the assertion.</returns>
    [Test]
    [MethodDataSource(nameof(RuleNames))]
    public async Task RuleVectorGivesItsCanonicalBytesOrIsRefused(string name)
    {
        await Assert.That(CanonicalJsonVectors.Check(CanonicalJsonVectors.Find(name), this.Canonicalize)).IsNull();
    }

    /// <summary>
    /// The integer arithmetic of the codec rounds and writes generated numbers as the runtime of the tests does.
    /// The seed is fixed, and a failure states it.
    /// </summary>
    /// <returns>A task that completes after the assertion.</returns>
    [Test]
    public async Task GeneratedNumbersAgreeWithTheRuntimeOfTheTests()
    {
        await Assert.That(CanonicalJsonVectors.CheckNumbers(NumberSeed, NumberCount, this.Canonicalize)).IsNull();
    }

    /// <summary>
    /// The published vectors can fail. A second implementation passes all of them, and it fails at least one when
    /// it sorts by code point, when it copies number text, or when it writes escapes in upper case.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task ABrokenRuleFailsAPublishedVector()
    {
        await Assert.That(Failures(static input => CanonicalJsonVectors.Reference(input))).IsEmpty();
        await Assert.That(Failures(static input => CanonicalJsonVectors.Reference(input, sortByCodePoint: true)))
            .IsEquivalentTo(["rfc8785-3.2.3-sorting"]);
        await Assert.That(Failures(static input => CanonicalJsonVectors.Reference(input, keepNumberText: true)))
            .Contains("rfc8785-appendix-b-two-to-the-68");
        await Assert.That(Failures(static input => CanonicalJsonVectors.Reference(input, upperCaseEscapes: true)))
            .IsEquivalentTo(["rfc8785-3.2.2-example"]);
    }

    /// <summary>The digest is the lowercase SHA-256 of the canonical bytes, and the bytes are not changed first.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task TheDigestIsTheSha256OfTheCanonicalBytes()
    {
        var canonical = CanonicalJsonVectors.Find("rfc8785-3.2.2-example").Canonical!;
        await Assert.That(this.ComputeDigest(canonical)).IsEqualTo(Convert.ToHexStringLower(SHA256.HashData(canonical)));
        await Assert.That(this.ComputeDigest(canonical)).IsEqualTo("2d5e01a318d0f0879ab568c4be289c8b1f64ef8921a53c6277d5e069978baacb");
        var notCanonical = Encoding.ASCII.GetBytes("{ \"b\":1, \"a\":2 }");
        await Assert.That(this.ComputeDigest(notCanonical)).IsEqualTo(Convert.ToHexStringLower(SHA256.HashData(notCanonical)));
    }

    /// <summary>Only the canonical bytes of a document are canonical. Other bytes of the same document are not.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task OnlyTheCanonicalBytesAreCanonical()
    {
        var vector = CanonicalJsonVectors.Find("rfc8785-3.2.2-example");
        await Assert.That(this.IsCanonical(vector.Canonical!)).IsTrue();
        await Assert.That(this.IsCanonical(vector.Input)).IsFalse();
        await Assert.That(this.IsCanonical(Encoding.ASCII.GetBytes("{\"a\":1,\"a\":1}"))).IsFalse();
        await Assert.That(this.IsCanonical(Encoding.ASCII.GetBytes("{\"a\":1}\n"))).IsFalse();
        await Assert.That(this.IsCanonical(Encoding.ASCII.GetBytes("{\"a\":1.0}"))).IsFalse();
    }

    /// <summary>A refusal states its reason and the place of the token that caused it.</summary>
    /// <param name="json">The document.</param>
    /// <param name="expected">The reason, the line and the byte column.</param>
    /// <returns>A task that completes after the assertion.</returns>
    [Test]
    [Arguments("{\"a\":1}", "None")]
    [Arguments("{\"a\":1,\"b\":2,\"a\":3}", "DuplicateName@1:14")]
    [Arguments("{\n  \"b\": {\"k\": 1, \"j\": 2,\n    \"k\": 3}\n}", "DuplicateName@3:5")]
    [Arguments("[1,\n 1e400]", "NumberOutOfRange@2:2")]
    [Arguments("{\"a\":\n\"\\ud800\"}", "InvalidText@2:1")]
    [Arguments("{\"\\udc00\":1}", "InvalidText@1:2")]
    [Arguments("[1,]", "Malformed@1:4")]
    [Arguments("", "Malformed@1:1")]
    public async Task ARefusalStatesItsReasonAndPlace(string json, string expected)
    {
        await Assert.That(this.DescribeFault(Encoding.UTF8.GetBytes(json))).IsEqualTo(expected);
    }

    /// <summary>The header probe gives the format, the first unsupported value with its place, or no answer.</summary>
    /// <param name="json">The declaration.</param>
    /// <param name="expected">The case of the header, in the text form of <see cref="ProbeHeader"/>.</param>
    /// <returns>A task that completes after the assertion.</returns>
    [Test]
    [Arguments("{\"formatVersion\":1}", "legacy:1")]
    [Arguments("{\"serviceKey\":\"s\",\"formatVersion\":2,\"pools\":[", "legacy:2")]
    [Arguments("{\"features\":[\"x\"],\"formatVersion\":1}", "legacy:1")]
    [Arguments("{\"formatVersion\":4}", "portable:")]
    [Arguments("{\"features\":[],\"formatVersion\":4,\"serviceKey\":\"s\",\"workflows\":[{\"formatVersion\":99}]}", "portable:")]
    [Arguments("{\"formatVersion\":99}", "unsupported-format:99@1:18")]
    [Arguments("{\n  \"serviceKey\": \"s\",\n  \"formatVersion\": 99,\n  \"pools\": []\n}", "unsupported-format:99@3:20")]
    [Arguments("{\"formatVersion\":3}", "unsupported-format:3@1:18")]
    [Arguments("{\"formatVersion\":0}", "unsupported-format:0@1:18")]
    [Arguments("{\"formatVersion\":-1}", "unsupported-format:-1@1:18")]
    [Arguments("{\"formatVersion\":2147483647}", "unsupported-format:2147483647@1:18")]
    [Arguments("{\"features\":[\"x\"],\"formatVersion\":99}", "unsupported-format:99@1:35")]
    [Arguments("{\"formatVersion\":4,\"features\":[\"a.v1\",\"b.v1\"]}", "unsupported-feature:a.v1#0@1:32")]
    [Arguments("{\"features\":[\n  \"time-travel.v9\"\n],\"formatVersion\":4}", "unsupported-feature:time-travel.v9#0@2:3")]
    [Arguments("", "undetermined")]
    [Arguments("{", "undetermined")]
    [Arguments("[]", "undetermined")]
    [Arguments("{\"serviceKey\":\"s\"}", "undetermined")]
    [Arguments("{\"workflows\":[{\"formatVersion\":99}]}", "undetermined")]
    [Arguments("{\"formatVersion\":\"4\"}", "undetermined")]
    [Arguments("{\"formatVersion\":4.0}", "undetermined")]
    [Arguments("{\"formatVersion\":4e0}", "undetermined")]
    [Arguments("{\"formatVersion\":2147483648}", "undetermined")]
    [Arguments("{\"formatVersion\":99999999999999999999}", "undetermined")]
    [Arguments("{\"formatVersion\":null}", "undetermined")]
    [Arguments("{\"formatVersion\":4,\"formatVersion\":4}", "undetermined")]
    [Arguments("{\"formatVersion\":99,\"formatVersion\":1}", "undetermined")]
    [Arguments("{\"formatVersion\":4,\"features\":\"x\"}", "undetermined")]
    [Arguments("{\"formatVersion\":4,\"features\":[1]}", "undetermined")]
    [Arguments("{\"formatVersion\":4,\"features\":[\"\\ud800\"]}", "undetermined")]
    [Arguments("{\"formatVersion\":4,\"features\":[],\"features\":[]}", "undetermined")]
    [Arguments("{\"formatVersion\":99,}", "undetermined")]
    [Arguments("{\"formatVersion\":99", "undetermined")]
    [Arguments("{\"formatVersion\":99} x", "undetermined")]
    public async Task TheHeaderProbeGivesOneCase(string json, string expected)
    {
        await Assert.That(this.ProbeHeader(Encoding.UTF8.GetBytes(json))).IsEqualTo(expected);
    }

    /// <summary>
    /// The header probe gives a case, and no exception, for bytes that are not valid text. It reads only the two
    /// header members, so bad text in another member does not hide a version that this host does not support.
    /// </summary>
    /// <param name="hex">The bytes of the declaration, in hexadecimal.</param>
    /// <param name="expected">The case of the header.</param>
    /// <returns>A task that completes after the assertion.</returns>
    [Test]
    [Arguments("7B22FF223A312C22666F726D617456657273696F6E223A39397D", "unsupported-format:99@1:24")]
    [Arguments("7B2261223A22C328222C22666F726D617456657273696F6E223A39397D", "unsupported-format:99@1:27")]
    [Arguments("7B225C7564383030223A312C22666F726D617456657273696F6E223A39397D", "unsupported-format:99@1:29")]
    [Arguments("7B22666F726D617456657273696F6E223A342C226665617475726573223A5B22FF225D7D", "undetermined")]
    [Arguments("EFBBBF7B22666F726D617456657273696F6E223A39397D", "undetermined")]
    [Arguments("FFFE", "undetermined")]
    public async Task TheHeaderProbeGivesACaseForBytesThatAreNotText(string hex, string expected)
    {
        await Assert.That(this.ProbeHeader(Convert.FromHexString(hex))).IsEqualTo(expected);
    }

    /// <summary>A declaration of format 99 gives one <c>BF102</c> that states the version and its place.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task Format99GivesBF102WithTheVersion()
    {
        var diagnostics = this.Compile("{\n  \"serviceKey\": \"future\",\n  \"formatVersion\": 99,\n  \"programs\": {}\n}", out var digest);

        await Assert.That(digest).IsNull();
        await Assert.That(diagnostics).IsEquivalentTo(
            [new ReportedDiagnostic("BF102", "formatVersion", "Unsupported service graph format version 99.", 3, 20, "/formatVersion")]);
    }

    /// <summary>A legacy declaration whose version is changed to 99 gives the same single <c>BF102</c>.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task ALegacyDeclarationWithFormat99GivesBF102()
    {
        var diagnostics = this.Compile(EmptyLegacyDeclaration.Replace("\"formatVersion\":1", "\"formatVersion\":99", StringComparison.Ordinal), out var digest);

        await Assert.That(digest).IsNull();
        await Assert.That(diagnostics.Select(diagnostic => (diagnostic.Code, diagnostic.Path))).IsEquivalentTo([("BF102", "formatVersion")]);
        await Assert.That(diagnostics[0].Message).Contains("99");
    }

    /// <summary>A format 4 declaration with a feature that this host does not know gives one <c>BF102</c> that names it.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task AnUnknownFeatureGivesBF102WithTheFeature()
    {
        var diagnostics = this.Compile("{\"formatVersion\":4,\"features\":[\"time-travel.v9\"],\"serviceKey\":\"future\"}", out var digest);

        await Assert.That(digest).IsNull();
        await Assert.That(diagnostics).IsEquivalentTo(
            [new ReportedDiagnostic("BF102", "features", "Unsupported service graph feature 'time-travel.v9'.", 1, 32, "/features/0")]);
    }

    /// <summary>A feature name that is not a portable identifier is not copied into the message.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task AnUnsafeFeatureNameIsNotCopiedIntoTheMessage()
    {
        var diagnostics = this.Compile("{\"formatVersion\":4,\"features\":[\"known\\nBF001: forged line\"]}", out _);

        await Assert.That(diagnostics.Select(diagnostic => (diagnostic.Code, diagnostic.Path, diagnostic.Message)))
            .IsEquivalentTo([("BF102", "features", "Unsupported service graph feature '<invalid>'.")]);
    }

    /// <summary>A document that is not readable still gives <c>BF001</c>, also when it starts with a header that this host does not support.</summary>
    /// <param name="json">The document.</param>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    [Arguments("")]
    [Arguments("{")]
    [Arguments("not json")]
    [Arguments("{\"formatVersion\":99")]
    [Arguments("{\"formatVersion\":99,}")]
    [Arguments("{\"formatVersion\":99} trailing")]
    [Arguments("{\"formatVersion\":99,\"formatVersion\":99}")]
    [Arguments("{\"formatVersion\":\"99\"}")]
    [Arguments("{\"formatVersion\":99.5}")]
    [Arguments("{\"formatVersion\":4,\"features\":[\"x\"")]
    [Arguments("{\"formatVersion\":4,\"features\":{\"x\":1}}")]
    [Arguments("{\"formatVersion\":1,\"serviceKey\":\"s\",")]
    public async Task MalformedJsonStillGivesBF001(string json)
    {
        var diagnostics = this.Compile(json, out var digest);

        await Assert.That(digest).IsNull();
        await Assert.That(diagnostics.Select(diagnostic => (diagnostic.Code, diagnostic.Path))).IsEquivalentTo([("BF001", "$")]);
    }

    /// <summary>Text that is not valid UTF-16 still gives <c>BF001</c>. The probe does not replace the bad character.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task TextThatIsNotUnicodeStillGivesBF001()
    {
        var diagnostics = this.Compile("{\"formatVersion\":99,\"serviceKey\":\"" + (char)0xD800 + "\"}", out _);

        await Assert.That(diagnostics.Select(diagnostic => diagnostic.Code)).IsEquivalentTo(["BF001"]);
    }

    /// <summary>
    /// The probe does not change a legacy declaration: it compiles to the digest that it had before the probe
    /// existed, wherever the format version is in the document.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task ALegacyDeclarationKeepsItsDigest()
    {
        var diagnostics = this.Compile(EmptyLegacyDeclaration, out var digest);
        var reordered = this.Compile(EmptyLegacyDeclarationWithTheVersionLast, out var reorderedDigest);

        await Assert.That(diagnostics).IsEmpty();
        await Assert.That(reordered).IsEmpty();
        await Assert.That(digest).IsEqualTo("907905c3e21cc1a110842c7ba4c31806cb49cd0611fbdb9e8b56778bf5902407");
        await Assert.That(reorderedDigest).IsEqualTo(digest);
    }

    /// <summary>
    /// Each shared fixture gives the canonical bytes and the digest that it states. The header of a valid service
    /// document is format 4, or names its first feature, because this host supports none. A schema adapter document
    /// has no header. The test has one case for each fixture in the directory. It fails when the directory is absent
    /// or holds no case, so the fixtures cannot pass by not running.
    /// </summary>
    /// <param name="name">The fixture name.</param>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    [MethodDataSource(nameof(FixtureNames))]
    public async Task SharedFixtureGivesItsStatedBytesAndDigest(string name)
    {
        var fixture = PortableDeclarationFixtures.Load().Single(candidate => candidate.Name == name);
        var canonical = this.Canonicalize(fixture.Document);

        await Assert.That(canonical).IsNotNull();
        await Assert.That(Encoding.UTF8.GetString(canonical!)).IsEqualTo(Encoding.UTF8.GetString(fixture.Canonical));
        await Assert.That(canonical!.AsSpan().SequenceEqual(fixture.Canonical)).IsTrue();
        await Assert.That(this.IsCanonical(fixture.Canonical)).IsTrue();
        await Assert.That(this.ComputeDigest(canonical)).IsEqualTo(fixture.Digest);
        if (fixture.Root == AdapterRoot)
        {
            await Assert.That(this.ProbeHeader(canonical)).IsEqualTo("undetermined");
        }
        else if (fixture.Valid)
        {
            await Assert.That(this.ProbeHeader(canonical)).StartsWith(
                fixture.FirstFeature is { } feature ? $"unsupported-feature:{feature}#0@" : "portable:");
        }
    }

    /// <summary>Gets the names of the fixtures whose document the JSON Schema of its root refuses.</summary>
    /// <returns>The names.</returns>
    public static IEnumerable<string> SchemaRefusedFixtureNames() =>
        PortableDeclarationFixtures.Load().Where(fixture => !fixture.SchemaValid).Select(fixture => fixture.Name);

    /// <summary>Gets the names of the fixtures whose document the JSON Schema of its root accepts.</summary>
    /// <returns>The names.</returns>
    public static IEnumerable<string> SchemaAcceptedFixtureNames() =>
        PortableDeclarationFixtures.Load().Where(fixture => fixture.SchemaValid).Select(fixture => fixture.Name);

    /// <summary>
    /// The reader refuses each document that the JSON Schema refuses, with the stable id and the JSON pointer of the
    /// fault. A value form outside its pattern gives <c>BF103</c> at the value, an empty feature name gives
    /// <c>BF103</c> at the name, and a repeated feature name gives <c>BF101</c> at the repetition. A fixture of a new
    /// case has no expectation here, and it fails until one is added.
    /// </summary>
    /// <param name="name">The fixture name.</param>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    [MethodDataSource(nameof(SchemaRefusedFixtureNames))]
    public async Task ADocumentThatTheSchemaRefusesIsRefusedWithItsIdAndPath(string name)
    {
        var fixture = PortableDeclarationFixtures.Load().Single(candidate => candidate.Name == name);
        (string Code, string Path)? expected = fixture.Case switch
        {
            "features-unknown" => ("BF101", "/features/1"),
            "features-empty-name" => ("BF103", "/features/0"),
            _ when fixture.Case.StartsWith("instant-", StringComparison.Ordinal)
                || fixture.Case.StartsWith("duration-", StringComparison.Ordinal)
                || fixture.Case.StartsWith("decimal-", StringComparison.Ordinal) => ("BF103", fixture.Pointer),
            _ => null,
        };

        await Assert.That(expected).IsNotNull().Because($"the case '{fixture.Case}' needs a stated id and path");
        var refusal = this.Read(Encoding.UTF8.GetString(fixture.Document), fixture.Root);
        await Assert.That(refusal is null ? "accepted" : $"{refusal.Code} {refusal.Path}").IsEqualTo($"{expected!.Value.Code} {expected.Value.Path}");
        await Assert.That(refusal!.JsonPointer).IsEqualTo(expected.Value.Path);
        var compiled = this.Compile(Encoding.UTF8.GetString(fixture.Canonical), out var digest);
        await Assert.That(digest).IsNull();
        await Assert.That(compiled.Select(diagnostic => (diagnostic.Code, diagnostic.Path))).IsEquivalentTo([expected.Value]);
    }

    /// <summary>
    /// The reader accepts each document that the JSON Schema accepts, except in two cases. A document that lists a
    /// feature gives <c>BF102</c> with the feature, because this host supports none. A document with a fault that the
    /// fixture states, such as an expression on an approval route or an expression of the wrong type, gives exactly that
    /// fault: its id and its path.
    /// </summary>
    /// <param name="name">The fixture name.</param>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    [MethodDataSource(nameof(SchemaAcceptedFixtureNames))]
    public async Task ADocumentThatTheSchemaAcceptsIsRead(string name)
    {
        var fixture = PortableDeclarationFixtures.Load().Single(candidate => candidate.Name == name);
        var diagnostic = this.Read(Encoding.UTF8.GetString(fixture.Document), fixture.Root);

        if (fixture.ErrorId is { } id)
        {
            await Assert.That(diagnostic is null ? "accepted" : $"{diagnostic.Code} {diagnostic.JsonPointer}").IsEqualTo($"{id} {fixture.ErrorPath}");
        }
        else if (fixture.FirstFeature is { } feature)
        {
            await Assert.That(diagnostic is null ? "accepted" : $"{diagnostic.Code} {diagnostic.Path} {diagnostic.Message}")
                .IsEqualTo($"BF102 features Unsupported service graph feature '{feature}'.");
        }
        else
        {
            await Assert.That(diagnostic).IsNull();
        }
    }

    /// <summary>
    /// Each service fixture that states a diagnostic, a structural fault or a type fault, compiles to exactly that
    /// diagnostic: its id and its path. A wrong-type document is valid by schema, so only the type checker refuses it.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task AFixtureFaultGivesItsIdAndPath()
    {
        var fixtures = PortableDeclarationFixtures.Load()
            .Where(fixture => fixture.ErrorId is not null && fixture.Root == "ServiceDefinitionV4")
            .ToList();

        await Assert.That(fixtures.Count(fixture => fixture.ErrorId == "BF105")).IsGreaterThanOrEqualTo(29);
        foreach (var fixture in fixtures)
        {
            var diagnostics = this.Compile(Encoding.UTF8.GetString(fixture.Document), out var digest);
            await Assert.That(digest).IsNull().Because(fixture.Name);
            await Assert.That(diagnostics.Select(diagnostic => (diagnostic.Code, diagnostic.JsonPointer ?? string.Empty)))
                .IsEquivalentTo([(fixture.ErrorId!, fixture.ErrorPath!)]).Because(fixture.Name);
        }
    }

    /// <summary>
    /// The digest of a format 4 declaration is the SHA-256 of its canonical bytes. For a canonical input it is the hash
    /// of the input bytes, and the same document in another layout has the same digest.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task ThePortableDigestIsTheHashOfTheInputBytes()
    {
        var document = FixtureDocument("features-absent/valid");
        var canonical = this.Canonicalize(Encoding.UTF8.GetBytes(document.ToJsonString()))!;
        var laidOut = document.ToJsonString(new JsonSerializerOptions { WriteIndented = true });

        var compiled = this.Compile(Encoding.UTF8.GetString(canonical), out var digest);
        var compiledLaidOut = this.Compile(laidOut, out var laidOutDigest);

        await Assert.That(compiled).IsEmpty();
        await Assert.That(compiledLaidOut).IsEmpty();
        await Assert.That(digest).IsEqualTo(Convert.ToHexStringLower(SHA256.HashData(canonical)));
        await Assert.That(laidOutDigest).IsEqualTo(digest);
        await Assert.That(laidOut).IsNotEqualTo(Encoding.UTF8.GetString(canonical));
    }

    /// <summary>
    /// Gets the document of a shared fixture as the fixture states it. The shared base document is graph-valid, so a
    /// valid fixture compiles without a change.
    /// </summary>
    /// <param name="name">The fixture name.</param>
    /// <returns>The document.</returns>
    internal static JsonObject FixtureDocument(string name) =>
        JsonNode.Parse(PortableDeclarationFixtures.Load().Single(candidate => candidate.Name == name).Document)!.AsObject();

    /// <summary>Canonicalizes a document with the codec under test.</summary>
    /// <param name="utf8Json">The UTF-8 bytes of the document.</param>
    /// <returns>The canonical bytes, or null when the codec refuses the document.</returns>
    protected abstract byte[]? Canonicalize(byte[] utf8Json);

    /// <summary>Describes the refusal of a document.</summary>
    /// <param name="utf8Json">The UTF-8 bytes of the document.</param>
    /// <returns><c>None</c>, or the reason with the line and the byte column: <c>Reason@line:column</c>.</returns>
    protected abstract string DescribeFault(byte[] utf8Json);

    /// <summary>Tells whether bytes are the canonical form of their document.</summary>
    /// <param name="utf8Json">The UTF-8 bytes of the document.</param>
    /// <returns>True when they are.</returns>
    protected abstract bool IsCanonical(byte[] utf8Json);

    /// <summary>Computes the digest of canonical bytes.</summary>
    /// <param name="canonical">The canonical bytes.</param>
    /// <returns>The digest.</returns>
    protected abstract string ComputeDigest(byte[] canonical);

    /// <summary>Probes the header of a declaration.</summary>
    /// <param name="utf8Json">The UTF-8 bytes of the declaration.</param>
    /// <returns>
    /// One of <c>legacy:version</c>, <c>portable:features</c>, <c>unsupported-format:version@line:column</c>,
    /// <c>unsupported-feature:name#index@line:column</c> and <c>undetermined</c>.
    /// </returns>
    protected abstract string ProbeHeader(byte[] utf8Json);

    /// <summary>Reads a format 4 document with the declaration reader under test.</summary>
    /// <param name="json">The document.</param>
    /// <param name="root">The root model: <c>ServiceDefinitionV4</c> or <c>ServiceSchemaAdapterV4</c>.</param>
    /// <returns>The first fault of the document, or null when the reader accepts it.</returns>
    protected abstract ReportedDiagnostic? Read(string json, string root);

    /// <summary>Compiles a JSON declaration with the service compiler under test.</summary>
    /// <param name="json">The declaration.</param>
    /// <param name="digest">The digest of the compiled service, or null when the compilation failed.</param>
    /// <returns>The diagnostics.</returns>
    protected abstract IReadOnlyList<ReportedDiagnostic> Compile(string json, out string? digest);

    private static List<string> Failures(Func<byte[], byte[]?> canonicalize) =>
        [.. CanonicalJsonVectors.Published.Where(vector => CanonicalJsonVectors.Check(vector, canonicalize) is not null).Select(vector => vector.Name)];
}
