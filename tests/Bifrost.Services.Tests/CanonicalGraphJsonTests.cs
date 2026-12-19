// =============================================================================
// <copyright file="CanonicalGraphJsonTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;

using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

/// <summary>Runs the conformance cases of the RFC 8785 codec and of the header probe on the runtime copy of the service compiler.</summary>
[InheritsTests]
public sealed class CanonicalGraphJsonTests : CanonicalGraphJsonConformance
{
    /// <inheritdoc />
    protected override byte[]? Canonicalize(byte[] utf8Json) =>
        CanonicalGraphJson.TryCanonicalize(utf8Json, out var canonical, out _) ? canonical : null;

    /// <inheritdoc />
    protected override string DescribeFault(byte[] utf8Json) =>
        CanonicalGraphJson.TryCanonicalize(utf8Json, out _, out var fault)
            ? fault.Kind.ToString()
            : string.Create(CultureInfo.InvariantCulture, $"{fault.Kind}@{fault.Line}:{fault.Column}");

    /// <inheritdoc />
    protected override bool IsCanonical(byte[] utf8Json) => CanonicalGraphJson.IsCanonical(utf8Json);

    /// <inheritdoc />
    protected override string ComputeDigest(byte[] canonical) => CanonicalGraphJson.ComputeDigest(canonical);

    /// <inheritdoc />
    protected override string ProbeHeader(byte[] utf8Json) => CanonicalGraphJson.Header.Probe(utf8Json).Match(
        legacy: static version => string.Create(CultureInfo.InvariantCulture, $"legacy:{version}"),
        portable: static features => "portable:" + string.Join(",", features),
        unsupportedFormat: static (version, at) => string.Create(CultureInfo.InvariantCulture, $"unsupported-format:{version}@{at.Line}:{at.Column}"),
        unsupportedFeature: static (feature, index, at) => string.Create(CultureInfo.InvariantCulture, $"unsupported-feature:{feature}#{index}@{at.Line}:{at.Column}"),
        undetermined: static () => "undetermined");

    /// <inheritdoc />
    protected override ReportedDiagnostic? Read(string json, string root)
    {
        var diagnostic = root == PortableServiceReader.SchemaAdapterRoot
            ? CanonicalGraphJson.TryCanonicalize(System.Text.Encoding.UTF8.GetBytes(json), out var canonical, out _)
                ? PortableServiceReader.CheckSchemaAdapter(System.Text.Encoding.UTF8.GetString(canonical), PortableDeclarationFixtures.Shapes())
                : null
            : ReadDefinition(json);
        return diagnostic is null ? null : new ReportedDiagnostic(
            diagnostic.Code, diagnostic.Path, diagnostic.Message, diagnostic.Source?.Line, diagnostic.Source?.Column, diagnostic.Source?.JsonPointer);

        static CompilerDiagnostic? ReadDefinition(string json)
        {
            _ = ServiceCompiler.ReadPortableJson(json, PortableDeclarationFixtures.Programs(), out var diagnostic);
            return diagnostic;
        }
    }

    /// <inheritdoc />
    protected override IReadOnlyList<ReportedDiagnostic> Compile(string json, out string? digest)
    {
        var compilation = ServiceCompiler.CompileJson(json, null, PortableDeclarationFixtures.Programs());
        digest = compilation.Service?.Digest;
        return [.. compilation.Diagnostics.Select(static diagnostic => new ReportedDiagnostic(
            diagnostic.Code, diagnostic.Path, diagnostic.Message, diagnostic.Source?.Line, diagnostic.Source?.Column, diagnostic.Source?.JsonPointer))];
    }
}
