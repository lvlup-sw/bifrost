// =============================================================================
// <copyright file="CanonicalGraphJsonGeneratorTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;

using Bifrost.Tests.Shared;

using GeneratorCodec = Bifrost.Generators.ServiceModel.Compilation.CanonicalGraphJson;
using GeneratorCompiler = Bifrost.Generators.ServiceModel.Compilation.ServiceCompiler;
using GeneratorReader = Bifrost.Generators.ServiceModel.Compilation.PortableServiceReader;

namespace Bifrost.Generators.Tests.Services;

/// <summary>
/// Runs the conformance cases of the RFC 8785 codec and of the header probe on the copy of the service compiler
/// that is compiled into the netstandard2.0 generator.
/// </summary>
[InheritsTests]
public sealed class CanonicalGraphJsonGeneratorTests : CanonicalGraphJsonConformance
{
    /// <inheritdoc />
    protected override byte[]? Canonicalize(byte[] utf8Json) =>
        GeneratorCodec.TryCanonicalize(utf8Json, out var canonical, out _) ? canonical : null;

    /// <inheritdoc />
    protected override string DescribeFault(byte[] utf8Json) =>
        GeneratorCodec.TryCanonicalize(utf8Json, out _, out var fault)
            ? fault.Kind.ToString()
            : string.Create(CultureInfo.InvariantCulture, $"{fault.Kind}@{fault.Line}:{fault.Column}");

    /// <inheritdoc />
    protected override bool IsCanonical(byte[] utf8Json) => GeneratorCodec.IsCanonical(utf8Json);

    /// <inheritdoc />
    protected override string ComputeDigest(byte[] canonical) => GeneratorCodec.ComputeDigest(canonical);

    /// <inheritdoc />
    protected override string ProbeHeader(byte[] utf8Json) => GeneratorCodec.Header.Probe(utf8Json).Match(
        legacy: static version => string.Create(CultureInfo.InvariantCulture, $"legacy:{version}"),
        portable: static features => "portable:" + string.Join(",", features),
        unsupportedFormat: static (version, at) => string.Create(CultureInfo.InvariantCulture, $"unsupported-format:{version}@{at.Line}:{at.Column}"),
        unsupportedFeature: static (feature, index, at) => string.Create(CultureInfo.InvariantCulture, $"unsupported-feature:{feature}#{index}@{at.Line}:{at.Column}"),
        undetermined: static () => "undetermined");

    /// <inheritdoc />
    protected override ReportedDiagnostic? Read(string json, string root)
    {
        var diagnostic = root == GeneratorReader.SchemaAdapterRoot
            ? GeneratorCodec.TryCanonicalize(System.Text.Encoding.UTF8.GetBytes(json), out var canonical, out _)
                ? GeneratorReader.CheckSchemaAdapter(System.Text.Encoding.UTF8.GetString(canonical), PortableDeclarationFixtures.Shapes())
                : null
            : ReadDefinition(json);
        return diagnostic is null ? null : new ReportedDiagnostic(
            diagnostic.Code, diagnostic.Path, diagnostic.Message, diagnostic.Source?.Line, diagnostic.Source?.Column, diagnostic.Source?.JsonPointer);

        static Bifrost.Generators.ServiceModel.Compilation.CompilerDiagnostic? ReadDefinition(string json)
        {
            _ = GeneratorCompiler.ReadPortableJson(json, PortableDeclarationFixtures.Programs(), out var diagnostic);
            return diagnostic;
        }
    }

    /// <inheritdoc />
    protected override IReadOnlyList<ReportedDiagnostic> Compile(string json, out string? digest)
    {
        var compilation = GeneratorCompiler.CompileJson(json, null, PortableDeclarationFixtures.Programs());
        digest = compilation.Service?.Digest;
        return [.. compilation.Diagnostics.Select(static diagnostic => new ReportedDiagnostic(
            diagnostic.Code, diagnostic.Path, diagnostic.Message, diagnostic.Source?.Line, diagnostic.Source?.Column, diagnostic.Source?.JsonPointer))];
    }
}
