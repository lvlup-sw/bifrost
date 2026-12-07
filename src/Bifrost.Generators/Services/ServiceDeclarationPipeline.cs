// =============================================================================
// <copyright file="ServiceDeclarationPipeline.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
using System.Text;
using Strategos.Generators.Helpers;
using Strategos.Generators.ServiceModel;
using Strategos.Generators.ServiceModel.Compilation;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Text;

namespace Strategos.Generators.Services;

/// <summary>Compiles marked service declarations during build and emits only the requested role contract.</summary>
internal static partial class ServiceDeclarationPipeline
{
    internal static void Register(IncrementalGeneratorInitializationContext context)
    {
        var declarations = context.SyntaxProvider.ForAttributeWithMetadataName(
            "Strategos.Services.ServiceAttribute",
            static (node, _) => node is ClassDeclarationSyntax or MethodDeclarationSyntax,
            static (candidate, _) => candidate.TargetSymbol);

        var inputs = context.CompilationProvider.Combine(declarations.Collect());
        var configuration = context.AnalyzerConfigOptionsProvider.Combine(context.AdditionalTextsProvider.Collect());
        context.RegisterSourceOutput(inputs.Combine(configuration), static (output, data) =>
            Generate(output, data.Left.Left, data.Left.Right, data.Right.Left, data.Right.Right));
    }

    private static void Generate(
        SourceProductionContext output,
        Compilation compilation,
        ImmutableArray<ISymbol> declarations,
        AnalyzerConfigOptionsProvider options,
        ImmutableArray<AdditionalText> additionalFiles)
    {
        var role = RequestedRole(options.GlobalOptions);
        if (role is null && options.GlobalOptions.TryGetValue("build_property.StrategosServiceRole", out var roleName) && !string.IsNullOrWhiteSpace(roleName))
        {
            Report(output, Location.None, new("BF102", "role", "Use Coordinator, Dispatcher, or Worker as StrategosServiceRole."));
            return;
        }

        if (options.GlobalOptions.TryGetValue("build_property.StrategosServiceSchemaVersion", out var schema) &&
            !string.IsNullOrWhiteSpace(schema) && schema is not ("1" or "2"))
        {
            Report(output, Location.None, new("BF102", "role", "Unsupported StrategosServiceSchemaVersion."));
            return;
        }

        var modules = ReadModules(output, options, additionalFiles);
        var includesAttribute = SemanticDeclarationBinder.GetAuthoringType(compilation, "Strategos.Services.Routes.IncludesWorkflowAttribute");
        var catalogTypes = new HashSet<INamedTypeSymbol>(SymbolEqualityComparer.Default);
        foreach (var name in new[] { "ServiceOptions", "Pool", "Job`2", "Schedule`1", "InstallRelativeSchedule`1", "CatalogSchedule`1" })
        {
            if (SemanticDeclarationBinder.GetAuthoringType(compilation, "Strategos.Services.Routes." + name) is { } type)
            {
                catalogTypes.Add(type);
            }
        }
        var processed = new HashSet<IMethodSymbol>(SymbolEqualityComparer.Default);
        var emittedCatalogs = new HashSet<INamedTypeSymbol>(SymbolEqualityComparer.Default);
        var declaredKeys = new HashSet<string>(StringComparer.Ordinal);
        var emitted = new SortedDictionary<string, string>(StringComparer.Ordinal);
        foreach (var declaration in declarations)
        {
            var methods = declaration switch
            {
                IMethodSymbol method => [method],
                INamedTypeSymbol type => type.GetMembers("Define").OfType<IMethodSymbol>().ToArray(),
                _ => Array.Empty<IMethodSymbol>(),
            };
            var location = declaration.Locations.FirstOrDefault() ?? Location.None;
            var handleTypes = new Dictionary<(string Kind, VersionedKey Key), ImmutableArray<ITypeSymbol>>();
            var catalog = declaration as INamedTypeSymbol ?? declaration.ContainingType;
            if (!emittedCatalogs.Add(catalog))
            {
                Report(output, location, new("BF002", catalog.Name, "A containing class can declare at most one service."));
                continue;
            }
            var includes = catalog.GetAttributes().Where(attribute => SemanticDeclarationBinder.Is(attribute.AttributeClass, includesAttribute)).ToArray();
            Dictionary<(string Key, long Generation), TimeSpan> offsets = [];
            IReadOnlyList<ApprovalReviewContract> reviews = [];
            CompiledService? service;
            if (includes.Length > 0 || declaration is INamedTypeSymbol && (methods.Length == 0 ||
                catalog.GetMembers().OfType<IPropertySymbol>().Any(p => p.Type is INamedTypeSymbol n && catalogTypes.Contains(n.OriginalDefinition))))
            {
                service = CompileRoutes(output, compilation, catalog, includes, modules, out handleTypes, out offsets, out reviews);
            }
            else
            {
                if (methods.Length != 1)
                {
                    Report(output, location, new("BF002", declaration.Name, "A marked class requires one static Define method."));
                    continue;
                }

                if (!processed.Add(methods[0]))
                {
                    continue;
                }

                var result = SemanticDeclarationBinder.Compile(compilation, methods[0], modules, cancellationToken: output.CancellationToken,
                    handleTypes: handleTypes);
                foreach (var diagnostic in result.Diagnostics)
                {
                    var declarationTree = methods[0].DeclaringSyntaxReferences.FirstOrDefault()?.SyntaxTree;
                    Report(output, SourceLocation(declarationTree, diagnostic.Source, location), diagnostic);
                }

                service = result.Service;
            }

            if (service is not null && EmitCompiled(output, emitted, declaredKeys, service, role, schema, location, offsets.Count > 0) &&
                compilation.GetTypeByMetadataName("Bifrost.Contracts.JobHandle`2") is not null)
            {
                EmitTypedHandles(output, catalog, service, handleTypes, offsets, reviews);
            }
        }

        foreach (var file in additionalFiles.Where(IsRootService).OrderBy(file => file.Path, StringComparer.Ordinal))
        {
            if (options.GetOptions(file).TryGetValue("build_metadata.AdditionalFiles.StrategosServiceModuleVersion", out var version)
                && !string.IsNullOrWhiteSpace(version))
            {
                continue;
            }

            var content = file.GetText(output.CancellationToken);
            var location = FileLocation(file.Path, content, null);
            if (content is null)
            {
                Report(output, location, new("BF001", "$", "The service declaration is unreadable."));
                continue;
            }

            var result = ServiceCompiler.CompileJson(content.ToString(), modules);
            foreach (var diagnostic in result.Diagnostics)
            {
                Report(output, FileLocation(file.Path, content, diagnostic.Source), diagnostic);
            }

            if (result.Service is { } service)
            {
                EmitCompiled(output, emitted, declaredKeys, service, role, schema, location);
            }
        }

        if (emitted.Count > 0)
        {
            GeneratedCodeStamper.AddStampedSource(output, "StrategosServiceCatalog.g.cs", EmitCatalog(emitted, role));
        }
    }

    private static CompiledService? CompileRoutes(SourceProductionContext output, Compilation compilation, INamedTypeSymbol catalog, AttributeData[] includes,
        IReadOnlyDictionary<VersionedKey, ServiceDefinition> modules,
        out Dictionary<(string Kind, VersionedKey Key), ImmutableArray<ITypeSymbol>> handleTypes,
        out Dictionary<(string Key, long Generation), TimeSpan> offsets, out IReadOnlyList<ApprovalReviewContract> reviews)
    {
        var binder = new DeclarationInterpreter(compilation, null, output.CancellationToken);
        handleTypes = binder.HandleTypes;
        reviews = binder.ApprovalReviews;
        offsets = binder.InstallationOffsets;
        var location = catalog.Locations[0];
        try
        {
            var result = binder.CompileRoutes(catalog, includes, modules);
            foreach (var diagnostic in result.Diagnostics)
            {
                Report(output, binder.Locate(diagnostic.Path) ?? location, diagnostic);
            }

            return result.Service;
        }
        catch (DeclarationException error)
        {
            Report(output, error.Location ?? location, error.Diagnostic);
        }
        catch (Exception error) when (error is ArgumentException or OverflowException)
        {
            Report(output, binder.LastInvocation ?? location, new("BF103", catalog.Name, error.Message));
        }

        return null;
    }

    private static bool IsRootService(AdditionalText text) =>
        text.Path.EndsWith(".service.json", StringComparison.OrdinalIgnoreCase);

    private static bool EmitCompiled(
        SourceProductionContext output,
        SortedDictionary<string, string> emitted,
        HashSet<string> declaredKeys,
        CompiledService service,
        ServiceRole? role,
        string? schema,
        Location location,
        bool needsAnchor = false)
    {
        int required = role == ServiceRole.Coordinator ? service.Coordinator.Header.RoleSchemaVersion : 1;
        if (role.HasValue && !string.IsNullOrWhiteSpace(schema) && schema != required.ToString(CultureInfo.InvariantCulture))
        {
            Report(output, location, new("BF102", "role", $"This role requires StrategosServiceSchemaVersion {required}."));
            return false;
        }

        var serviceKey = service.Graph.ServiceKey;
        if (!declaredKeys.Add(serviceKey))
        {
            Report(output, location, new("BF101", serviceKey, "Declare the service key only once in this assembly."));
            return false;
        }

        if (needsAnchor)
        {
            return true;
        }

        var identifier = PortablePlatform.Sha256Hex(Encoding.UTF8.GetBytes(serviceKey));
        emitted.Add(serviceKey, identifier);
        GeneratedCodeStamper.AddStampedSource(output, $"StrategosService_{identifier}.g.cs", Emit(identifier, service, role));
        return true;
    }

    private static Location FileLocation(string path, SourceText? text, DeclarationSourceLocation? source)
    {
        var line = Math.Max((source?.Line ?? 1) - 1, 0);
        var column = Math.Max((source?.Column ?? 1) - 1, 0);
        if (text is null || line >= text.Lines.Count || column > text.Lines[line].Span.Length)
        {
            line = 0;
            column = 0;
        }

        var position = new LinePosition(line, column);
        var offset = text?.Lines[line].Start + column ?? 0;
        return Location.Create(path, new TextSpan(offset, 0), new LinePositionSpan(position, position));
    }

    private static Dictionary<VersionedKey, ServiceDefinition> ReadModules(
        SourceProductionContext output, AnalyzerConfigOptionsProvider options, ImmutableArray<AdditionalText> files)
    {
        var modules = new Dictionary<VersionedKey, ServiceDefinition>();
        foreach (var file in files.OrderBy(file => file.Path, StringComparer.Ordinal))
        {
            if (!options.GetOptions(file).TryGetValue("build_metadata.AdditionalFiles.StrategosServiceModuleVersion", out var version) ||
                string.IsNullOrWhiteSpace(version))
            {
                continue;
            }

            if (!int.TryParse(version, NumberStyles.None, CultureInfo.InvariantCulture, out var moduleVersion) || moduleVersion < 1 ||
                file.GetText(output.CancellationToken) is not { } content)
            {
                Report(output, Location.None, new("BF110", Path.GetFileName(file.Path), "A readable portable module and positive version are required."));
                continue;
            }

            if (ServiceCompiler.ReadPortableJson(content.ToString(), out var diagnostic) is not { ServiceKey: { } name } graph)
            {
                Report(output, Location.None, new("BF110", Path.GetFileName(file.Path), diagnostic?.Message ?? "The module requires a service key."));
                continue;
            }

            try
            {
                var key = new VersionedKey(name, moduleVersion);
                if (modules.ContainsKey(key))
                {
                    Report(output, Location.None, new("BF101", Path.GetFileName(file.Path), "The supplied module key and version are duplicated."));
                }
                else
                {
                    modules.Add(key, graph);
                }
            }
            catch (ArgumentException)
            {
                Report(output, Location.None, new("BF110", Path.GetFileName(file.Path), "The module has an invalid portable key."));
            }
        }

        return modules;
    }

    private static ServiceRole? RequestedRole(AnalyzerConfigOptions options) =>
        options.TryGetValue("build_property.StrategosServiceRole", out var role) &&
        Enum.TryParse<ServiceRole>(role, ignoreCase: true, out var parsed) &&
        string.Equals(parsed.ToString(), role, StringComparison.OrdinalIgnoreCase) ? parsed : null;

    private static string Emit(string className, CompiledService service, ServiceRole? role)
    {
        var (manifest, requirements) = role switch
        {
            ServiceRole.Coordinator => (RoleArtifacts.Write(service.Coordinator), RoleArtifacts.Requirements(service.Coordinator)),
            ServiceRole.Dispatcher => (RoleArtifacts.Write(service.Dispatcher), RoleArtifacts.Requirements(service.Dispatcher)),
            ServiceRole.Worker => (RoleArtifacts.Write(service.Worker), RoleArtifacts.Requirements(service.Worker)),
            _ => (string.Empty, null),
        };
        var source = new StringBuilder("// <auto-generated/>\nnamespace Strategos.Generated;\n");
        source.Append("internal static class Service_").Append(className).Append("\n{\n");
        Constant(source, "ServiceKey", service.Graph.ServiceKey);
        Constant(source, "GraphDigest", service.Digest);
        if (requirements is not null)
        {
            Constant(source, "Role", requirements.Header.Role.ToString());
            Constant(source, "RoleManifestJson", manifest);
            Constant(source, "RequirementsJson", RoleArtifacts.Write(requirements));
            Constant(source, "JobCatalogJson", RoleArtifacts.Write(service.JobsFor(requirements.Header.Role)));
            source.Append("    internal static readonly global::System.Collections.Immutable.ImmutableArray<string> BindingIds = [");
            source.Append(string.Join(", ", requirements.Bindings.Select(binding => Quoted(binding.Id)))).Append("];\n");
        }

        return source.Append("}\n").ToString();
    }

    private static string EmitCatalog(SortedDictionary<string, string> emitted, ServiceRole? role)
    {
        var source = new StringBuilder(
            """
            // <auto-generated/>
            #nullable enable
            namespace Strategos.Generated;

            internal readonly record struct ServiceArtifact(string GraphDigest, string? Role, string? ManifestJson, string? RequirementsJson, string? JobCatalogJson);

            internal static class ServiceCatalog
            {
                internal static ServiceArtifact For(string serviceKey) => serviceKey switch
                {

            """);
        foreach (var service in emitted)
        {
            string type = "Service_" + service.Value;
            source.Append("        ").Append(Quoted(service.Key)).Append(" => new(")
                .Append(type).Append(".GraphDigest, ");
            if (role.HasValue)
            {
                source.Append(type).Append(".Role, ").Append(type).Append(".RoleManifestJson, ").Append(type).Append(".RequirementsJson, ").Append(type).Append(".JobCatalogJson");
            }
            else
            {
                source.Append("null, null, null, null");
            }

            source.AppendLine("),");
        }

        source.AppendLine("        _ => throw new global::System.ArgumentException(\"Unknown Strategos service.\", nameof(serviceKey)),");
        return source.AppendLine("    };").AppendLine("}").ToString();
    }

    private static void Constant(StringBuilder source, string name, string value) =>
        source.Append("    internal const string ").Append(name).Append(" = ").Append(Quoted(value)).Append(";\n");

    private static string Quoted(string value) => SymbolDisplay.FormatLiteral(value, quote: true);

    private static Location SourceLocation(SyntaxTree? tree, DeclarationSourceLocation? source, Location fallback)
    {
        if (tree is null || source is not { Line: > 0, Column: > 0 })
        {
            return fallback;
        }

        var lines = tree.GetText().Lines;
        var line = source.Line.Value - 1;
        var column = source.Column.Value - 1;
        if (line >= lines.Count || column > lines[line].Span.Length)
        {
            return fallback;
        }

        return Location.Create(tree, new TextSpan(lines[line].Start + column, 0));
    }

    private static void Report(SourceProductionContext output, Location location, CompilerDiagnostic diagnostic)
    {
        var descriptor = new DiagnosticDescriptor(diagnostic.Code, "Strategos service declaration", "{0} ({1})", "Strategos", DiagnosticSeverity.Error, true);
        output.ReportDiagnostic(Diagnostic.Create(descriptor, location, diagnostic.Message, diagnostic.Path));
    }
}
