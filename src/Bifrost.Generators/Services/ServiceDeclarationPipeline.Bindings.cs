// =============================================================================
// <copyright file="ServiceDeclarationPipeline.Bindings.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using Bifrost.Analyzers.Shared;
using Bifrost.Generators.Helpers;
using Bifrost.Generators.ServiceModel;
using Bifrost.Generators.ServiceModel.Compilation;

namespace Bifrost.Generators.Services;

internal static partial class ServiceDeclarationPipeline
{
    private const string Json = "global::System.Text.Json.";
    private const string Continuation = "global::Bifrost.Execution.Continuation.";
    private const string ServiceCompilation = "global::Bifrost.Services.Compilation.";
    private const string Immutable = "global::System.Collections.Immutable.";
    private const string CompilerServices = "global::System.Runtime.CompilerServices.";
    private const string Invariant = "global::System.Globalization.CultureInfo.InvariantCulture";

    private static readonly SymbolDisplayFormat BindingTypeFormat = SymbolDisplayFormat.FullyQualifiedFormat
        .AddMiscellaneousOptions(SymbolDisplayMiscellaneousOptions.IncludeNullableReferenceTypeModifier);

    // Hosts used to hand-write this adapter; the generated one calls the same [Binding] methods the declaration named.
    // Private bindings are reached through UnsafeAccessor, so the emitted code needs no reflection or trimming roots.
    // A binding the generator cannot call becomes a partial method that the author implements on their own partial
    // declaration of the class; without that declaration the class is not emitted and BF111 names every binding and reason.
    private static void EmitContinuationBindings(List<(string HintName, string Source)> sources, List<Diagnostic> diagnostics,
        Compilation compilation, INamedTypeSymbol catalog, CompiledService service,
        IReadOnlyDictionary<(ServiceRole Role, string Id), BindingImplementation> bindings, IReadOnlyDictionary<string, IFieldSymbol> routeGuards,
        IReadOnlyDictionary<string, INamedTypeSymbol> outcomeCases)
    {
        if (compilation.GetTypeByMetadataName("Bifrost.Execution.Continuation.IActivatedContinuationBindings") is null)
        {
            return;
        }

        var required = RoleArtifacts.Requirements(service.Coordinator).Bindings.ToDictionary(binding => binding.Id, StringComparer.Ordinal);
        var ids = bindings.Keys.Where(key => key.Role == ServiceRole.Coordinator).Select(key => key.Id)
            .Concat(required.Keys).Distinct(StringComparer.Ordinal).OrderBy(id => id, StringComparer.Ordinal).ToList();
        if (ids.Count == 0)
        {
            return;
        }

        var bindingsClass = catalog.Name + "ContinuationBindings";
        var qualified = catalog.ContainingNamespace.IsGlobalNamespace
            ? bindingsClass
            : catalog.ContainingNamespace.ToDisplayString() + "." + bindingsClass;
        var declared = compilation.Assembly.GetTypeByMetadataName(qualified);
        var completes = declared is not null && IsCompletablePartial(declared);
        if (declared is not null && !completes)
        {
            return;
        }

        var accessors = new StringBuilder();
        if (routeGuards.Count != 0)
        {
            accessors.Append("        private static bool MatchesRoute<TRoute>(TRoute selected, TRoute expected) where TRoute : struct, global::System.Enum =>\n")
                .Append("            global::System.Enum.IsDefined(selected) ? global::System.Collections.Generic.EqualityComparer<TRoute>.Default.Equals(selected, expected)\n")
                .Append("                : throw new global::System.InvalidOperationException(\"The branch selector returned an undeclared route.\");\n");
        }

        var cases = new StringBuilder();
        var stateStepCases = new StringBuilder();
        var guardCases = new StringBuilder();
        var instantCases = new StringBuilder();
        var opKeyCases = new StringBuilder();
        var joinCases = new StringBuilder();
        var materializeTypes = new List<(ITypeSymbol Type, string TypeDisplay, string SlotExpr)>();
        var materializeTypeSet = new HashSet<string>(StringComparer.Ordinal);
        var hooks = new StringBuilder();
        var refusals = new List<string>();
        var hookNames = new HashSet<string>(StringComparer.Ordinal);
        var typeSlots = new List<(string TypeDisplay, string FieldName)>();
        var typeSlotsByDisplay = new Dictionary<string, string>(StringComparer.Ordinal);
        string RegisterTypeSlot(ITypeSymbol type)
        {
            var display = type.ToDisplayString(BindingTypeFormat);
            if (!typeSlotsByDisplay.TryGetValue(display, out var fieldName))
            {
                fieldName = "typeInfo" + typeSlots.Count.ToString(CultureInfo.InvariantCulture);
                typeSlots.Add((display, fieldName));
                typeSlotsByDisplay.Add(display, fieldName);
            }

            return "ref this." + fieldName;
        }

        void RegisterMaterializeType(ITypeSymbol type)
        {
            if (ScalarKind(type) is not null)
            {
                return;
            }

            var display = type.ToDisplayString(BindingTypeFormat);
            if (!materializeTypeSet.Add(display))
            {
                return;
            }

            int index = MaterializationIndex(compilation, type, materializeTypes);
            materializeTypes.Insert(index, (type, display, RegisterTypeSlot(type)));
        }

        for (var index = 0; index < ids.Count; index++)
        {
            var id = ids[index];
            bindings.TryGetValue((ServiceRole.Coordinator, id), out var method);
            var target = method switch
            {
                BindingImplementation.Named named => BindingTarget(compilation, named.Method, index, accessors),
                DeclarationInterpreter.CheckedInlineExpression inline => EmitInlineBinding(inline, index, accessors),
                null => new BindingCall(null, false, "no [Binding] method in this compilation declares it"),
                _ => throw new InvalidOperationException(),
            };
            var count = method?.ParameterTypes.Length ?? (required.TryGetValue(id, out var reference) ? reference.InputSchemas.Length : 0);
            cases.Append("                case ").Append(Quoted(id)).Append(":\n")
                .Append("                    Expect(binding, arguments, ").Append(count.ToString(CultureInfo.InvariantCulture)).Append(");\n");
            if (target.Callee is { } callee && method is not null)
            {
                EmitCallableBindingReturn(cases, id, callee, target.Accessor, method, routeGuards, outcomeCases, RegisterTypeSlot);
                EmitTypedBindingCases(
                    id,
                    callee,
                    target.Accessor,
                    method,
                    routeGuards,
                    stateStepCases,
                    guardCases,
                    instantCases,
                    opKeyCases,
                    joinCases,
                    RegisterTypeSlot,
                    RegisterMaterializeType);
                continue;
            }

            refusals.Add("'" + id + "' (" + target.Refusal + ")");
            var hook = HookName(id, hookNames);
            cases.Append("                    return this.").Append(hook).Append("(binding, arguments);\n");
            hooks.Append("\n        /// <summary>Invokes binding <c>").Append(EscapeXml(id)).Append("</c>. The generator cannot call it because ")
                .Append(EscapeXml(target.Refusal ?? string.Empty)).Append(".</summary>\n")
                .Append("        /// <param name=\"binding\">The compiled binding reference.</param>\n")
                .Append("        /// <param name=\"arguments\">JSON values in compiled input order.</param>\n")
                .Append("        /// <returns>A JSON value matching the compiled output schema.</returns>\n")
                .Append("        private partial ").Append(Json).Append("JsonElement ").Append(hook).Append("(global::Bifrost.Services.BindingReference binding, ")
                .Append("global::System.ReadOnlySpan<").Append(Json).Append("JsonElement> arguments);\n");
        }

        if (refusals.Count > 0 && !completes)
        {
            var scope = catalog.ContainingNamespace.IsGlobalNamespace ? "the global namespace" : "namespace " + catalog.ContainingNamespace.ToDisplayString();
            Report(diagnostics, RoslynSymbols.SourceLocationOrNone(catalog), new("BF111", bindingsClass,
                $"{bindingsClass} was not generated because the generator cannot call binding {string.Join(", ", refusals)}. " +
                $"Declare 'partial class {bindingsClass}' in {scope} and implement the partial method generated for each of these bindings."),
                DiagnosticSeverity.Warning);
            return;
        }

        var source = new StringBuilder("// <auto-generated/>\n#nullable enable\n");
        if (!catalog.ContainingNamespace.IsGlobalNamespace)
        {
            source.Append("namespace ").Append(catalog.ContainingNamespace.ToDisplayString()).Append(";\n");
        }

        var signalType = AuthoringSymbols.GetAuthoringType(compilation, "Bifrost.Execution.WorkflowSignal`1");
        var signals = catalog.GetMembers().OfType<IPropertySymbol>()
            .Where(property => property.Type is INamedTypeSymbol type && AuthoringSymbols.Is(type.OriginalDefinition, signalType))
            .OrderBy(property => property.Name, StringComparer.Ordinal).ToArray();
        var signalInterface = signals.Length == 0 ? string.Empty : ", " + SignalReaders;
        var declares = string.Join(" or ", ids.Select(Quoted));
        if (completes)
        {
            source.Append("partial class @").Append(bindingsClass).Append(" : ").Append(Continuation).Append("IContinuationBindings").Append(signalInterface).Append("\n{\n");
        }
        else
        {
            var visibility = catalog.DeclaredAccessibility == Accessibility.Public ? "public" : "internal";
            source.Append("/// <summary>Invokes the coordinator bindings that <see cref=\"").Append(catalog.Name)
                .Append("\"/> declared with <c>[Binding]</c>.</summary>\n")
                .Append("/// <remarks>Pass the JSON options whose resolver covers the state, request and result types the bindings exchange.</remarks>\n")
                .Append(visibility).Append(" sealed class @").Append(bindingsClass).Append(" : ").Append(Continuation).Append("IContinuationBindings").Append(signalInterface).Append("\n{\n");
        }

        source.Append("        private readonly ").Append(Json).Append("JsonSerializerOptions json;\n");
        foreach (var (typeDisplay, fieldName) in typeSlots)
        {
            source.Append("        private ").Append(Json).Append("Serialization.Metadata.JsonTypeInfo<")
                .Append(typeDisplay).Append(">? ").Append(fieldName).Append(";\n");
        }

        source.Append('\n')
            .Append("        /// <summary>Creates the bindings over the application's JSON metadata.</summary>\n")
            .Append("        /// <param name=\"json\">Options that read and write every application type the bindings exchange.</param>\n")
            .Append("        public @").Append(bindingsClass).Append('(').Append(Json).Append("JsonSerializerOptions json)\n        {\n")
            .Append("            global::System.ArgumentNullException.ThrowIfNull(json);\n")
            .Append("            this.json = json.Encoder is null ? new ").Append(Json).Append("JsonSerializerOptions(json) { Encoder = global::System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping } : json;\n");
        if (signals.Length != 0)
        {
            var interpreter = new DeclarationInterpreter(compilation, null, CancellationToken.None);
            source.Append("            this.signalReaders = [\n");
            foreach (var property in signals)
            {
                var member = catalog.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat) + ".@" + property.Name;
                var (name, schema, version, payload) = interpreter.ReadSignalDescriptor(property);
                source.Append("                this.ResolveSignalReader<").Append(payload.ToDisplayString(BindingTypeFormat)).Append(">(")
                    .Append(member).Append(", ").Append(Quoted(name)).Append(", ").Append(Quoted(schema)).Append(", ")
                    .Append(version.ToString(CultureInfo.InvariantCulture)).Append("),\n");
            }

            source.Append("            ];\n        }\n\n")
                .Append("        private readonly ").Append(Immutable).Append("ImmutableArray<").Append(SignalReader).Append("> signalReaders;\n\n")
                .Append("        private ").Append(SignalReader).Append(" ResolveSignalReader<TPayload>(")
                .Append("global::Bifrost.Execution.WorkflowSignal<TPayload> signal, string name, string schema, int version)\n        {\n")
                .Append("            if (signal is null || signal.Name != name || signal.Contract.Schema != schema || signal.Contract.Version != version)\n")
                .Append("            {\n                throw new global::System.InvalidOperationException(\"Signal '\" + name + \"' no longer matches its generated contract.\");\n            }\n")
                .Append("            var reader = (").Append(Json).Append("Serialization.Metadata.JsonTypeInfo<TPayload>)this.json.GetTypeInfo(typeof(TPayload));\n")
                .Append("            return (name, schema, version, reader);\n        }\n\n");
            AppendSignalEnumeration(source, "this.signalReaders");
        }
        else
        {
            source.Append("        }\n\n");
        }

        source
            .Append("        /// <summary>Whether this service declares an implementation for the binding id.</summary>\n")
            .Append("        /// <param name=\"id\">The compiled binding id.</param>\n")
            .Append("        /// <returns>True when a generated case invokes the binding.</returns>\n")
            .Append("        public static bool Declares(string id) => id is ").Append(declares).Append(";\n\n")
            .Append("        /// <inheritdoc/>\n")
            .Append("        public ").Append(Json).Append("JsonElement Invoke(global::Bifrost.Services.BindingReference binding, ")
            .Append("global::System.ReadOnlySpan<").Append(Json).Append("JsonElement> arguments)\n        {\n")
            .Append("            global::System.ArgumentNullException.ThrowIfNull(binding);\n")
            .Append("            switch (binding.Id)\n            {\n")
            .Append(cases)
            .Append("                default:\n")
            .Append("                    throw new global::System.InvalidOperationException(\"The service declares no binding '\" + binding.Id + \"'.\");\n")
            .Append("            }\n        }\n\n");
        AppendTypedMethods(source, stateStepCases, guardCases, instantCases, opKeyCases, joinCases, materializeTypes);
        AppendActivation(source, bindingsClass, signalInterface);
        AppendConversions(source);
        source.Append(hooks).Append(accessors).Append("}\n");
        var hint = Bifrost.Buffers.Utf8Sha256.HexLower(service.Graph.ServiceKey);
        sources.Add(($"BifrostBindings_{hint}.g.cs", source.ToString().Replace("\n    ", "\n")));
    }

    private static void EmitTypedBindingCases(
        string id,
        string callee,
        bool usesAccessor,
        BindingImplementation method,
        IReadOnlyDictionary<string, IFieldSymbol> routeGuards,
        StringBuilder stateStepCases,
        StringBuilder guardCases,
        StringBuilder instantCases,
        StringBuilder opKeyCases,
        StringBuilder joinCases,
        Func<ITypeSymbol, string> registerTypeSlot,
        Action<ITypeSymbol> registerMaterializeType)
    {
        if (method.ParameterTypes.Length == 1)
        {
            EmitSingleArgTypedCase(
                id, callee, usesAccessor, method, routeGuards, stateStepCases, guardCases, instantCases, opKeyCases, registerTypeSlot, registerMaterializeType);
            return;
        }

        if (method.ParameterTypes.Length != 2 ||
            !TryGetJoinedArmStateType(method.ParameterTypes[1], out var armStateType) ||
            armStateType is null ||
            ScalarKind(method.ReturnType) is not null)
        {
            return;
        }

        var seedArg = ReadStateArgument(method.ParameterTypes[0], "seed", id, registerTypeSlot);
        var armsArg = "this.ReadJoinArms<" + armStateType.ToDisplayString(BindingTypeFormat) + ">(arms, " + registerTypeSlot(armStateType) + ", " + Quoted(id) + ")";
        var args = usesAccessor ? "null, " + seedArg + ", " + armsArg : seedArg + ", " + armsArg;
        joinCases.Append("                case ").Append(Quoted(id)).Append(":\n")
            .Append("                    ExpectSchemaCount(binding, 2);\n")
            .Append("                    return WrapTypedState(").Append(callee).Append('(').Append(args).Append("), binding.OutputSchema);\n");
        registerMaterializeType(method.ReturnType);
    }

    private static void EmitSingleArgTypedCase(
        string id,
        string callee,
        bool usesAccessor,
        BindingImplementation method,
        IReadOnlyDictionary<string, IFieldSymbol> routeGuards,
        StringBuilder stateStepCases,
        StringBuilder guardCases,
        StringBuilder instantCases,
        StringBuilder opKeyCases,
        Func<ITypeSymbol, string> registerTypeSlot,
        Action<ITypeSymbol> registerMaterializeType)
    {
        var stateArg = ReadStateArgument(method.ParameterTypes[0], "state", id, registerTypeSlot);
        var call = callee + "(" + (usesAccessor ? "null, " : string.Empty) + stateArg + ")";
        if (routeGuards.TryGetValue(id, out var route))
        {
            guardCases.Append("                case ").Append(Quoted(id)).Append(":\n")
                .Append("                    ExpectSchemaCount(binding, 1);\n")
                .Append("                    return MatchesRoute(").Append(call).Append(", ")
                .Append(route.ContainingType.ToDisplayString(BindingTypeFormat)).Append(".@").Append(route.Name).Append(");\n");
            return;
        }

        var returnKind = ScalarKind(method.ReturnType);
        if (returnKind == "bool")
        {
            guardCases.Append("                case ").Append(Quoted(id)).Append(":\n")
                .Append("                    ExpectSchemaCount(binding, 1);\n")
                .Append("                    return ").Append(call).Append(";\n");
            return;
        }

        if (returnKind == "instant")
        {
            instantCases.Append("                case ").Append(Quoted(id)).Append(":\n")
                .Append("                    ExpectSchemaCount(binding, 1);\n")
                .Append("                    return ").Append(call).Append(";\n");
            return;
        }

        if (returnKind is "operation" or "string")
        {
            var expr = returnKind == "operation" ? call : "new global::Bifrost.Services.OperationKey(" + call + ")";
            opKeyCases.Append("                case ").Append(Quoted(id)).Append(":\n")
                .Append("                    ExpectSchemaCount(binding, 1);\n")
                .Append("                    return ").Append(expr).Append(";\n");
            return;
        }

        if (returnKind is not null || ScalarKind(method.ParameterTypes[0]) is not null)
        {
            return;
        }

        stateStepCases.Append("                case ").Append(Quoted(id)).Append(":\n")
            .Append("                    ExpectSchemaCount(binding, 1);\n")
            .Append("                    return WrapTypedState(").Append(call).Append(", binding.OutputSchema);\n");
        registerMaterializeType(method.ReturnType);
    }

    private static string ReadStateArgument(ITypeSymbol type, string stateParam, string id, Func<ITypeSymbol, string> registerTypeSlot)
    {
        if (ScalarKind(type) is not null)
        {
            var jsonExpr = "this.MaterializeState(in " + stateParam + ")";
            return ScalarKind(type) switch
            {
                "element" => jsonExpr,
                "operation" => "new global::Bifrost.Services.OperationKey(" + jsonExpr + ".GetString()!)",
                "string" => jsonExpr + ".GetString()!",
                "bool" => jsonExpr + ".GetBoolean()",
                "instant" => jsonExpr + ".GetDateTimeOffset()",
                "duration" => "global::System.TimeSpan.Parse(" + jsonExpr + ".GetString()!, " + Invariant + ")",
                "int" => jsonExpr + ".GetInt32()",
                "long" => jsonExpr + ".GetInt64()",
                _ => jsonExpr,
            };
        }

        var display = type.ToDisplayString(BindingTypeFormat);
        return type.IsReferenceType && type.NullableAnnotation != NullableAnnotation.Annotated
            ? "this.RequiredState<" + display + ">(in " + stateParam + ", " + registerTypeSlot(type) + ", " + Quoted(id) + ")"
            : "this.ReadState<" + display + ">(in " + stateParam + ", " + registerTypeSlot(type) + ")";
    }

    private static bool TryGetJoinedArmStateType(ITypeSymbol parameterType, out ITypeSymbol? armStateType)
    {
        armStateType = null;
        if (parameterType is not INamedTypeSymbol arrayType || !arrayType.IsGenericType || arrayType.TypeArguments.Length != 1)
        {
            return false;
        }

        if (arrayType.OriginalDefinition.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat) != "global::System.Collections.Immutable.ImmutableArray<T>")
        {
            return false;
        }

        if (arrayType.TypeArguments[0] is not INamedTypeSymbol armType || !armType.IsGenericType || armType.TypeArguments.Length != 1)
        {
            return false;
        }

        if (armType.OriginalDefinition.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat) != "global::Bifrost.Services.JoinedWorkflowArm<TState>")
        {
            return false;
        }

        armStateType = armType.TypeArguments[0];
        return true;
    }

    private static void AppendTypedMethods(
        StringBuilder source,
        StringBuilder stateStepCases,
        StringBuilder guardCases,
        StringBuilder instantCases,
        StringBuilder opKeyCases,
        StringBuilder joinCases,
        List<(ITypeSymbol Type, string TypeDisplay, string SlotExpr)> materializeTypes)
    {
        source.Append("        /// <inheritdoc/>\n")
            .Append("        public ").Append(Continuation).Append("WorkflowStateValue InvokeStateStep(global::Bifrost.Services.BindingReference binding, in ")
            .Append(Continuation).Append("WorkflowStateValue state)\n        {\n")
            .Append("            global::System.ArgumentNullException.ThrowIfNull(binding);\n")
            .Append("            switch (binding.Id)\n            {\n")
            .Append(stateStepCases)
            .Append("                default:\n")
            .Append("                {\n")
            .Append("                    var json = this.MaterializeState(in state);\n")
            .Append("                    return ").Append(Continuation).Append("WorkflowStateValue.FromJson(this.Invoke(binding, global::System.Runtime.InteropServices.MemoryMarshal.CreateReadOnlySpan(ref json, 1)).Clone());\n")
            .Append("                }\n")
            .Append("            }\n        }\n\n");

        source.Append("        /// <inheritdoc/>\n")
            .Append("        public bool InvokeGuard(global::Bifrost.Services.BindingReference binding, in ")
            .Append(Continuation).Append("WorkflowStateValue state)\n        {\n")
            .Append("            global::System.ArgumentNullException.ThrowIfNull(binding);\n")
            .Append("            switch (binding.Id)\n            {\n")
            .Append(guardCases)
            .Append("                default:\n")
            .Append("                {\n")
            .Append("                    var json = this.MaterializeState(in state);\n")
            .Append("                    return this.Invoke(binding, global::System.Runtime.InteropServices.MemoryMarshal.CreateReadOnlySpan(ref json, 1)).GetBoolean();\n")
            .Append("                }\n")
            .Append("            }\n        }\n\n");

        source.Append("        /// <inheritdoc/>\n")
            .Append("        public global::System.DateTimeOffset InvokeInstant(global::Bifrost.Services.BindingReference binding, in ")
            .Append(Continuation).Append("WorkflowStateValue state)\n        {\n")
            .Append("            global::System.ArgumentNullException.ThrowIfNull(binding);\n")
            .Append("            switch (binding.Id)\n            {\n")
            .Append(instantCases)
            .Append("                default:\n")
            .Append("                {\n")
            .Append("                    var json = this.MaterializeState(in state);\n")
            .Append("                    return this.Invoke(binding, global::System.Runtime.InteropServices.MemoryMarshal.CreateReadOnlySpan(ref json, 1)).GetDateTimeOffset();\n")
            .Append("                }\n")
            .Append("            }\n        }\n\n");

        source.Append("        /// <inheritdoc/>\n")
            .Append("        public global::Bifrost.Services.OperationKey InvokeOperationKey(global::Bifrost.Services.BindingReference binding, in ")
            .Append(Continuation).Append("WorkflowStateValue state)\n        {\n")
            .Append("            global::System.ArgumentNullException.ThrowIfNull(binding);\n")
            .Append("            switch (binding.Id)\n            {\n")
            .Append(opKeyCases)
            .Append("                default:\n")
            .Append("                {\n")
            .Append("                    var json = this.MaterializeState(in state);\n")
            .Append("                    return new global::Bifrost.Services.OperationKey(this.Invoke(binding, global::System.Runtime.InteropServices.MemoryMarshal.CreateReadOnlySpan(ref json, 1)).GetString() ?? string.Empty);\n")
            .Append("                }\n")
            .Append("            }\n        }\n\n");

        source.Append("        /// <inheritdoc/>\n")
            .Append("        public ").Append(Continuation).Append("WorkflowStateValue InvokeJoin(global::Bifrost.Services.BindingReference binding, in ")
            .Append(Continuation).Append("WorkflowStateValue seed, global::System.ReadOnlySpan<")
            .Append(Continuation).Append("JoinArmOutcome> arms)\n        {\n")
            .Append("            global::System.ArgumentNullException.ThrowIfNull(binding);\n")
            .Append("            switch (binding.Id)\n            {\n")
            .Append(joinCases)
            .Append("                default:\n")
            .Append("                {\n")
            .Append("                    global::System.ReadOnlySpan<").Append(Json).Append("JsonElement> args = [this.MaterializeState(in seed), ").Append(Continuation).Append("JoinArmOutcome.ToJsonArray(arms)];\n")
            .Append("                    return ").Append(Continuation).Append("WorkflowStateValue.FromJson(this.Invoke(binding, args).Clone());\n")
            .Append("                }\n")
            .Append("            }\n        }\n\n");

        source.Append("        /// <inheritdoc/>\n")
            .Append("        public ").Append(Json).Append("JsonElement MaterializeState(in ").Append(Continuation).Append("WorkflowStateValue state)\n        {\n")
            .Append("            if (state.HasJson) return state.Json;\n")
            .Append("            switch (state.Typed)\n            {\n");
        foreach (var (_, typeDisplay, slotExpr) in materializeTypes)
        {
            source.Append("                case ").Append(typeDisplay).Append(" typed:\n")
                .Append("                    return this.Write<").Append(typeDisplay).Append(">(typed, ").Append(slotExpr).Append(");\n");
        }

        source.Append("                default:\n")
            .Append("                    throw new global::System.InvalidOperationException(\"The bindings cannot materialize typed workflow state '\" + state.Schema + \"'.\");\n")
            .Append("            }\n        }\n\n");
    }

    /// <summary>Places a more specific state before any switch case that would subsume it.</summary>
    private static int MaterializationIndex(
        Compilation compilation,
        ITypeSymbol type,
        List<(ITypeSymbol Type, string TypeDisplay, string SlotExpr)> cases)
    {
        for (int i = 0; i < cases.Count; i++)
        {
            var conversion = compilation.ClassifyCommonConversion(type, cases[i].Type);
            if (conversion is { IsImplicit: true, IsReference: true }
                || (type.IsValueType && cases[i].Type.IsReferenceType && conversion.IsImplicit && !conversion.IsUserDefined))
            {
                return i;
            }
        }

        return cases.Count;
    }

    private static void EmitCallableBindingReturn(
        StringBuilder cases,
        string id,
        string callee,
        bool usesAccessor,
        BindingImplementation method,
        IReadOnlyDictionary<string, IFieldSymbol> routeGuards,
        IReadOnlyDictionary<string, INamedTypeSymbol> outcomeCases,
        Func<ITypeSymbol, string> registerTypeSlot)
    {
        var arguments = method.ParameterTypes.Select((parameterType, position) =>
            FormatCallableBindingArgument(parameterType, position, id, outcomeCases, registerTypeSlot));
        if (usesAccessor)
        {
            arguments = new[] { "null" }.Concat(arguments);
        }

        var invocation = callee + "(" + string.Join(", ", arguments) + ")";
        var result = routeGuards.TryGetValue(id, out var route)
            ? "Flag(MatchesRoute(" + invocation + ", " + route.ContainingType.ToDisplayString(BindingTypeFormat) + ".@" + route.Name + "))"
            : WriteResult(method.ReturnType, invocation, registerTypeSlot);
        cases.Append("                    return ").Append(result).Append(";\n");
    }

    private static string FormatCallableBindingArgument(
        ITypeSymbol parameterType,
        int position,
        string id,
        IReadOnlyDictionary<string, INamedTypeSymbol> outcomeCases,
        Func<ITypeSymbol, string> registerTypeSlot)
    {
        if (position != 1 || !outcomeCases.TryGetValue(id, out var outcome))
        {
            return ReadArgument(parameterType, position, id, registerTypeSlot);
        }

        var payload = outcome.InstanceConstructors.Single(static c => c.DeclaredAccessibility == Accessibility.Public).Parameters[0].Type;
        return "new " + outcome.ToDisplayString(BindingTypeFormat) + "(" + ReadArgument(payload, position, id, registerTypeSlot) + ")";
    }

    private static bool IsCompletablePartial(INamedTypeSymbol declared) =>
        declared is { TypeKind: TypeKind.Class, IsStatic: false, Arity: 0, ContainingType: null } &&
        declared.DeclaringSyntaxReferences.All(reference =>
            reference.GetSyntax() is ClassDeclarationSyntax syntax && syntax.Modifiers.Any(SyntaxKind.PartialKeyword));

    private static string HookName(string id, HashSet<string> taken)
    {
        var name = new StringBuilder("Invoke");
        var upper = true;
        foreach (var character in id)
        {
            if (!char.IsLetterOrDigit(character) || character > 127)
            {
                upper = true;
                continue;
            }

            name.Append(upper ? char.ToUpperInvariant(character) : character);
            upper = false;
        }

        var candidate = name.ToString();
        for (var suffix = 2; !taken.Add(candidate); suffix++)
        {
            candidate = name.ToString() + suffix.ToString(CultureInfo.InvariantCulture);
        }

        return candidate;
    }

    private static string EscapeXml(string text) =>
        text.Replace("&", "&amp;").Replace("<", "&lt;").Replace(">", "&gt;");

    private static List<INamedTypeSymbol> BindingSources(INamedTypeSymbol catalog, INamedTypeSymbol? bindingsFromAttribute)
    {
        var sources = new List<INamedTypeSymbol>();
        if (bindingsFromAttribute is null)
        {
            return sources;
        }

        foreach (var attribute in catalog.GetAttributes())
        {
            if (AuthoringSymbols.Is(attribute.AttributeClass, bindingsFromAttribute) &&
                attribute.ConstructorArguments.Length == 1 &&
                RoslynSymbols.TryGetConstructorArg(attribute, 0, out var sourceArg) &&
                sourceArg.Value is INamedTypeSymbol source &&
                !sources.Contains(source, SymbolEqualityComparer.Default))
            {
                sources.Add(source);
            }
        }

        return sources;
    }

    private static IReadOnlyDictionary<(ServiceRole Role, string Id), BindingImplementation> WithBindingSources(Compilation compilation,
        IReadOnlyDictionary<(ServiceRole Role, string Id), BindingImplementation> declared, IReadOnlyList<INamedTypeSymbol> sources)
    {
        if (sources.Count == 0 || AuthoringSymbols.GetAuthoringType(compilation, "Bifrost.Services.Routes.BindingAttribute") is not { } attribute)
        {
            return declared;
        }

        var merged = declared.ToDictionary(pair => pair.Key, pair => pair.Value);
        foreach (var source in sources)
        {
            MergeSourceBindingMethods(source, attribute, merged);
        }

        return merged;
    }

    private static void MergeSourceBindingMethods(
        INamedTypeSymbol source,
        INamedTypeSymbol attribute,
        Dictionary<(ServiceRole Role, string Id), BindingImplementation> merged)
    {
        foreach (var method in source.GetMembers().OfType<IMethodSymbol>())
        {
            if (method is not { IsStatic: true, MethodKind: MethodKind.Ordinary })
            {
                continue;
            }

            var binding = method.GetAttributes().FirstOrDefault(data => AuthoringSymbols.Is(data.AttributeClass, attribute));
            if (binding is { ConstructorArguments.Length: 1 } &&
                RoslynSymbols.TryGetConstructorArg(binding, 0, out var idArg) &&
                idArg.Value is string id &&
                !merged.ContainsKey((ServiceRole.Coordinator, id)))
            {
                merged.Add((ServiceRole.Coordinator, id), new BindingImplementation.Named(method));
            }
        }
    }

    private static string? Refusal(Compilation compilation, IMethodSymbol method)
    {
        var within = compilation.Assembly;
        if (method.IsGenericMethod)
        {
            return "it is generic";
        }

        if (method.ReturnsVoid || method.ReturnsByRef || method.ReturnsByRefReadonly)
        {
            return method.ReturnsVoid ? "it returns no value" : "it returns by reference";
        }

        if (method.Parameters.FirstOrDefault(parameter => parameter.RefKind is not (RefKind.None or RefKind.In)) is { } byReference)
        {
            return "parameter '" + byReference.Name + "' is passed by reference";
        }

        var unnamed = new[] { method.ReturnType }.Concat(method.Parameters.Select(parameter => parameter.Type))
            .FirstOrDefault(type => !compilation.IsSymbolAccessibleWithin(type, within));
        if (unnamed is not null)
        {
            return "it uses " + unnamed.ToDisplayString() + ", which this assembly cannot name";
        }

        for (var owner = method.ContainingType; owner is not null; owner = owner.ContainingType)
        {
            if (owner.IsGenericType)
            {
                return "its declaring type " + owner.Name + " is generic";
            }
        }

        return null;
    }

    private static BindingCall BindingTarget(Compilation compilation, IMethodSymbol method, int index, StringBuilder accessors)
    {
        if (Refusal(compilation, method) is { } refusal)
        {
            return new(null, false, refusal);
        }

        var within = compilation.Assembly;
        var owning = method.ContainingType;
        if (compilation.IsSymbolAccessibleWithin(method, within))
        {
            return new(owning.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat) + ".@" + method.Name, false, null);
        }

        if (compilation.GetTypeByMetadataName("System.Runtime.CompilerServices.UnsafeAccessorAttribute") is null)
        {
            return new(null, false, "it is not accessible and the target framework has no UnsafeAccessorAttribute");
        }

        var typedOwner = !owning.IsStatic && compilation.IsSymbolAccessibleWithin(owning, within);
        if (!typedOwner && compilation.GetTypeByMetadataName("System.Runtime.CompilerServices.UnsafeAccessorTypeAttribute") is null)
        {
            return new(null, false, "its declaring type is not accessible and the target framework has no UnsafeAccessorTypeAttribute");
        }

        var name = "Binding" + index.ToString(CultureInfo.InvariantCulture);
        var parameters = method.Parameters.Select((parameter, position) =>
            (parameter.RefKind == RefKind.In ? "in " : string.Empty) +
            parameter.Type.ToDisplayString(BindingTypeFormat) + " value" + position.ToString(CultureInfo.InvariantCulture));
        var target = typedOwner
            ? owning.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat) + "? owner"
            : "[" + CompilerServices + "UnsafeAccessorType(" + Quoted(MetadataName(owning)) + ")] object? owner";
        accessors.Append("\n        [").Append(CompilerServices).Append("UnsafeAccessor(").Append(CompilerServices)
            .Append("UnsafeAccessorKind.StaticMethod, Name = ").Append(Quoted(method.Name)).Append(")]\n")
            .Append("        private static extern ").Append(method.ReturnType.ToDisplayString(BindingTypeFormat)).Append(' ').Append(name)
            .Append('(').Append(string.Join(", ", new[] { target }.Concat(parameters))).Append(");\n");
        return new(name, true, null);
    }

    private static string MetadataName(INamedTypeSymbol type)
    {
        var name = type.MetadataName;
        for (var owner = type.ContainingType; owner is not null; owner = owner.ContainingType)
        {
            name = owner.MetadataName + "+" + name;
        }

        return type.ContainingNamespace.IsGlobalNamespace ? name : type.ContainingNamespace.ToDisplayString() + "." + name;
    }

    private static string ReadArgument(ITypeSymbol type, int position, string id, Func<ITypeSymbol, string> registerTypeSlot)
    {
        var argument = "arguments[" + position.ToString(CultureInfo.InvariantCulture) + "]";
        return ScalarKind(type) switch
        {
            "element" => argument,
            "operation" => "new global::Bifrost.Services.OperationKey(" + argument + ".GetString()!)",
            "string" => argument + ".GetString()!",
            "bool" => argument + ".GetBoolean()",
            "instant" => argument + ".GetDateTimeOffset()",
            "duration" => "global::System.TimeSpan.Parse(" + argument + ".GetString()!, " + Invariant + ")",
            "int" => argument + ".GetInt32()",
            "long" => argument + ".GetInt64()",
            _ when type.IsReferenceType && type.NullableAnnotation != NullableAnnotation.Annotated =>
                "this.Required<" + type.ToDisplayString(BindingTypeFormat) + ">(" + argument + ", " + registerTypeSlot(type) + ", " + Quoted(id) + ")",
            _ => "this.Read<" + type.ToDisplayString(BindingTypeFormat) + ">(" + argument + ", " + registerTypeSlot(type) + ")",
        };
    }

    private static string WriteResult(ITypeSymbol type, string call, Func<ITypeSymbol, string> registerTypeSlot) => ScalarKind(type) switch
    {
        "element" => call,
        "operation" => "Text(" + call + ".Value)",
        "string" => "Text(" + call + ")",
        "bool" => "Flag(" + call + ")",
        "instant" => "Instant(" + call + ")",
        "duration" => "Text(" + call + ".ToString(\"c\", " + Invariant + "))",
        "int" or "long" => "Integer(" + call + ")",
        _ => "this.Write<" + type.ToDisplayString(BindingTypeFormat) + ">(" + call + ", " + registerTypeSlot(type) + ")",
    };

    private static string? ScalarKind(ITypeSymbol type)
    {
        switch (type.SpecialType)
        {
            case SpecialType.System_String:
                return "string";
            case SpecialType.System_Boolean:
                return "bool";
            case SpecialType.System_Int32:
                return "int";
            case SpecialType.System_Int64:
                return "long";
        }

        return type.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat) switch
        {
            "global::System.Text.Json.JsonElement" => "element",
            "global::Bifrost.Services.OperationKey" => "operation",
            "global::System.DateTimeOffset" => "instant",
            "global::System.TimeSpan" => "duration",
            _ => null,
        };
    }

    private const string SignalReader = "(string Name, string Schema, int Version, " + Json + "Serialization.Metadata.JsonTypeInfo Reader)";
    private const string SignalReaders = "global::System.Collections.Generic.IEnumerable<" + SignalReader + ">";

    private static void AppendSignalEnumeration(StringBuilder source, string target)
    {
        source.Append("        global::System.Collections.Generic.IEnumerator<").Append(SignalReader).Append("> ")
            .Append(SignalReaders).Append(".GetEnumerator() => ((").Append(SignalReaders).Append(")").Append(target).Append(").GetEnumerator();\n")
            .Append("        global::System.Collections.IEnumerator global::System.Collections.IEnumerable.GetEnumerator() => ((")
            .Append(SignalReaders).Append(")").Append(target).Append(").GetEnumerator();\n\n");
    }

    private static void AppendActivation(StringBuilder source, string bindingsClass, string signalInterface)
    {
        source.Append("        /// <summary>Binds these implementations to the coordinator executable an activation manifest names.</summary>\n")
            .Append("        /// <param name=\"coordinator\">The compiled coordinator role whose bindings and readers must be implemented.</param>\n")
            .Append("        /// <param name=\"artifactDigest\">The digest of the deployed coordinator executable.</param>\n")
            .Append("        /// <returns>Bindings whose components all carry the executable digest.</returns>\n")
            .Append("        public ").Append(Continuation).Append("IActivatedContinuationBindings Activate(").Append(ServiceCompilation)
            .Append("CoordinatorManifest coordinator, string artifactDigest)\n        {\n")
            .Append("            global::System.ArgumentNullException.ThrowIfNull(coordinator);\n")
            .Append("            global::System.ArgumentException.ThrowIfNullOrWhiteSpace(artifactDigest);\n")
            .Append("            var requirements = ").Append(ServiceCompilation).Append("RoleArtifacts.Requirements(coordinator);\n")
            .Append("            foreach (var required in requirements.Bindings)\n            {\n")
            .Append("                if (!Declares(required.Id))\n                {\n")
            .Append("                    throw new global::System.ArgumentException(\"The coordinator requires binding '\" + required.Id + \"', which this service does not declare.\", nameof(coordinator));\n")
            .Append("                }\n            }\n\n")
            .Append("            return new Activated(this, artifactDigest,\n")
            .Append("                ").Append(Immutable).Append("ImmutableArray.CreateRange(requirements.Bindings, static (binding, digest) => new ")
            .Append(ServiceCompilation).Append("ActivationComponent(binding.Id, digest), artifactDigest),\n")
            .Append("                ").Append(Immutable).Append("ImmutableArray.CreateRange(requirements.SchemaIds, static (schema, digest) => new ")
            .Append(ServiceCompilation).Append("ActivationComponent(schema, digest), artifactDigest));\n        }\n\n")
            .Append("        private sealed class Activated : ").Append(Continuation).Append("IActivatedContinuationBindings").Append(signalInterface).Append("\n        {\n")
            .Append("            private readonly ").Append(bindingsClass).Append(" owner;\n\n")
            .Append("            public Activated(").Append(bindingsClass).Append(" owner, string artifactDigest, ")
            .Append(Immutable).Append("ImmutableArray<").Append(ServiceCompilation).Append("ActivationComponent> bindings, ")
            .Append(Immutable).Append("ImmutableArray<").Append(ServiceCompilation).Append("ActivationComponent> readers)\n            {\n")
            .Append("                this.owner = owner;\n                this.ArtifactDigest = artifactDigest;\n")
            .Append("                this.Bindings = bindings;\n                this.Readers = readers;\n            }\n\n")
            .Append("            public string ArtifactDigest { get; }\n\n")
            .Append("            public ").Append(Immutable).Append("ImmutableArray<").Append(ServiceCompilation).Append("ActivationComponent> Bindings { get; }\n\n")
            .Append("            public ").Append(Immutable).Append("ImmutableArray<").Append(ServiceCompilation).Append("ActivationComponent> Readers { get; }\n\n")
            .Append("            public ").Append(Json).Append("JsonElement Invoke(global::Bifrost.Services.BindingReference binding, ")
            .Append("global::System.ReadOnlySpan<").Append(Json).Append("JsonElement> arguments, ")
            .Append(Continuation).Append("WorkflowActivationContext context) =>\n")
            .Append("                this.owner.Invoke(binding, arguments);\n\n")
            .Append("            public ").Append(Continuation).Append("WorkflowStateValue InvokeStateStep(global::Bifrost.Services.BindingReference binding, in ")
            .Append(Continuation).Append("WorkflowStateValue state, ").Append(Continuation).Append("WorkflowActivationContext context) =>\n")
            .Append("                this.owner.InvokeStateStep(binding, in state);\n\n")
            .Append("            public bool InvokeGuard(global::Bifrost.Services.BindingReference binding, in ")
            .Append(Continuation).Append("WorkflowStateValue state, ").Append(Continuation).Append("WorkflowActivationContext context) =>\n")
            .Append("                this.owner.InvokeGuard(binding, in state);\n\n")
            .Append("            public global::System.DateTimeOffset InvokeInstant(global::Bifrost.Services.BindingReference binding, in ")
            .Append(Continuation).Append("WorkflowStateValue state, ").Append(Continuation).Append("WorkflowActivationContext context) =>\n")
            .Append("                this.owner.InvokeInstant(binding, in state);\n\n")
            .Append("            public global::Bifrost.Services.OperationKey InvokeOperationKey(global::Bifrost.Services.BindingReference binding, in ")
            .Append(Continuation).Append("WorkflowStateValue state, ").Append(Continuation).Append("WorkflowActivationContext context) =>\n")
            .Append("                this.owner.InvokeOperationKey(binding, in state);\n\n")
            .Append("            public ").Append(Continuation).Append("WorkflowStateValue InvokeJoin(global::Bifrost.Services.BindingReference binding, in ")
            .Append(Continuation).Append("WorkflowStateValue seed, global::System.ReadOnlySpan<").Append(Continuation).Append("JoinArmOutcome> arms, ")
            .Append(Continuation).Append("WorkflowActivationContext context) =>\n")
            .Append("                this.owner.InvokeJoin(binding, in seed, arms);\n\n")
            .Append("            public ").Append(Json).Append("JsonElement MaterializeState(in ").Append(Continuation).Append("WorkflowStateValue state, ")
            .Append(Continuation).Append("WorkflowActivationContext context) =>\n")
            .Append("                this.owner.MaterializeState(in state);\n");
        if (signalInterface.Length > 0)
        {
            AppendSignalEnumeration(source, "this.owner");
        }

        source.Append("        }\n\n");
    }

    private static void AppendConversions(StringBuilder source)
    {
        source.Append("        private static readonly ").Append(Json).Append("JsonElement TrueFlag = ParseConstant(\"true\"u8);\n")
            .Append("        private static readonly ").Append(Json).Append("JsonElement FalseFlag = ParseConstant(\"false\"u8);\n")
            .Append("        private static readonly ").Append(Json).Append("JsonElement NullLiteral = ParseConstant(\"null\"u8);\n\n")
            .Append("        private ").Append(Json).Append("Serialization.Metadata.JsonTypeInfo<T> ResolveTypeInfo<T>(\n")
            .Append("            ref ").Append(Json).Append("Serialization.Metadata.JsonTypeInfo<T>? slot)\n        {\n")
            .Append("            var resolved = (").Append(Json).Append("Serialization.Metadata.JsonTypeInfo<T>)this.json.GetTypeInfo(typeof(T));\n")
            .Append("            if (this.json.IsReadOnly) global::System.Threading.Volatile.Write(ref slot, resolved);\n")
            .Append("            return resolved;\n        }\n\n")
            .Append("        private static void Expect(global::Bifrost.Services.BindingReference binding, ")
            .Append("global::System.ReadOnlySpan<").Append(Json).Append("JsonElement> arguments, int count)\n        {\n")
            .Append("            if (arguments.Length != count || binding.InputSchemas.Length != count)\n            {\n")
            .Append("                throw new global::System.ArgumentException(\"Binding '\" + binding.Id + \"' takes \" + count + \" arguments.\", nameof(arguments));\n")
            .Append("            }\n        }\n\n")
            .Append("        private static void ExpectSchemaCount(global::Bifrost.Services.BindingReference binding, int count)\n        {\n")
            .Append("            if (binding.InputSchemas.Length != count)\n            {\n")
            .Append("                throw new global::System.ArgumentException(\"Binding '\" + binding.Id + \"' takes \" + count + \" arguments.\", nameof(binding));\n")
            .Append("            }\n        }\n\n")
            .Append("        private static ").Append(Continuation).Append("WorkflowStateValue WrapTypedState<T>(T value, string schema) =>\n")
            .Append("            value is null ? ").Append(Continuation).Append("WorkflowStateValue.FromJson(NullLiteral) : ")
            .Append(Continuation).Append("WorkflowStateValue.FromTyped(value, schema);\n\n")
            .Append("        private T ReadState<T>(in ").Append(Continuation).Append("WorkflowStateValue state,\n")
            .Append("            ref ").Append(Json).Append("Serialization.Metadata.JsonTypeInfo<T>? slot) =>\n")
            .Append("            state.Typed is T typed ? typed : this.Read<T>(state.Json, ref slot);\n\n")
            .Append("        private T RequiredState<T>(in ").Append(Continuation).Append("WorkflowStateValue state,\n")
            .Append("            ref ").Append(Json).Append("Serialization.Metadata.JsonTypeInfo<T>? slot, string binding) where T : class =>\n")
            .Append("            state.Typed is T typed ? typed : this.Required<T>(state.Json, ref slot, binding);\n\n")
            .Append("        private ").Append(Immutable).Append("ImmutableArray<global::Bifrost.Services.JoinedWorkflowArm<TState>> ReadJoinArms<TState>(\n")
            .Append("            global::System.ReadOnlySpan<").Append(Continuation).Append("JoinArmOutcome> arms,\n")
            .Append("            ref ").Append(Json).Append("Serialization.Metadata.JsonTypeInfo<TState>? slot, string binding)\n        {\n")
            .Append("            if (arms.IsEmpty) return ").Append(Immutable).Append("ImmutableArray<global::Bifrost.Services.JoinedWorkflowArm<TState>>.Empty;\n")
            .Append("            var builder = new global::Bifrost.Services.JoinedWorkflowArm<TState>[arms.Length];\n")
            .Append("            var info = global::System.Threading.Volatile.Read(ref slot) ?? this.ResolveTypeInfo(ref slot);\n")
            .Append("            for (int i = 0; i < arms.Length; i++)\n            {\n")
            .Append("                var arm = arms[i];\n")
            .Append("                var armState = ").Append(Json).Append("JsonSerializer.Deserialize(arm.State, info);\n")
            .Append("                if (armState is null) throw new ").Append(Json).Append("JsonException(\"Binding '\" + binding + \"' requires a \" + typeof(TState).Name + \" value.\");\n")
            .Append("                builder[i] = new global::Bifrost.Services.JoinedWorkflowArm<TState>(arm.Arm, arm.Outcome, armState);\n")
            .Append("            }\n")
            .Append("            return global::System.Runtime.InteropServices.ImmutableCollectionsMarshal.AsImmutableArray(builder);\n        }\n\n")
            .Append("        private T Read<T>(").Append(Json).Append("JsonElement value,\n")
            .Append("            ref ").Append(Json).Append("Serialization.Metadata.JsonTypeInfo<T>? slot) =>\n")
            .Append("            ").Append(Json).Append("JsonSerializer.Deserialize(value,\n")
            .Append("                global::System.Threading.Volatile.Read(ref slot) ?? this.ResolveTypeInfo(ref slot))!;\n\n")
            .Append("        private T Required<T>(").Append(Json).Append("JsonElement value,\n")
            .Append("            ref ").Append(Json).Append("Serialization.Metadata.JsonTypeInfo<T>? slot, string binding) where T : class =>\n")
            .Append("            ").Append(Json).Append("JsonSerializer.Deserialize(value,\n")
            .Append("                global::System.Threading.Volatile.Read(ref slot) ?? this.ResolveTypeInfo(ref slot))\n")
            .Append("                ?? throw new ").Append(Json).Append("JsonException(\"Binding '\" + binding + \"' requires a \" + typeof(T).Name + \" value.\");\n\n")
            .Append("        private ").Append(Json).Append("JsonElement Write<T>(T value,\n")
            .Append("            ref ").Append(Json).Append("Serialization.Metadata.JsonTypeInfo<T>? slot) =>\n")
            .Append("            ").Append(Json).Append("JsonSerializer.SerializeToElement(value,\n")
            .Append("                global::System.Threading.Volatile.Read(ref slot) ?? this.ResolveTypeInfo(ref slot));\n\n")
            .Append("        private static ").Append(Json).Append("JsonElement Text(string? value)\n        {\n")
            .Append("            if (value is null) return NullLiteral;\n")
            .Append("            var buffer = new global::System.Buffers.ArrayBufferWriter<byte>(value.Length + 8);\n")
            .Append("            using (var writer = new ").Append(Json).Append("Utf8JsonWriter(buffer)) writer.WriteStringValue(value);\n")
            .Append("            return ParseConstant(buffer.WrittenSpan);\n        }\n\n")
            .Append("        private static ").Append(Json).Append("JsonElement Flag(bool value) => value ? TrueFlag : FalseFlag;\n\n")
            .Append("        private static ").Append(Json).Append("JsonElement Instant(global::System.DateTimeOffset value)\n        {\n")
            .Append("            global::System.Span<byte> buf = stackalloc byte[64];\n")
            .Append("            buf[0] = (byte)'\"';\n")
            .Append("            global::System.Buffers.Text.Utf8Formatter.TryFormat(value, buf.Slice(1), out int written, new global::System.Buffers.StandardFormat('O'));\n")
            .Append("            buf[written + 1] = (byte)'\"';\n")
            .Append("            return ParseConstant(buf.Slice(0, written + 2));\n        }\n\n")
            .Append("        private static ").Append(Json).Append("JsonElement Integer(long value)\n        {\n")
            .Append("            global::System.Span<byte> buf = stackalloc byte[32];\n")
            .Append("            global::System.Buffers.Text.Utf8Formatter.TryFormat(value, buf, out int written);\n")
            .Append("            return ParseConstant(buf.Slice(0, written));\n        }\n\n")
            .Append("        private static ").Append(Json).Append("JsonElement ParseConstant(global::System.ReadOnlySpan<byte> utf8)\n        {\n")
            .Append("            var reader = new ").Append(Json).Append("Utf8JsonReader(utf8);\n")
            .Append("            return ").Append(Json).Append("JsonElement.ParseValue(ref reader);\n        }\n");
    }

    private readonly record struct BindingCall(string? Callee, bool Accessor, string? Refusal);
}
