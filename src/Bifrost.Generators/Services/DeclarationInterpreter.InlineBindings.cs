// =============================================================================
// <copyright file="DeclarationInterpreter.InlineBindings.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Shared;
using Bifrost.Generators.Diagnostics;
using Bifrost.Generators.ServiceModel;
using Bifrost.Generators.ServiceModel.Compilation;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private string OccurrenceKey(IInvocationOperation call) =>
        call.TargetMethod.Name == "Dispatch" && ServiceArgByName(call, "key") is null
            ? Reference(this.RequiredServiceArg(call, "job"), this.routeJobs).Key.Name
            : this.Value<string>(this.RequiredServiceArg(call, "key"));

    private void CheckDispatchOccurrence(ServiceFlowContext ctx, IInvocationOperation call, string job)
    {
        var inferred = ServiceArgByName(call, "key") is null;
        if (ctx.DispatchKeys.TryGetValue(job, out var earlierInferred) && (inferred || earlierInferred))
        {
            var location = this.RequiredServiceArg(call, "job").Syntax.GetLocation();
            throw new DeclarationException(new("BF115", "dispatch",
                $"Job '{job}' occurs more than once. Supply a distinct explicit key for each Dispatch.") { Source = Source(location) }, location);
        }

        ctx.DispatchKeys[job] = inferred;
    }

    private BindingReference FlowBinding(ServiceFlowContext ctx, string key, string role, IOperation argument,
        string output, params string[] inputs)
    {
        var target = argument is IDelegateCreationOperation creation ? creation.Target : argument;
        if (target is not IAnonymousFunctionOperation lambda)
        {
            return this.RouteFunction(argument, output, inputs);
        }

        var expression = CheckedInlineExpression.Lower(this, lambda);
        var binding = lambda.Symbol.GetAttributes().FirstOrDefault(a =>
            a.AttributeClass is { } type && this.IsType(type, Routes + "BindingAttribute"));
        var workflow = ctx.Flow.Key;
        var identity = FormattableString.Invariant($"wf:{workflow.Name.Length}:{workflow.Name}:{workflow.Version}:{key.Length}:{key}:{role}");
        var explicitId = RoslynSymbols.TryGetConstructorArg(binding, 0, out var idArg)
            ? idArg.Value as string
            : null;
        var id = explicitId ??
            (identity.Length <= 128 ? identity : "wf:" + PortablePlatform.Sha256Hex(Encoding.UTF8.GetBytes(identity)));
        return ServiceBuilder.DeclareBinding(this.RegisterBinding(id, expression, ServiceRole.Coordinator, lambda), output, inputs);
    }

    /// <summary>
    /// Reads the explicit <c>Portable</c> preference on <c>[Service(...)]</c>: <c>true</c> for strict opt-in,
    /// <c>false</c> for explicit opt-out, or <c>null</c> when omitted so eligible catalogs lower by default.
    /// </summary>
    internal bool? GetPortablePreference(INamedTypeSymbol catalog)
    {
        foreach (var attribute in catalog.GetAttributes())
        {
            if (attribute.AttributeClass is not { } type || !this.IsType(type, "Bifrost.Services.ServiceAttribute"))
            {
                continue;
            }

            foreach (var pair in attribute.NamedArguments)
            {
                if (pair.Key == "Portable" && pair.Value.Value is bool explicitValue)
                {
                    return explicitValue;
                }
            }
        }

        return null;
    }

    /// <summary>Tells whether a catalog explicitly requires portable lowering with <c>[Service(..., Portable = true)]</c>.</summary>
    internal bool IsPortable(INamedTypeSymbol catalog) => this.GetPortablePreference(catalog) == true;

    /// <summary>
    /// Lowers every function position of a portable catalog to a portable expression (DR-6). The catalog opts in as a
    /// whole, so each position must lower. A position that does not lower gives one diagnostic at the span of its first
    /// form that has no portable equivalent.
    /// </summary>
    /// <param name="service">The compiled service of the catalog.</param>
    /// <param name="diagnostics">Receives one diagnostic for each position that does not lower.</param>
    /// <param name="fallback">The location of the catalog, for a position without a source span.</param>
    /// <returns>The canonical text of the expression of each function, by binding identifier.</returns>
    internal ImmutableArray<(string Id, string Expression)> LowerPortable(CompiledService service, List<Diagnostic> diagnostics, Location fallback)
    {
        var lowered = ImmutableArray.CreateBuilder<(string Id, string Expression)>();
        var positions = PortablePositions(service.Graph, out var conflictingIds);
        foreach (var position in positions.OrderBy(static p => p.Key, StringComparer.Ordinal))
        {
            var (workflow, inputs, childState) = position.Value;
            var matches = this.bindings.Where(pair => pair.Key.Id == position.Key).Select(static pair => pair.Value).ToArray();
            var implementation = matches.FirstOrDefault();
            bool crossRoleMismatch = matches.Length > 1 && matches.Skip(1).Any(other => !matches[0].SameSource(other));
            this.RouteGuards.TryGetValue(position.Key, out var route);
            try
            {
                this.ThrowIfConflictingPortableId(position.Key, conflictingIds, crossRoleMismatch, fallback);
                var expression = implementation switch
                {
                    CheckedInlineExpression inline => inline,
                    BindingImplementation.Named named => this.LowerNamedBinding(named.Method, route is not null),
                    _ => throw new CheckedInlineExpression.PortableRefusal("a function that this compilation does not implement", fallback, false),
                };
                lowered.Add((position.Key, expression.ToPortable(inputs, childState, route?.ConstantValue)));
            }
            catch (CheckedInlineExpression.PortableRefusal refusal)
            {
                var location = refusal.Location ?? fallback;
                var span = location.GetLineSpan();
                var where = FormattableString.Invariant(
                    $"{System.IO.Path.GetFileName(span.Path)}({span.StartLinePosition.Line + 1},{span.StartLinePosition.Character + 1})");
                diagnostics.Add(refusal.Unchecked
                    ? Diagnostic.Create(WorkflowDiagnostics.PortableArithmeticNotChecked, location, position.Key, workflow, where)
                    : Diagnostic.Create(WorkflowDiagnostics.BindingNotPortable, location, position.Key, workflow, refusal.Construct, where));
            }
        }

        return lowered.ToImmutable();
    }

    private void ThrowIfConflictingPortableId(
        string bindingId,
        HashSet<string> conflictingIds,
        bool crossRoleMismatch,
        Location fallback)
    {
        if (!conflictingIds.Contains(bindingId) && !crossRoleMismatch)
        {
            return;
        }

        var conflictLocation = this.locations
            .Where(pair => pair.Key.EndsWith("/" + bindingId, StringComparison.Ordinal))
            .Select(static pair => pair.Value)
            .FirstOrDefault() ?? fallback;
        throw new CheckedInlineExpression.PortableRefusal(
            "a binding identifier shared across positions with different portable inputs", conflictLocation, false);
    }

    /// <summary>
    /// Writes the format 4 document of a portable catalog. Each pinned schema takes its shape from the type that the
    /// catalog binds to the schema identifier. A schema whose type has no portable shape, or whose identifier is bound
    /// to two types, gives one diagnostic and no document.
    /// </summary>
    /// <param name="service">The compiled service of the catalog.</param>
    /// <param name="expressions">The canonical expression of each function, by binding identifier.</param>
    /// <param name="diagnostics">Receives one diagnostic for each schema that has no shape.</param>
    /// <param name="fallback">The location of the catalog, for a schema without a source span.</param>
    /// <returns>The RFC 8785 canonical text of the document, or null when a schema has no shape.</returns>
    internal string? WritePortableDocument(
        CompiledService service, ImmutableArray<(string Id, string Expression)> expressions, List<Diagnostic> diagnostics, Location fallback)
    {
        var graph = service.Graph;
        if (this.InstallationOffsets.Count > 0)
        {
            var at = fallback.GetLineSpan();
            var where = FormattableString.Invariant($"{System.IO.Path.GetFileName(at.Path)}({at.StartLinePosition.Line + 1},{at.StartLinePosition.Character + 1})");
            diagnostics.Add(Diagnostic.Create(
                WorkflowDiagnostics.BindingNotPortable, fallback, graph.ServiceKey, graph.ServiceKey,
                "a schedule that starts a time after the installation, which has no instant until a host installs it", where));
            return null;
        }

        var types = new Dictionary<string, ITypeSymbol>(StringComparer.Ordinal);
        var conflicts = new HashSet<string>(StringComparer.Ordinal);
        this.CollectPortableSchemaTypes(graph, types, conflicts);
        if (!this.TryBuildPortableSchemaShapes(graph, types, conflicts, diagnostics, fallback, out var shapes))
        {
            return null;
        }

        try
        {
            return PortableServiceWriter.Write(graph, expressions.ToDictionary(static e => e.Id, static e => e.Expression, StringComparer.Ordinal), shapes);
        }
        catch (InvalidOperationException error)
        {
            var span = fallback.GetLineSpan();
            var where = FormattableString.Invariant(
                $"{System.IO.Path.GetFileName(span.Path)}({span.StartLinePosition.Line + 1},{span.StartLinePosition.Character + 1})");
            diagnostics.Add(Diagnostic.Create(
                WorkflowDiagnostics.BindingNotPortable, fallback, graph.ServiceKey, graph.ServiceKey, error.Message, where));
            return null;
        }
    }

    private static void BindPortableSchemaType(
        Dictionary<string, ITypeSymbol> types,
        HashSet<string> conflicts,
        string schema,
        ITypeSymbol? type)
    {
        if (type is null || schema.StartsWith("bifrost.", StringComparison.Ordinal) ||
            schema.StartsWith("child-selection.v1.", StringComparison.Ordinal) || schema.StartsWith("child-completion.v1.", StringComparison.Ordinal))
        {
            return;
        }

        if (!types.TryGetValue(schema, out var known))
        {
            types[schema] = type;
        }
        else if (!SymbolEqualityComparer.Default.Equals(known, type))
        {
            conflicts.Add(schema);
        }
    }

    private void CollectPortableSchemaTypes(
        ServiceDefinition graph,
        Dictionary<string, ITypeSymbol> types,
        HashSet<string> conflicts)
    {
        foreach (var function in PortableBindings(graph))
        {
            var implementation = this.bindings.Where(pair => pair.Key.Id == function.Id).Select(static pair => pair.Value).FirstOrDefault();
            if (implementation is null || implementation.ParameterTypes.Length != function.InputSchemas.Length)
            {
                continue;
            }

            for (var index = 0; index < function.InputSchemas.Length; index++)
            {
                BindPortableSchemaType(types, conflicts, function.InputSchemas[index], implementation.ParameterTypes[index]);
            }

            BindPortableSchemaType(types, conflicts, function.OutputSchema, implementation.ReturnType);
        }

        foreach (var job in graph.Jobs)
        {
            if (!this.HandleTypes.TryGetValue(("Job", job.Key), out var arguments) || arguments.Length != 2)
            {
                continue;
            }

            BindPortableSchemaType(types, conflicts, job.InputSchema, arguments[0]);
            BindPortableSchemaType(types, conflicts, job.ResultSchema, arguments[1]);
        }

        foreach (var workflow in graph.Workflows)
        {
            if (this.HandleTypes.TryGetValue(("Workflow", workflow.Key), out var arguments) && arguments.Length == 1)
            {
                BindPortableSchemaType(types, conflicts, workflow.StateSchema, arguments[0]);
            }

            this.CollectWorkflowSignalSchemas(workflow, types, conflicts);
        }
    }

    private void CollectWorkflowSignalSchemas(
        WorkflowDefinition workflow,
        Dictionary<string, ITypeSymbol> types,
        HashSet<string> conflicts)
    {
        foreach (var node in workflow.Nodes)
        {
            if (node.Signal is not { } signal)
            {
                continue;
            }

            var declared = this.ContractTypes.FirstOrDefault(pair => pair.Key.Kind == "DeclaredSignal" && pair.Key.Key.Name == signal.SignalName);
            if (declared.Value.Length == 1)
            {
                BindPortableSchemaType(types, conflicts, signal.PayloadSchema, declared.Value[0]);
            }
        }
    }

    private bool TryBuildPortableSchemaShapes(
        ServiceDefinition graph,
        Dictionary<string, ITypeSymbol> types,
        HashSet<string> conflicts,
        List<Diagnostic> diagnostics,
        Location fallback,
        out Dictionary<string, string> shapes)
    {
        var walker = new SerializedContractWalker(this.compilation);
        shapes = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var schema in PortableServiceWriter.RequiredSchemas(graph))
        {
            var refusal = ResolveInitialSchemaRefusal(schema, types, conflicts);
            var shape = refusal is null ? walker.Shape(types[schema], out refusal) : null;
            if (shape is null)
            {
                var location = ResolvePortableSchemaLocation(schema, types, fallback);
                var span = location.GetLineSpan();
                var where = FormattableString.Invariant(
                    $"{System.IO.Path.GetFileName(span.Path)}({span.StartLinePosition.Line + 1},{span.StartLinePosition.Character + 1})");
                diagnostics.Add(Diagnostic.Create(
                    WorkflowDiagnostics.BindingNotPortable, location, schema, graph.ServiceKey, "a schema type with no portable shape (" + refusal + ")", where));
                return false;
            }

            shapes[schema] = shape;
        }

        return true;
    }

    private static string? ResolveInitialSchemaRefusal(
        string schema,
        Dictionary<string, ITypeSymbol> types,
        HashSet<string> conflicts)
    {
        if (conflicts.Contains(schema))
        {
            return "two different types for one schema identifier";
        }

        return types.ContainsKey(schema) ? null : "no type that this compilation knows";
    }

    private static Location ResolvePortableSchemaLocation(
        string schema,
        Dictionary<string, ITypeSymbol> types,
        Location fallback)
    {
        if (!types.TryGetValue(schema, out var named))
        {
            return fallback;
        }

        var sourceLoc = RoslynSymbols.SourceLocationOrNone(named);
        return sourceLoc != Location.None ? sourceLoc : fallback;
    }

    /// <summary>Lists every function position of a graph.</summary>
    private static IEnumerable<BindingReference> PortableBindings(ServiceDefinition graph)
    {
        var all = new List<BindingReference?>();
        foreach (var pool in graph.Pools)
        {
            all.Add(pool.Tenant);
            all.Add(pool.FairnessKey);
        }

        all.AddRange(graph.Schedules.Select(static schedule => schedule.Input));
        foreach (var node in graph.Workflows.SelectMany(static workflow => workflow.Nodes))
        {
            all.Add(node.Function);
            all.AddRange(node.Edges.Select(static edge => edge.Function));
            all.AddRange([node.Dispatch?.Request, node.Dispatch?.Operation, node.Dispatch?.Deadline]);
            all.AddRange([node.Subworkflow?.Input, node.Subworkflow?.Completion, node.Emit?.Projection]);
            all.AddRange([node.Compensation?.Function, node.Compensation?.Dispatch?.Request, node.Compensation?.Dispatch?.Operation]);
            all.AddRange([node.Compensation?.Dispatch?.Deadline, node.Compensation?.Dispatch?.OnSuccess]);
        }

        return all.OfType<BindingReference>();
    }

    /// <summary>Lowers the expression body of a named binding. A block body or a form that no binding allows has no portable form.</summary>
    private CheckedInlineExpression LowerNamedBinding(IMethodSymbol method, bool selector)
    {
        var location = method.Locations.FirstOrDefault();
        if (method.IsAsync || method.IsGenericMethod ||
            method.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax(this.cancellationToken) is not MethodDeclarationSyntax { ExpressionBody: not null } declaration ||
            this.Operation(declaration) is not IMethodBodyOperation { ExpressionBody: { } body })
        {
            throw new CheckedInlineExpression.PortableRefusal("a named method without an expression body", location, false);
        }

        try
        {
            return CheckedInlineExpression.LowerNamed(this, method, body, selector);
        }
        catch (DeclarationException error)
        {
            throw new CheckedInlineExpression.PortableRefusal("C# that no binding allows", error.Location ?? location, false);
        }
    }

    /// <summary>
    /// Gives the named inputs of each function position of a graph, by binding identifier (DR-3). The rule is the one
    /// that the evaluator applies when it compiles a format 4 program, so a lowered expression reads the same inputs.
    /// </summary>
    private static Dictionary<string, (string Workflow, ImmutableArray<string> Inputs, bool ChildState)> PortablePositions(
        ServiceDefinition graph,
        out HashSet<string> conflicts)
    {
        var positions = new Dictionary<string, (string Workflow, ImmutableArray<string> Inputs, bool ChildState)>(StringComparer.Ordinal);
        var conflicting = new HashSet<string>(StringComparer.Ordinal);

        foreach (var pool in graph.Pools)
        {
            AddPortablePosition(positions, conflicting, pool.Tenant, graph.ServiceKey, false, "input");
            AddPortablePosition(positions, conflicting, pool.FairnessKey, graph.ServiceKey, false, "input");
        }

        foreach (var schedule in graph.Schedules)
        {
            AddPortablePosition(positions, conflicting, schedule.Input, graph.ServiceKey, false, "occurrence");
        }

        foreach (var workflow in graph.Workflows)
        {
            var name = workflow.Key.Name;
            foreach (var node in workflow.Nodes)
            {
                AddWorkflowNodePositions(positions, conflicting, name, node);
            }
        }

        conflicts = conflicting;
        return positions;
    }

    private static void AddPortablePosition(
        Dictionary<string, (string Workflow, ImmutableArray<string> Inputs, bool ChildState)> positions,
        HashSet<string> conflicting,
        BindingReference? function,
        string workflow,
        bool childState,
        params string[] inputs)
    {
        if (function is null)
        {
            return;
        }

        if (positions.TryGetValue(function.Id, out var existing))
        {
            if (existing.ChildState != childState || !existing.Inputs.AsSpan().SequenceEqual(inputs))
            {
                conflicting.Add(function.Id);
            }

            return;
        }

        positions[function.Id] = (workflow, [.. inputs], childState);
    }

    private static void AddWorkflowNodePositions(
        Dictionary<string, (string Workflow, ImmutableArray<string> Inputs, bool ChildState)> positions,
        HashSet<string> conflicting,
        string name,
        NodeDefinition node)
    {
        if (node.Kind == NodeKind.Join)
        {
            AddPortablePosition(positions, conflicting, node.Function, name, false, "state", "arms");
        }
        else
        {
            AddPortablePosition(positions, conflicting, node.Function, name, false, "state");
        }

        foreach (var edge in node.Edges)
        {
            var second = edge.Kind switch
            {
                EdgeKind.Success => "result",
                EdgeKind.Failure => "failure",
                EdgeKind.Cancelled => "cancellation",
                EdgeKind.Superseded => "supersession",
                EdgeKind.ReviewRequired => "review",
                EdgeKind.Signaled => "payload",
                _ => null,
            };
            AddPortablePosition(positions, conflicting, edge.Function, name, false, second is null ? ["state"] : ["state", second]);
        }

        if (node.Dispatch is { } dispatch)
        {
            AddPortablePosition(positions, conflicting, dispatch.Request, name, false, "state");
            AddPortablePosition(positions, conflicting, dispatch.Operation, name, false, "state");
            AddPortablePosition(positions, conflicting, dispatch.Deadline, name, false, "state");
        }

        if (node.Subworkflow is { } call)
        {
            AddPortablePosition(positions, conflicting, call.Input, name, false, "state");
            AddPortablePosition(positions, conflicting, call.Completion, name, call.MaxOutstanding is null, "state", "child");
        }

        if (node.Compensation is { } compensation)
        {
            AddCompensationPositions(positions, conflicting, name, compensation);
        }

        AddPortablePosition(positions, conflicting, node.Emit?.Projection, name, false, "state", "receipt");
    }

    private static void AddCompensationPositions(
        Dictionary<string, (string Workflow, ImmutableArray<string> Inputs, bool ChildState)> positions,
        HashSet<string> conflicting,
        string name,
        CompensationDefinition compensation)
    {
        AddPortablePosition(positions, conflicting, compensation.Function, name, false, "state", "compensation");
        if (compensation.Dispatch is not { } undo)
        {
            return;
        }

        AddPortablePosition(positions, conflicting, undo.Request, name, false, "state", "compensation");
        AddPortablePosition(positions, conflicting, undo.Operation, name, false, "state", "compensation");
        AddPortablePosition(positions, conflicting, undo.Deadline, name, false, "state", "compensation");
        AddPortablePosition(positions, conflicting, undo.OnSuccess, name, false, "state", "result");
    }

    private static DeclarationException UnsafeBinding(IOperation operation)
    {
        var location = operation.Syntax.GetLocation();
        return new(new("BF114", "binding",
            "Use a static expression lambda over recorded facts and immutable records. Move side effects or unverified calls to a job.")
            { Source = Source(location) }, location);
    }

    private static readonly string[] FrameworkValueRecords =
    [
        "Bifrost.Services.OperationKey",
        "Bifrost.Services.VersionedKey",
        "Bifrost.Services.DispatchFailure",
        "Bifrost.Services.DispatchCancellation",
        "Bifrost.Services.DispatchSupersession",
        "Bifrost.Services.DispatchReviewRequired",
        "Bifrost.Services.CompensationContext",
        "Bifrost.Services.JoinedWorkflowArm`1",
        "Bifrost.Services.CompletionReceipt",
        "Bifrost.Services.TerminalApproval",
        "Bifrost.Services.ScheduleOccurrence",
        "Bifrost.Services.DispatchOutcome`1+Succeeded",
        "Bifrost.Services.DispatchOutcome`1+Failed",
        "Bifrost.Services.DispatchOutcome`1+Cancelled",
        "Bifrost.Services.DispatchOutcome`1+Superseded",
        "Bifrost.Services.DispatchOutcome`1+ReviewRequired",
    ];

    private bool IsFrameworkValueRecord(INamedTypeSymbol type)
    {
        var definition = type.OriginalDefinition;
        foreach (var metadataName in FrameworkValueRecords)
        {
            if (this.IsType(definition, metadataName))
            {
                return true;
            }
        }

        return false;
    }

    private bool IsRecordProperty(IPropertySymbol property) =>
        !property.IsVirtual && !property.IsOverride && !property.IsIndexer && !property.IsPartialDefinition &&
        property.PartialDefinitionPart is null && !property.IsExtern && !property.IsAbstract &&
        property.ContainingType.IsRecord && property.GetMethod is { } getter &&
        this.compilation.IsSymbolAccessibleWithin(getter, this.compilation.Assembly) &&
        (this.IsFrameworkValueRecord(property.ContainingType) ||
            property.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax() switch
            {
                ParameterSyntax => true,
                PropertyDeclarationSyntax { AccessorList: { } list } => list.Accessors.All(a => a.Body is null && a.ExpressionBody is null),
                _ => false,
            });

    private bool IsDataRecord(INamedTypeSymbol type)
    {
        if (this.IsFrameworkValueRecord(type) && this.CanName(type))
        {
            return true;
        }

        if (type is not { IsRecord: true, IsSealed: true })
        {
            return false;
        }

        if (type.IsValueType)
        {
            return this.HasPureRecordDeclarations(type);
        }

        for (var current = type; current is not null && current.SpecialType != SpecialType.System_Object; current = current.BaseType)
        {
            if (!this.HasPureRecordDeclarations(current))
            {
                return false;
            }
        }

        return true;
    }

    private bool HasPureRecordDeclarations(INamedTypeSymbol type) =>
        type.IsRecord
        && this.compilation.IsSymbolAccessibleWithin(type, this.compilation.Assembly)
        && type.DeclaringSyntaxReferences.Length != 0
        && type.DeclaringSyntaxReferences.All(IsPureRecordDeclaration);

    private static bool IsPureRecordDeclaration(SyntaxReference reference) =>
        reference.GetSyntax() is RecordDeclarationSyntax declaration
        && declaration.Members.All(IsPureRecordMember);

    private static bool IsPureRecordMember(MemberDeclarationSyntax member) =>
        member is MethodDeclarationSyntax
        || (member is PropertyDeclarationSyntax { Initializer: null, AccessorList: { } list }
            && list.Accessors.All(static a => a.Body is null && a.ExpressionBody is null));
}
