// =============================================================================
// <copyright file="DeclarationInterpreter.Imperative.Parity.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Generators.ServiceModel;
using Bifrost.Generators.ServiceModel.Compilation;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private bool TryLowerPairedDispatchOutcome(
        StatementSyntax waitStatement,
        StatementSyntax branchStatement,
        string? continuation,
        ImperativeContext ictx,
        out string dispatchEntry)
    {
        dispatchEntry = string.Empty;
        if (waitStatement is not LocalDeclarationStatementSyntax { Declaration.Variables.Count: 1 } localDecl ||
            branchStatement is not SwitchStatementSyntax switchStmt)
        {
            return false;
        }

        var declarator = localDecl.Declaration.Variables[0];
        if (declarator.Initializer is not { Value: { } initExpr })
        {
            return false;
        }

        if (Unwrap(this.Operation(initExpr)) is not IAwaitOperation awaitOp ||
            Unwrap(awaitOp.Operation) is not IInvocationOperation call ||
            !this.IsWorkflowContextCall(call, ictx) ||
            call.TargetMethod.Name != "DispatchOutcomeAsync")
        {
            return false;
        }

        var localSymbol = this.compilation.GetSemanticModel(declarator.SyntaxTree)
            .GetDeclaredSymbol(declarator, this.cancellationToken) as ILocalSymbol;
        if (localSymbol is null ||
            Unwrap(this.Operation(switchStmt.Expression)) is not ILocalReferenceOperation switchLocal ||
            !AuthoringSymbols.Is(switchLocal.Local, localSymbol))
        {
            return false;
        }

        var ctx = ictx.Flow;
        var state = ctx.Flow.State.Id;
        var job = Reference(this.RequiredServiceArg(call, "job"), this.routeJobs);
        var keyArg = ServiceArgByName(call, "key");
        var key = keyArg is null ? job.Key.Name : this.Value<string>(keyArg);
        this.CheckImperativeDispatchOccurrence(ctx, call, job.Key.Name, keyArg is null);

        var nodeLocation = call.Syntax.GetLocation();
        this.RecordOccurrence(ctx, key, nodeLocation);
        this.locations[$"workflows/{ctx.Flow.Key.Name}:{ctx.Flow.Key.Version}/nodes/{key}"] = nodeLocation;
        this.RecordNodeLocation(ctx.Flow.Key, key, nodeLocation);

        var request = this.LowerImperativeExpressionBinding(
            ictx,
            key,
            "request",
            this.RequiredServiceArg(call, "input"),
            job.Input.Id,
            [(ictx.StateParameter.Name, ictx.StateParameter.Type)],
            [state]);

        BindingReference? operationKey = null;
        if (ServiceArgByName(call, "operationKey") is { } opKeyArg && !IsNullConstant(opKeyArg))
        {
            operationKey = this.LowerImperativeExpressionBinding(
                ictx,
                key,
                "operationKey",
                opKeyArg,
                PlatformSchemas.OperationKey,
                [(ictx.StateParameter.Name, ictx.StateParameter.Type)],
                [state]);
        }

        var deadline = this.LowerImperativeExpressionBinding(
            ictx,
            key,
            "deadline",
            this.RequiredServiceArg(call, "deadline"),
            PlatformSchemas.Instant,
            [(ictx.StateParameter.Name, ictx.StateParameter.Type)],
            [state]);

        var resultType = call.TargetMethod.TypeArguments[1];
        var explicitEdges = new List<EdgeDefinition>();
        var seenKinds = new HashSet<EdgeKind>();

        foreach (var section in switchStmt.Sections)
        {
            if (section.Labels.Count != 1)
            {
                throw ImperativeFlowError(section, "Use a single DispatchOutcome case per switch section.");
            }

            if (section.Labels[0] is DefaultSwitchLabelSyntax)
            {
                if (section.Statements.Count != 1 ||
                    section.Statements[0] is not ReturnStatementSyntax { Expression: { } expression } ||
                    Unwrap(this.Operation(expression)) is not IInvocationOperation fallback ||
                    !this.IsWorkflowContextCall(fallback, ictx) || fallback.TargetMethod.Name != "Unreachable" ||
                    switchStmt.Sections.Count != 6)
                {
                    throw ImperativeFlowError(section, "Write explicit outcome cases for default behavior.");
                }

                continue;
            }

            if (section.Labels[0] is not (CasePatternSwitchLabelSyntax { WhenClause: null } or CaseSwitchLabelSyntax))
            {
                throw ImperativeFlowError(section.Labels[0], "Match a DispatchOutcome case type without a when guard.");
            }

            var (edgeKind, defaultLabel, roleName, payloadSchema, payloadType, patternLocal) =
                this.ResolveDispatchOutcomePattern(section.Labels[0], resultType, job.Result.Id);

            if (!seenKinds.Add(edgeKind))
            {
                throw ImperativeFlowError(section.Labels[0], $"Duplicate DispatchOutcome case '{edgeKind}'.");
            }

            var armStatements = section.Statements.ToList();
            if (armStatements.Count > 0 && armStatements[armStatements.Count - 1] is BreakStatementSyntax)
            {
                armStatements.RemoveAt(armStatements.Count - 1);
            }

            BindingReference? edgeReducer = null;
            if (armStatements.Count > 0 &&
                armStatements[0] is ExpressionStatementSyntax firstExpr &&
                Unwrap(this.Operation(firstExpr.Expression)) is ISimpleAssignmentOperation assign &&
                assign.Target is IParameterReferenceOperation targetParam &&
                AuthoringSymbols.Is(targetParam.Parameter, ictx.StateParameter) &&
                !this.IsImperativeTransition(assign.Value, ictx))
            {
                edgeReducer = this.LowerImperativeDispatchOutcomeReducer(
                    ictx, key, roleName, assign.Value, state, payloadSchema, payloadType, patternLocal, edgeKind == EdgeKind.Success);
                armStatements.RemoveAt(0);
            }

            var target = this.LowerDispatchOutcomeArmTarget(
                ictx,
                key,
                roleName,
                state,
                payloadSchema,
                payloadType,
                patternLocal,
                edgeKind,
                armStatements,
                continuation,
                ref edgeReducer);

            if (edgeKind == EdgeKind.Success && edgeReducer is null)
            {
                edgeReducer = this.RegisterIdentityReducer(ictx, key, "onSuccess", state, job.Result.Id, call);
            }

            explicitEdges.Add(new(edgeKind, defaultLabel, target, edgeReducer));
        }

        if (!seenKinds.Contains(EdgeKind.Success))
        {
            explicitEdges.Insert(0, new(
                EdgeKind.Success,
                "success",
                continuation,
                this.RegisterIdentityReducer(ictx, key, "onSuccess", state, job.Result.Id, call)));
        }

        var dispatch = new DispatchDefinition(job.Key, request, operationKey, deadline);
        var allEdges = DispatchOutcomeDefaults.Fill(explicitEdges).ToImmutableArray();
        var node = new NodeDefinition(key, NodeKind.Dispatch, allEdges, Dispatch: dispatch);
        ctx.Nodes.Add(this.ApplyDispatchRetry(this.ApplyServicePolicies(node, call, ctx.Flow.Key, ctx.WorkflowType, state), call, job));
        dispatchEntry = key;
        return true;
    }

    private string? LowerDispatchOutcomeArmTarget(
        ImperativeContext ictx,
        string key,
        string roleName,
        string state,
        string payloadSchema,
        ITypeSymbol payloadType,
        ILocalSymbol? patternLocal,
        EdgeKind edgeKind,
        List<StatementSyntax> armStatements,
        string? continuation,
        ref BindingReference? edgeReducer)
    {
        if (armStatements.Count == 0)
        {
            return continuation;
        }

        if (armStatements.Count == 1 &&
            armStatements[0] is ReturnStatementSyntax { Expression: { } retExpr } &&
            Unwrap(this.Operation(retExpr)) is IInvocationOperation retCall &&
            this.IsWorkflowContextCall(retCall, ictx) &&
            retCall.TargetMethod.Name is "Finish" or "Emit")
        {
            var target = this.LowerImperativeTerminalCall(retCall, ictx, out var retStateArg);
            if (edgeReducer is not null && retStateArg is not null)
            {
                return this.LowerTerminalState(ictx, target, retStateArg);
            }

            if (retStateArg is not null && !this.IsUnmodifiedStateParameter(retStateArg, ictx))
            {
                edgeReducer = this.LowerImperativeDispatchOutcomeReducer(
                    ictx, key, roleName, retStateArg, state, payloadSchema, payloadType, patternLocal, edgeKind == EdgeKind.Success);
            }

            return target;
        }

        return this.LowerImperativeStatements(armStatements, continuation, ictx);
    }

    private (EdgeKind Kind, string Label, string Role, string PayloadSchema, ITypeSymbol PayloadType, ILocalSymbol? PatternLocal)
        ResolveDispatchOutcomePattern(SwitchLabelSyntax label, ITypeSymbol resultType, string resultSchema)
    {
        var model = this.compilation.GetSemanticModel(label.SyntaxTree);
        var matchedType = this.ResolveSwitchLabelPatternType(label, model, out var patternLocal);

        if (matchedType is not INamedTypeSymbol named ||
            named.ContainingType is null ||
            !this.HasServiceType(named.ContainingType, "DispatchOutcome`1"))
        {
            throw ImperativeFlowError(label, "Match a DispatchOutcome<TResult> case (Succeeded, Failed, Cancelled, Superseded, or ReviewRequired).");
        }

        ITypeSymbol RequireMetadataType(string metadataName) =>
            this.compilation.GetTypeByMetadataName(metadataName)
                ?? throw ImperativeFlowError(label, $"Required type '{metadataName}' is not available in this compilation.");

        return named.Name switch
        {
            "Succeeded" => (EdgeKind.Success, "success", "onSuccess", resultSchema, resultType, patternLocal),
            "Failed" => (EdgeKind.Failure, "failure", "onFailure", PlatformSchemas.Failure,
                RequireMetadataType("Bifrost.Services.DispatchFailure"), patternLocal),
            "Cancelled" => (EdgeKind.Cancelled, "cancelled", "onCancelled", PlatformSchemas.Cancellation,
                RequireMetadataType("Bifrost.Services.DispatchCancellation"), patternLocal),
            "Superseded" => (EdgeKind.Superseded, "superseded", "onSuperseded", PlatformSchemas.Supersession,
                RequireMetadataType("Bifrost.Services.DispatchSupersession"), patternLocal),
            "ReviewRequired" => (EdgeKind.ReviewRequired, "review-required", "onReviewRequired", PlatformSchemas.ReviewRequired,
                RequireMetadataType("Bifrost.Services.DispatchReviewRequired"), patternLocal),
            _ => throw ImperativeFlowError(label, $"Unknown DispatchOutcome case '{named.Name}'."),
        };
    }

    private ITypeSymbol? ResolveSwitchLabelPatternType(
        SwitchLabelSyntax label,
        SemanticModel model,
        out ILocalSymbol? patternLocal)
    {
        patternLocal = null;
        if (label is CasePatternSwitchLabelSyntax { Pattern: DeclarationPatternSyntax declPattern })
        {
            if (declPattern.Designation is SingleVariableDesignationSyntax single)
            {
                patternLocal = model.GetDeclaredSymbol(single, this.cancellationToken) as ILocalSymbol;
            }

            return model.GetTypeInfo(declPattern.Type, this.cancellationToken).Type;
        }

        if (label is CasePatternSwitchLabelSyntax { Pattern: TypePatternSyntax typePattern })
        {
            return model.GetTypeInfo(typePattern.Type, this.cancellationToken).Type;
        }

        if (label is CaseSwitchLabelSyntax caseLabel)
        {
            return model.GetTypeInfo(caseLabel.Value, this.cancellationToken).Type;
        }

        return null;
    }

    private BindingReference LowerImperativeDispatchOutcomeReducer(
        ImperativeContext ictx,
        string nodeKey,
        string role,
        IOperation expression,
        string stateSchema,
        string payloadSchema,
        ITypeSymbol payloadType,
        ILocalSymbol? patternLocal,
        bool isSucceeded)
    {
        var unwrapped = Unwrap(expression);
        var lowered = CheckedInlineExpression.LowerImperative(
            this,
            ictx.Body,
            unwrapped,
            [(ictx.StateParameter.Name, ictx.StateParameter.Type), (ictx.ReducerParameter("outcome"), payloadType)],
            unwrapped.Type ?? throw ImperativeUnsupported(unwrapped.Syntax),
            op =>
            {
                if (patternLocal is not null)
                {
                    if (op is IPropertyReferenceOperation { Instance: ILocalReferenceOperation localRef } prop &&
                        AuthoringSymbols.Is(localRef.Local, patternLocal) &&
                        ((isSucceeded && prop.Property.Name is "Result" or "Value") ||
                         (!isSucceeded && prop.Property.Name is "Failure" or "Cancellation" or "Supersession" or "Review")))
                    {
                        return new CheckedInlineExpression.Node(
                            OperationKind.ParameterReference,
                            payloadType,
                            [],
                            Symbol: patternLocal,
                            Constant: ictx.ReducerParameter("outcome"));
                    }
                }

                return this.SubstituteImperativeOperation(op, ictx, signalLocal: null);
            });

        var id = SynthesizeInlineBindingId(ictx.Flow.Flow.Key, nodeKey, role);
        return ServiceBuilder.DeclareBinding(
            this.RegisterBinding(id, lowered, ServiceRole.Coordinator, unwrapped),
            stateSchema,
            stateSchema,
            payloadSchema);
    }

    private void BindCrossWaitLocalSlots(BlockSyntax block, ImperativeContext ictx)
    {
        var liveAcrossAwait = new HashSet<ILocalSymbol>(SymbolEqualityComparer.Default);
        foreach (var entry in ictx.LiveAtSuspensions.Values)
        {
            foreach (var local in entry)
            {
                liveAcrossAwait.Add(local);
            }
        }

        if (liveAcrossAwait.Count == 0)
        {
            return;
        }

        var stateType = ictx.StateParameter.Type as INamedTypeSymbol;
        foreach (var localDecl in block.DescendantNodes().OfType<LocalDeclarationStatementSyntax>())
        {
            if (localDecl.Declaration.Variables.Count != 1 ||
                localDecl.Declaration.Variables[0].Initializer is not { Value: { } initExpr })
            {
                continue;
            }

            var declarator = localDecl.Declaration.Variables[0];
            var local = this.compilation.GetSemanticModel(declarator.SyntaxTree)
                .GetDeclaredSymbol(declarator, this.cancellationToken) as ILocalSymbol;
            if (local is null || !liveAcrossAwait.Contains(local))
            {
                continue;
            }

            if (Unwrap(this.Operation(initExpr)) is not IAwaitOperation awaitOp ||
                Unwrap(awaitOp.Operation) is not IInvocationOperation call ||
                !this.IsWorkflowContextCall(call, ictx))
            {
                continue;
            }

            if (call.TargetMethod.Name is "WaitForSignalAsync" or "DispatchOutcomeAsync")
            {
                continue;
            }

            var slot = this.ResolvePersistedStateSlot(call, stateType, local);
            if (slot is null)
            {
                throw ImperativeError(
                    "BF123",
                    "state-slot",
                    declarator.Identifier.GetLocation(),
                    $"Local '{local.Name}' crosses a durable wait without a persisted slot on '{ictx.StateParameter.Type.Name}'. Store it on a nullable property of the state record in onSuccess.");
            }

            var body = this.Operation(block);
            var lastRead = body.Descendants().OfType<ILocalReferenceOperation>()
                .Where(r => AuthoringSymbols.Is(r.Local, local))
                .Select(r => r.Syntax.SpanStart)
                .DefaultIfEmpty(0).Max();
            foreach (var operation in body.Descendants())
            {
                if (operation.Syntax.SpanStart < declarator.Span.End || operation.Syntax.Span.End > lastRead)
                {
                    continue;
                }

                if ((operation is ISimpleAssignmentOperation { Target: IPropertyReferenceOperation property } &&
                     AuthoringSymbols.Is(property.Property, slot) &&
                     operation.Syntax.FirstAncestorOrSelf<StatementSyntax>()?.Span.End <= lastRead) ||
                    (operation is IInvocationOperation step && this.IsWorkflowContextCall(step, ictx) &&
                     step.TargetMethod.Name == "Step" &&
                     !this.PreservesSlot(this.RequiredServiceArg(step, "nextState"), slot, ictx)))
                {
                    throw ImperativeError("BF123", "state-slot", operation.Syntax.GetLocation(),
                        $"Keep '{slot.Name}' unchanged until the last use of '{local.Name}'.");
                }
            }

            ictx.PersistedSlots[local] = slot;
        }
    }

    private bool PreservesSlot(IOperation value, IPropertySymbol slot, ImperativeContext ictx) =>
        this.IsUnmodifiedStateParameter(value, ictx) ||
        (Unwrap(value) is IWithOperation update && this.IsUnmodifiedStateParameter(update.Operand, ictx) &&
         !update.Initializer.Initializers.OfType<ISimpleAssignmentOperation>()
             .Any(a => a.Target is IPropertyReferenceOperation property && AuthoringSymbols.Is(property.Property, slot)));

    private IPropertySymbol? ResolvePersistedStateSlot(
        IInvocationOperation dispatchCall,
        INamedTypeSymbol? stateType,
        ILocalSymbol local)
    {
        if (stateType is null)
        {
            return null;
        }

        if (ServiceArgByName(dispatchCall, "onSuccess") is not { } onSuccessArg || IsNullConstant(onSuccessArg))
        {
            return null;
        }

        var target = Unwrap(onSuccessArg) is IDelegateCreationOperation dc ? dc.Target : Unwrap(onSuccessArg);
        IOperation? reducerBody = target switch
        {
            IAnonymousFunctionOperation lambda => lambda.Body,
            IMethodReferenceOperation methodRef when
                methodRef.Method.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax(this.cancellationToken) is MethodDeclarationSyntax mSyntax =>
                this.compilation.GetSemanticModel(mSyntax.SyntaxTree).GetOperation(mSyntax, this.cancellationToken),
            _ => null,
        };

        var result = target switch
        {
            IAnonymousFunctionOperation lambda => lambda.Symbol.Parameters.LastOrDefault(),
            IMethodReferenceOperation method => method.Method.Parameters.LastOrDefault(),
            _ => null,
        };

        if (result is null || reducerBody is null)
        {
            return null;
        }

        foreach (var assign in reducerBody.DescendantsAndSelf().OfType<ISimpleAssignmentOperation>())
        {
            if (assign.Target is IPropertyReferenceOperation { Property: { } prop } &&
                AuthoringSymbols.Is(prop.ContainingType, stateType) &&
                IsSlotTypeCompatible(prop.Type, local.Type) &&
                Unwrap(assign.Value) is IParameterReferenceOperation source &&
                AuthoringSymbols.Is(source.Parameter, result))
            {
                return prop;
            }
        }

        return null;
    }

    private static bool IsSlotTypeCompatible(ITypeSymbol propertyType, ITypeSymbol localType)
    {
        if (AuthoringSymbols.Is(propertyType, localType))
        {
            return true;
        }

        if (propertyType is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T } nullable &&
            AuthoringSymbols.Is(nullable.TypeArguments[0], localType))
        {
            return true;
        }

        return false;
    }

    private bool TryEvaluateConstantTimeSpan(IOperation operation, out TimeSpan value)
    {
        var unwrapped = Unwrap(operation);
        if (unwrapped.ConstantValue is { HasValue: true, Value: TimeSpan ts })
        {
            value = ts;
            return true;
        }

        if (unwrapped is IPropertyReferenceOperation { Property: { Name: "Zero", ContainingType: { } propType } } &&
            this.IsType(propType, "System.TimeSpan"))
        {
            value = TimeSpan.Zero;
            return true;
        }

        if (unwrapped is IInvocationOperation { TargetMethod: { IsStatic: true } method } call &&
            this.IsType(method.ContainingType, "System.TimeSpan") &&
            call.Arguments.Length == 1 &&
            call.Arguments[0].Value.ConstantValue is { HasValue: true, Value: { } raw })
        {
            var number = Convert.ToDouble(raw, System.Globalization.CultureInfo.InvariantCulture);
            switch (method.Name)
            {
                case "FromDays": value = TimeSpan.FromDays(number); return true;
                case "FromHours": value = TimeSpan.FromHours(number); return true;
                case "FromMinutes": value = TimeSpan.FromMinutes(number); return true;
                case "FromSeconds": value = TimeSpan.FromSeconds(number); return true;
                case "FromMilliseconds": value = TimeSpan.FromMilliseconds(number); return true;
                case "FromTicks": value = TimeSpan.FromTicks(Convert.ToInt64(raw, System.Globalization.CultureInfo.InvariantCulture)); return true;
            }
        }

        value = default;
        return false;
    }

    private (string? Label, IOperation Body) UnwrapParallelArm(IOperation armElement, ImperativeContext ictx)
    {
        var unwrapped = Unwrap(armElement);
        if (unwrapped is IInvocationOperation armCall &&
            this.IsWorkflowContextCall(armCall, ictx) &&
            armCall.TargetMethod.Name == "Arm")
        {
            var label = this.Value<string>(this.RequiredServiceArg(armCall, "label"));
            var body = this.RequiredServiceArg(armCall, "body");
            return (label, body);
        }

        if (unwrapped is IObjectCreationOperation created &&
            created.Type is INamedTypeSymbol createdType &&
            this.HasServiceType(createdType, "ParallelArm`1") &&
            created.Arguments.Length == 2)
        {
            var label = this.Value<string>(created.Arguments[0].Value);
            return (label, created.Arguments[1].Value);
        }

        return (null, armElement);
    }

    private string LowerImperativeScopeAsync(
        IInvocationOperation call,
        string? continuation,
        ImperativeContext ictx)
    {
        var rawScope = this.Value<string>(this.RequiredServiceArg(call, "scope"));
        var scopePrefix = ictx.ScopedKey(rawScope);
        var fragmentArg = this.RequiredServiceArg(call, "fragment");
        var target = Unwrap(fragmentArg) is IDelegateCreationOperation dc ? dc.Target : Unwrap(fragmentArg);

        IMethodSymbol bodySymbol;
        BlockSyntax bodyBlock;
        if (target is IAnonymousFunctionOperation lambda &&
            lambda.Syntax is LambdaExpressionSyntax { Block: { } lambdaBlock } &&
            lambda.Symbol.Parameters.Length == 2)
        {
            bodySymbol = lambda.Symbol;
            bodyBlock = lambdaBlock;
        }
        else if (target is IMethodReferenceOperation methodRef &&
            methodRef.Method is { IsStatic: true, Parameters.Length: 2 } method &&
            method.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax(this.cancellationToken) is MethodDeclarationSyntax { Body: { } methodBlock })
        {
            bodySymbol = method;
            bodyBlock = methodBlock;
        }
        else
        {
            throw Unsupported(fragmentArg, "Pass a static helper method or async block lambda `(w, s) => { ... return s; }` to ScopeAsync.");
        }

        var statements = bodyBlock.Statements.ToList();
        if (statements.Count > 0 &&
            statements[statements.Count - 1] is ReturnStatementSyntax { Expression: { } retExpr } &&
            Unwrap(this.Operation(retExpr)) is IParameterReferenceOperation retParam &&
            AuthoringSymbols.Is(retParam.Parameter, bodySymbol.Parameters[1]))
        {
            statements.RemoveAt(statements.Count - 1);
        }

        if (statements.Count == 0)
        {
            throw Unsupported(fragmentArg, "Declare at least one workflow operation inside ScopeAsync.");
        }

        var scopedCtx = new ImperativeContext(
            ictx.Flow,
            bodySymbol,
            bodySymbol.Parameters[0],
            bodySymbol.Parameters[1],
            ictx.LiveAtSuspensions,
            scopePrefix);
        return this.LowerImperativeStatements(statements, continuation, scopedCtx)
            ?? throw Unsupported(fragmentArg, "ScopeAsync fragment must produce an entry node.");
    }
}
