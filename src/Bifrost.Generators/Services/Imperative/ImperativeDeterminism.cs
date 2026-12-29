// =============================================================================
// <copyright file="ImperativeDeterminism.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private void ValidateImperativeDeterminism(
        IMethodSymbol body,
        BlockSyntax block,
        IMethodBodyOperation bodyOperation)
    {
        var contextType = body.Parameters[0].Type;
        var stateParameter = body.Parameters[1];

        IParameterSymbol? AssignmentState(IOperation assignment)
        {
            for (var parent = assignment.Parent; parent is not null; parent = parent.Parent)
            {
                if (parent is IAnonymousFunctionOperation lambda)
                {
                    return ResolveAssignmentLambdaState(lambda, contextType);
                }
            }

            return stateParameter;
        }

        foreach (var node in block.DescendantNodes())
        {
            this.cancellationToken.ThrowIfCancellationRequested();
            switch (node)
            {
                case TryStatementSyntax:
                case CatchClauseSyntax:
                case FinallyClauseSyntax:
                case ThrowStatementSyntax:
                case ThrowExpressionSyntax:
                    throw ImperativeControlFlowError(node, body, "Exception control flow is not supported in durable bodies. Return a typed outcome or dispatch work to a job.");

                case UsingStatementSyntax:
                case LockStatementSyntax:
                case UnsafeStatementSyntax:
                case FixedStatementSyntax:
                case GotoStatementSyntax:
                case YieldStatementSyntax:
                    throw ImperativeControlFlowError(node, body);

                case ForStatementSyntax:
                case ForEachStatementSyntax:
                case DoStatementSyntax:
                    throw ImperativeControlFlowError(node, body, "Unbounded loops are not supported in durable bodies. Use `while (workflow.ContinueLoop(key, maxIterations, condition))`.");

                case WhileStatementSyntax whileStmt:
                {
                    if (Unwrap(this.Operation(whileStmt.Condition)) is not IInvocationOperation loopCall ||
                        !AuthoringSymbols.Is(loopCall.TargetMethod.ContainingType, contextType) ||
                        loopCall.TargetMethod.Name != "ContinueLoop")
                    {
                        throw ImperativeControlFlowError(node, body, "Unbounded while loops are not supported in durable bodies. Use `while (workflow.ContinueLoop(key, maxIterations, condition))`.");
                    }

                    break;
                }

                case LocalDeclarationStatementSyntax local when local.UsingKeyword != default:
                    throw ImperativeControlFlowError(node, body);

                case LocalFunctionStatementSyntax:
                    throw ImperativeUnsupported(node, "Move helper logic into a static [Binding] method or an inline checked expression.");
            }
        }

        foreach (var operation in bodyOperation.DescendantsAndSelf())
        {
            this.cancellationToken.ThrowIfCancellationRequested();
            switch (operation)
            {
                case IAwaitOperation awaitOp:
                {
                    if (awaitOp.Operation is not IInvocationOperation call ||
                        call.Instance is not IParameterReferenceOperation param ||
                        !AuthoringSymbols.Is(param.Parameter.Type, contextType))
                    {
                        throw ImperativeDeterminismError(
                            awaitOp.Syntax,
                            body,
                            "Await only WorkflowContext<TState> operations; arbitrary Tasks are non-deterministic.");
                    }

                    break;
                }

                case IPropertyReferenceOperation prop:
                {
                    if (IsNonDeterministicMember(prop.Property.ContainingType, prop.Property.Name))
                    {
                        throw ImperativeDeterminismError(
                            prop.Syntax,
                            body,
                            $"Ambient property '{prop.Property.ContainingType.Name}.{prop.Property.Name}' is non-deterministic.");
                    }

                    break;
                }

                case IFieldReferenceOperation field:
                {
                    if (!field.Field.IsConst && !field.Field.IsReadOnly)
                    {
                        throw ImperativeDeterminismError(
                            field.Syntax,
                            body,
                            $"Mutable field '{field.Field.Name}' cannot be read or mutated inside a durable body.");
                    }

                    break;
                }

                case IInvocationOperation invocation:
                {
                    var target = invocation.TargetMethod;
                    var containing = target.ContainingType;
                    if (AuthoringSymbols.Is(containing, contextType))
                    {
                        break;
                    }

                    if (IsNonDeterministicType(containing))
                    {
                        throw ImperativeDeterminismError(
                            invocation.Syntax,
                            body,
                            $"Call to '{containing.Name}.{target.Name}' is non-deterministic.");
                    }

                    break;
                }

                case IObjectCreationOperation creation:
                {
                    if (creation.Type is INamedTypeSymbol created && IsNonDeterministicType(created))
                    {
                        throw ImperativeDeterminismError(
                            creation.Syntax,
                            body,
                            $"Constructing '{created.Name}' is non-deterministic.");
                    }

                    break;
                }

                case ISimpleAssignmentOperation assign when assign.Parent is not IObjectOrCollectionInitializerOperation:
                {
                    if (assign.Target is IParameterReferenceOperation targetParam &&
                        AuthoringSymbols.Is(targetParam.Parameter, AssignmentState(assign)))
                    {
                        break;
                    }

                    if (assign.Target is ILocalReferenceOperation)
                    {
                        break;
                    }

                    throw ImperativeDeterminismError(
                        assign.Syntax,
                        body,
                        "Do not mutate fields, properties, or captured state inside a durable body.");
                }
            }
        }
    }

    private static bool IsNonDeterministicMember(INamedTypeSymbol? type, string name)
    {
        if (type is null)
        {
            return false;
        }

        var full = type.ToDisplayString();
        return (full is "System.DateTime" or "System.DateTimeOffset" && name is "Now" or "UtcNow" or "Today")
            || (full == "System.Random" && name == "Shared")
            || (full == "System.Environment");
    }

    private static bool IsNonDeterministicType(INamedTypeSymbol? type)
    {
        if (type is null)
        {
            return false;
        }

        var ns = type.ContainingNamespace?.ToDisplayString() ?? string.Empty;
        if (ns.StartsWith("System.IO", StringComparison.Ordinal) ||
            ns.StartsWith("System.Net", StringComparison.Ordinal) ||
            ns.StartsWith("System.Threading", StringComparison.Ordinal))
        {
            return true;
        }

        var full = type.ToDisplayString();
        return full is "System.Random"
            or "System.Guid"
            or "System.Console"
            or "System.Environment"
            or "System.Diagnostics.Stopwatch"
            or "System.Diagnostics.Process"
            or "System.Security.Cryptography.RandomNumberGenerator";
    }

    private static IParameterSymbol? ResolveAssignmentLambdaState(
        IAnonymousFunctionOperation lambda,
        ITypeSymbol contextType)
    {
        if (lambda.Symbol.Parameters.Length != 2 ||
            !AuthoringSymbols.Is(lambda.Symbol.Parameters[0].Type, contextType))
        {
            return null;
        }

        for (var owner = lambda.Parent; owner is not null; owner = owner.Parent)
        {
            if (owner is IInvocationOperation call)
            {
                return AuthoringSymbols.Is(call.TargetMethod.ContainingType, contextType) &&
                    call.TargetMethod.Name is "ParallelAsync" or "Arm" or "ScopeAsync"
                    ? lambda.Symbol.Parameters[1]
                    : null;
            }
        }

        return null;
    }
}
