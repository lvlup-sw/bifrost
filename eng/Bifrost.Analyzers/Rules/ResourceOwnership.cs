// =============================================================================
// <copyright file="ResourceOwnership.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// Checks ownership at the acquisition, including the result of an await. Task implements IDisposable for its
/// optional wait handle. Awaiting a task never transfers ownership of the task itself. Its result is checked
/// independently, including after ConfigureAwait. A service resolved from a dependency injection container
/// remains owned by the container. An argument transfers ownership, including the receiver of an extension method.
/// The request of an HTTP send is the exception, because the client only borrows it. This is a known limit: a callee that
/// only borrows its argument hides a leak. A rule that treats arguments as borrowed by default was measured on 2026-12-28
/// and rejected. It gave 317 reports in 88 Ring 1 files and no confirmed product leak. Most reports were calls to the
/// canonical owners: ResourceAcquisition, ProcessLifetime.Own, and PgParamBuilder.Array over WrapBorrowed.
/// </summary>
internal sealed class ResourceOwnership
{
    private const string MustScopeAttribute = "Bifrost.Conventions.MustScopeResourceAttribute";
    private readonly BfiSymbolCache symbols;
    private readonly HashSet<string> required;
    private readonly INamedTypeSymbol? asyncDisposable;
    private readonly ConcurrentDictionary<ITypeSymbol, bool> scoped = new(SymbolEqualityComparer.Default);
    private readonly ConcurrentDictionary<IMethodSymbol, bool> borrowed = new(SymbolEqualityComparer.Default);
    private readonly RuleReporter reporter;
    private readonly string entryPoint;

    /// <summary>Initializes a new instance of the <see cref="ResourceOwnership"/> class.</summary>
    /// <param name="symbols">The type cache for this compilation.</param>
    /// <param name="required">Additional resources without a disposable interface.</param>
    /// <param name="reporter">The diagnostic reporter.</param>
    /// <param name="entryPoint">The suggested scope or transfer.</param>
    public ResourceOwnership(BfiSymbolCache symbols, HashSet<string> required, RuleReporter reporter, string entryPoint)
    {
        this.symbols = symbols;
        this.required = required;
        this.asyncDisposable = symbols.Type("System.IAsyncDisposable");
        this.reporter = reporter;
        this.entryPoint = entryPoint;
    }

    /// <summary>Checks one construction, factory call, or awaited result.</summary>
    /// <param name="context">The acquisition.</param>
    public void Check(OperationAnalysisContext context)
    {
        var operation = context.Operation;
        if (operation is IInvocationOperation { IsImplicit: false } invocation)
        {
            this.CheckOutResources(invocation, context);
        }

        if (operation.IsImplicit || operation.Type is not { } type || !this.NeedsScope(type)
            || this.Transferred(operation, context) || this.IsBorrowed(operation, context)
            || ResourceTransfer.TryProve(operation, context.ContainingSymbol, (node, local) => this.FindTransfer(node, local, 0, context)))
        {
            return;
        }

        this.Report(operation, type, context);
    }

    private void Report(IOperation operation, ITypeSymbol type, OperationAnalysisContext context)
    {
        this.reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.ReservationAndConnectionScope,
            operation.Syntax.GetLocation(),
            type.Name,
            context.ContainingSymbol?.Name ?? "caller",
            this.entryPoint);
    }

    /// <summary>
    /// A successful TryAcquire returns a boolean and transfers a separate lease. Check the declared
    /// output contract so a dictionary's out TValue remains a borrowed lookup even when a caller
    /// instantiates the dictionary with a scoped value.
    /// </summary>
    private void CheckOutResources(IInvocationOperation call, OperationAnalysisContext context)
    {
        foreach (var argument in call.Arguments)
        {
            if (argument.Parameter is not { RefKind: RefKind.Out } parameter || !this.NeedsScope(parameter.Type)
                || !this.IsOutAcquisition(call.TargetMethod, parameter) || this.OwnsOutput(argument, context))
            {
                continue;
            }

            this.Report(argument, parameter.Type, context);
        }
    }

    private bool IsOutAcquisition(IMethodSymbol method, IParameterSymbol parameter)
    {
        if (method.Name is "TryAcquire" or "TryEnter" or "TryRent" or "TryOpen")
        {
            return true;
        }

        var declared = method.OriginalDefinition.Parameters[parameter.Ordinal].Type;
        return (RoslynSymbols.UnwrapNullable(declared) ?? declared) is INamedTypeSymbol named
            && this.IsMarkedResource(named.OriginalDefinition);
    }

    private bool OwnsOutput(IArgumentOperation argument, OperationAnalysisContext context)
    {
        var output = argument.Value is IDeclarationExpressionOperation declaration ? declaration.Expression : argument.Value;
        var target = RoslynUnwrap.AllConversions(output);
        return target is ILocalReferenceOperation local
            ? this.OutLocalTransferred(argument, local.Local, context)
            : this.OwnedStorage(target);
    }

    private bool OutLocalTransferred(IArgumentOperation argument, ILocalSymbol local, OperationAnalysisContext context)
    {
        var root = (IOperation)argument;
        ILoopOperation? loop = null;
        while (root.Parent is { } parent && parent is not (IAnonymousFunctionOperation or ILocalFunctionOperation))
        {
            loop ??= parent as ILoopOperation;
            root = parent;
        }

        var ownership = this.FindTransfer(root, local, argument.Syntax.Span.End, context);
        if (ownership.HasValue)
        {
            return ownership.Value;
        }

        return loop?.Body is IBlockOperation { Operations.Length: > 1 } body
            && body.Operations[body.Operations.Length - 1] is IConditionalOperation { WhenFalse: null } guard
            && guard.Condition.Syntax.Span.Contains(argument.Syntax.Span)
            && BreaksLoop(guard.WhenTrue)
            && this.FindTransfer(body.Operations[0], local, 0, context) == true;
    }

    /// <summary>A loop may acquire its next lease in a final break guard and transfer it at the next iteration's start.</summary>
    private static bool BreaksLoop(IOperation branch) =>
        branch is IBranchOperation { BranchKind: BranchKind.Break }
        || (branch is IBlockOperation { Operations.Length: 1 } block
            && block.Operations[0] is IBranchOperation { BranchKind: BranchKind.Break });

    /// <summary>
    /// Follow the symbol within this callable, stopping at a transfer or an overwrite. A read of
    /// Lease.Granted, a discard, or disposal in an uncalled local function does not take ownership.
    /// </summary>
    private bool? FindTransfer(IOperation node, ILocalSymbol local, int after, OperationAnalysisContext context)
    {
        if (node.Syntax.Span.End <= after || node is IAnonymousFunctionOperation or ILocalFunctionOperation)
        {
            return null;
        }

        if (node is ILocalReferenceOperation read && SymbolEqualityComparer.Default.Equals(read.Local, local))
        {
            if (Replaces(read))
            {
                return false;
            }

            return this.Transferred(read, context) ? true : null;
        }

        if (node is IConditionalOperation branch && TryHeldBranch(branch, local, context.Operation, out var held))
        {
            return held is null ? null : this.FindTransfer(held, local, after, context);
        }

        if (node is ISimpleAssignmentOperation assignment && this.FindTransfer(assignment.Value, local, after, context) is { } handed)
        {
            return handed;
        }

        foreach (var child in node.ChildOperations)
        {
            if (this.FindTransfer(child, local, after, context) is { } owned)
            {
                return owned;
            }
        }

        return null;
    }

    /// <summary>A boolean acquisition gives the caller a resource only on its successful branch.</summary>
    private static bool TryHeldBranch(IConditionalOperation branch, ILocalSymbol local, IOperation acquisition, out IOperation? held)
    {
        var condition = branch.Condition;
        held = branch.WhenFalse;
        if (TestsForNull(condition, local))
        {
            return true;
        }

        if (acquisition is not IInvocationOperation { Type.SpecialType: SpecialType.System_Boolean })
        {
            return false;
        }

        if (condition is IUnaryOperation { OperatorKind: UnaryOperatorKind.Not, OperatorMethod: null } negated)
        {
            return negated.Operand == acquisition;
        }

        held = branch.WhenTrue;
        return condition == acquisition;
    }

    /// <summary>A branch taken only when the local is null holds no resource, so a write there replaces nothing.</summary>
    private static bool TestsForNull(IOperation condition, ILocalSymbol local) =>
        condition switch
        {
            IIsPatternOperation { Pattern: IConstantPatternOperation pattern } test => IsNull(pattern.Value) && Reads(test.Value, local),
            IBinaryOperation { OperatorKind: BinaryOperatorKind.Equals, OperatorMethod: null } test =>
                IsNull(test.RightOperand) && Reads(test.LeftOperand, local),
            _ => false,
        };

    private static bool IsNull(IOperation value) => value.ConstantValue is { HasValue: true, Value: null };

    private static bool Reads(IOperation value, ILocalSymbol local) =>
        RoslynUnwrap.ImplicitBuiltInConversions(value) is ILocalReferenceOperation read
        && SymbolEqualityComparer.Default.Equals(read.Local, local);

    /// <summary>A null-coalescing assignment writes only when the local holds no resource.</summary>
    private static bool Replaces(ILocalReferenceOperation local)
    {
        IOperation target = local;
        while (target.Parent is ITupleOperation tuple)
        {
            target = tuple;
        }

        return target.Parent switch
        {
            IArgumentOperation argument => argument.Parameter is { RefKind: RefKind.Out },
            ICoalesceAssignmentOperation => false,
            IAssignmentOperation write => write.Target == target,
            _ => false,
        };
    }

    private bool IsBorrowed(IOperation operation, OperationAnalysisContext context)
    {
        if (operation is IAwaitOperation awaited && awaited.Type?.Name == "IScheduler")
        {
            return IsHostedScheduler(awaited);
        }

        if (operation is not IInvocationOperation invocation)
        {
            return false;
        }

        return IsBorrowedService(invocation)
            || this.IsDictionaryRead(invocation.TargetMethod)
            || this.IsOptionsReceiver(invocation.TargetMethod, context)
            || ReturnsReceiver(invocation)
            || IsAtomicRead(invocation)
            || this.IsBorrowingHelper(invocation.TargetMethod.OriginalDefinition, context);
    }

    // Only the two-argument BCL lookup is a pure dictionary read. The fallback overload can return
    // a freshly acquired resource and an unrelated extension may create a value even on a missing key.
    private bool IsDictionaryRead(IMethodSymbol method)
    {
        if (method.Name != "GetValueOrDefault" || !method.IsExtensionMethod || method.Arity != 2
            || method.Parameters.Length != 2 || !method.DeclaringSyntaxReferences.IsEmpty
            || !SymbolEqualityComparer.Default.Equals(method.ContainingAssembly, this.symbols.Dictionary?.ContainingAssembly)
            || !BfiSymbolCache.IsOriginal(method.ContainingType, this.symbols.Type("System.Collections.Generic.CollectionExtensions")))
        {
            return false;
        }

        var signature = method.OriginalDefinition;
        return signature.Parameters[0].Type is INamedTypeSymbol { Arity: 2 } dictionary
            && BfiSymbolCache.IsOriginal(dictionary, this.symbols.Type("System.Collections.Generic.IReadOnlyDictionary`2"))
            && SymbolEqualityComparer.Default.Equals(dictionary.TypeArguments[0], signature.TypeParameters[0])
            && SymbolEqualityComparer.Default.Equals(dictionary.TypeArguments[1], signature.TypeParameters[1])
            && SymbolEqualityComparer.Default.Equals(signature.Parameters[1].Type, signature.TypeParameters[0])
            && SymbolEqualityComparer.Default.Equals(signature.ReturnType, signature.TypeParameters[1]);
    }

    // Quartz creates one scheduler per factory. The host shuts it down after all hosted jobs stop.
    private static bool IsHostedScheduler(IAwaitOperation awaited)
    {
        var source = RoslynUnwrap.BuiltInConversions(awaited.Operation);
        if (source is IInvocationOperation { TargetMethod.Name: "ConfigureAwait", Instance: { } task })
        {
            source = RoslynUnwrap.BuiltInConversions(task);
        }

        return source is IInvocationOperation { TargetMethod: { Name: "GetScheduler" or "LookupScheduler" } method }
            && method.ContainingType.TypeKind == TypeKind.Interface
            && TypeNames.FullName(method.ContainingType) == "Quartz.ISchedulerFactory"
            && awaited.Type is INamedTypeSymbol scheduler && TypeNames.FullName(scheduler) == "Quartz.IScheduler";
    }

    // Wolverine's configuration calls borrow the host's options. For source extensions require a single
    // return of the original, unmodified receiver, including chains of calls to another such extension.
    private bool IsOptionsReceiver(IMethodSymbol method, OperationAnalysisContext context)
    {
        if (!IsOptionsExtension(method))
        {
            return false;
        }

        if (this.borrowed.TryGetValue(method, out var known))
        {
            return known;
        }

        return this.borrowed.GetOrAdd(method, ReturnsOriginalOptions(method, context));
    }

    private static bool IsOptionsExtension(IMethodSymbol method) =>
        method.IsExtensionMethod && !method.Parameters.IsEmpty
        && method.ReturnType.Name == "WolverineOptions"
        && SymbolEqualityComparer.Default.Equals(method.ReturnType, method.Parameters[0].Type)
        && method.ReturnType is INamedTypeSymbol options && TypeNames.FullName(options) == "Wolverine.WolverineOptions";

    private static bool ReturnsOriginalOptions(IMethodSymbol method, OperationAnalysisContext context)
    {
        var visited = new HashSet<IMethodSymbol>(SymbolEqualityComparer.Default);
        while (visited.Add(method.OriginalDefinition))
        {
            if (method.Name == "UseRuntimeCompilation" && method.Parameters.Length == 1
                && method.ContainingAssembly.Name == "Wolverine.RuntimeCompilation"
                && method.DeclaringSyntaxReferences.IsEmpty
                && TypeNames.FullName(method.ContainingType) == "Wolverine.RuntimeCompilationExtensions")
            {
                return true;
            }

            var returned = OptionsReturn(method, context);
            if (IsReceiverParameter(returned, method))
            {
                return true;
            }

            if (returned is not IInvocationOperation inner || !IsOptionsExtension(inner.TargetMethod)
                || !IsReceiverParameter(OptionsReceiver(inner), method))
            {
                return false;
            }

            method = inner.TargetMethod;
        }

        return false;
    }

    private static IOperation? OptionsReceiver(IInvocationOperation invocation)
    {
        foreach (var argument in invocation.Arguments)
        {
            if (argument.Parameter?.Ordinal == 0)
            {
                return argument.Value;
            }
        }

        return invocation.Instance;
    }

    private static bool IsReceiverParameter(IOperation? operation, IMethodSymbol method) =>
        operation is not null && RoslynUnwrap.BuiltInConversions(operation) is IParameterReferenceOperation parameter
            && SymbolEqualityComparer.Default.Equals(parameter.Parameter, method.Parameters[0]);

    private static IOperation? OptionsReturn(IMethodSymbol method, OperationAnalysisContext context)
    {
        var token = context.CancellationToken;
        if (!SymbolEqualityComparer.Default.Equals(method.ContainingAssembly, context.Compilation.Assembly)
            || RoslynSymbols.SingleDeclaration(method, token) is not MethodDeclarationSyntax declaration)
        {
            return null;
        }

        var model = context.Compilation.GetSemanticModel(declaration.SyntaxTree);
        var expression = declaration.ExpressionBody?.Expression;
        if (expression is not null &&
            (model.AnalyzeDataFlow(expression) is not { Succeeded: true } expressionFlow ||
                expressionFlow.WrittenInside.Contains(method.Parameters[0], SymbolEqualityComparer.Default)))
        {
            return null;
        }

        if (declaration.Body is { } block)
        {
            if (model.AnalyzeControlFlow(block) is not { Succeeded: true, ReturnStatements.Length: 1 } flow
                || flow.ReturnStatements[0] is not ReturnStatementSyntax onlyReturn
                || model.AnalyzeDataFlow(block) is not { Succeeded: true } data
                || data.WrittenInside.Contains(method.Parameters[0], SymbolEqualityComparer.Default))
            {
                return null;
            }

            expression = onlyReturn.Expression;
        }

        return expression is null ? null : model.GetOperation(expression, token);
    }

    // A helper forwarding its caller's DI lookup or transaction connection never creates a second owner.
    // Require the defining source and the actual receiver: a name, convention or return type is insufficient.
    private bool IsBorrowingHelper(IMethodSymbol method, OperationAnalysisContext context)
    {
        if (!method.IsStatic || method.IsAsync || method.Parameters.IsEmpty ||
            !SymbolEqualityComparer.Default.Equals(method.ContainingAssembly, context.Compilation.Assembly))
        {
            return false;
        }

        if (this.borrowed.TryGetValue(method, out var known))
        {
            return known;
        }

        return this.borrowed.GetOrAdd(method, ForwardsBorrowedValue(method, context));
    }

    private static bool ForwardsBorrowedValue(IMethodSymbol method, OperationAnalysisContext context)
    {
        var token = context.CancellationToken;
        if (RoslynSymbols.SingleDeclaration(method, token) is not MethodDeclarationSyntax declaration)
        {
            return false;
        }

        var model = context.Compilation.GetSemanticModel(declaration.SyntaxTree);
        ExpressionSyntax? expression = declaration.ExpressionBody?.Expression;
        if (declaration.Body is { } block)
        {
            var statements = block.Statements;
            expression = statements.Count switch
            {
                1 when statements[0] is ReturnStatementSyntax result => result.Expression,
                2 when statements[0] is ExpressionStatementSyntax guard && statements[1] is ReturnStatementSyntax result
                    && model.GetOperation(guard.Expression, token) is IInvocationOperation { TargetMethod.Name: "ThrowIfNull" } call
                    && TypeNames.FullName(call.TargetMethod.ContainingType) == "System.ArgumentNullException" => result.Expression,
                _ => null,
            };
        }

        if (expression is null || model.GetOperation(expression, token) is not { } operation)
        {
            return false;
        }

        var value = RoslynUnwrap.BuiltInConversions(operation);
        if (value is ICoalesceOperation coalesce && RoslynUnwrap.BuiltInConversions(coalesce.WhenNull) is IThrowOperation)
        {
            value = RoslynUnwrap.BuiltInConversions(coalesce.Value);
        }

        return value switch
        {
            IInvocationOperation service when IsBorrowedService(service) =>
                IsParameter(service.Instance ?? (service.Arguments.IsEmpty ? null : service.Arguments[0].Value)),
            IPropertyReferenceOperation { Property.Name: "Connection" } property =>
                IsParameter(property.Instance) && TypeNames.FullName(property.Property.ContainingType) is
                    "Npgsql.NpgsqlTransaction" or "System.Data.Common.DbTransaction",
            _ => false,
        };
    }

    private static bool IsParameter(IOperation? operation) =>
        operation is not null && RoslynUnwrap.BuiltInConversions(operation) is IParameterReferenceOperation;

    /// <summary>
    /// A volatile read and a compare-exchange observe a value that has another owner. An exchange removes the value, so
    /// its result is the only reference to it and a discarded result is a leak. This is a known limit: a result that
    /// the caller tests or stores in a local is accepted, and the rule does not check that the caller releases it.
    /// </summary>
    private static bool IsAtomicRead(IInvocationOperation call) =>
        call.TargetMethod.Name switch
        {
            "Read" => TypeNames.FullName(call.TargetMethod.ContainingType) == "System.Threading.Volatile",
            "CompareExchange" => TypeNames.FullName(call.TargetMethod.ContainingType) == "System.Threading.Interlocked",
            "Exchange" => TypeNames.FullName(call.TargetMethod.ContainingType) == "System.Threading.Interlocked" && !IsDiscarded(call),
            _ => false,
        };

    private static bool IsDiscarded(IOperation value) =>
        RoslynUnwrap.FirstConsumingParent(value, includeExplicitConversions: true)
            is IExpressionStatementOperation or ISimpleAssignmentOperation { Target: IDiscardOperation };

    /// <summary>These APIs return their receiver. The receiver itself still has to reach an owner.</summary>
    private static bool ReturnsReceiver(IInvocationOperation call) =>
        call.Instance is not null && (call.TargetMethod.Name switch
        {
            "EnsureSuccessStatusCode" => TypeNames.FullName(call.TargetMethod.ContainingType) == "System.Net.Http.HttpResponseMessage",
            "SetTag" or "AddTag" or "SetStatus" or "AddBaggage" or "SetBaggage" or "AddEvent" or "AddException"
                or "SetStartTime" or "SetEndTime" or "SetParentId" or "Start" or "SetIdFormat" =>
                TypeNames.FullName(call.TargetMethod.ContainingType) == "System.Diagnostics.Activity",
            _ => false,
        });

    private static bool IsBorrowedService(IOperation operation) =>
        operation is IInvocationOperation
        {
            TargetMethod:
            {
                Name: "GetRequiredService" or "GetService" or "GetRequiredKeyedService" or "GetKeyedService",
                ContainingType: { } provider,
            },
        }
        && TypeNames.FullName(provider) is
            "Microsoft.Extensions.DependencyInjection.ServiceProviderServiceExtensions"
            or "Microsoft.Extensions.DependencyInjection.ServiceProviderKeyedServiceExtensions"
            or "Microsoft.Extensions.DependencyInjection.ServiceProvider"
            or "Microsoft.Extensions.AI.ChatClientExtensions"
            or "System.IServiceProvider";

    private bool NeedsScope(ITypeSymbol type)
    {
        if (type.SpecialType is not (SpecialType.None or SpecialType.System_IDisposable)
            || type.TypeKind is TypeKind.Array or TypeKind.Enum or TypeKind.Error or TypeKind.Delegate)
        {
            return false;
        }

        return this.scoped.TryGetValue(type, out var result)
            ? result
            : this.scoped.GetOrAdd(type, this.Classify(type));
    }

    private bool Classify(ITypeSymbol type)
    {
        var effective = RoslynSymbols.UnwrapNullable(type) ?? type;
        if (effective is ITypeParameterSymbol parameter)
        {
            return this.RequiresScopedTypeArgument(parameter, new HashSet<ITypeParameterSymbol>(SymbolEqualityComparer.Default));
        }

        if (effective is not INamedTypeSymbol named)
        {
            return this.IsDisposable(effective);
        }

        var definition = named.OriginalDefinition;
        if (BfiSymbolCache.IsOriginal(definition, this.symbols.Task) || BfiSymbolCache.IsOriginal(definition, this.symbols.TaskOfT))
        {
            return false;
        }

        return this.IsDisposable(effective) || this.IsMarkedResource(definition);
    }

    private bool IsMarkedResource(INamedTypeSymbol definition) =>
        definition.Name == "SlotReservation"
        || TypeNames.Attribute(definition, MustScopeAttribute) is not null
        || TypeNames.Attribute(definition, "Bifrost.Contracts.Conventions.MustScopeResourceAttribute") is not null
        || TypeNames.Attribute(definition, "Bifrost.Schema.Conventions.MustScopeResourceAttribute") is not null
        || TypeNames.Attribute(definition, "Bifrost.Generators.Conventions.MustScopeResourceAttribute") is not null
        || (this.required.Count != 0 && this.required.Contains(TypeNames.FullName(definition)));

    // AllInterfaces omits directly constrained interfaces on a type parameter. Follow type-parameter
    // constraints as well, guarding against cycles while the user's generic declaration is incomplete.
    private bool RequiresScopedTypeArgument(ITypeParameterSymbol parameter, HashSet<ITypeParameterSymbol> visited)
    {
        if (!visited.Add(parameter))
        {
            return false;
        }

        foreach (var constraint in parameter.ConstraintTypes)
        {
            if (constraint is ITypeParameterSymbol other ? this.RequiresScopedTypeArgument(other, visited) : this.NeedsScope(constraint))
            {
                return true;
            }
        }

        return false;
    }

    private bool IsDisposable(ITypeSymbol type)
    {
        if (this.IsInterface(type))
        {
            return true;
        }

        foreach (var candidate in type.AllInterfaces)
        {
            if (this.IsInterface(candidate))
            {
                return true;
            }
        }

        return false;
    }

    private bool IsInterface(ITypeSymbol type) =>
        type.SpecialType == SpecialType.System_IDisposable || BfiSymbolCache.IsOriginal(type, this.asyncDisposable);

    private bool Transferred(IOperation value, OperationAnalysisContext context)
    {
        var current = value;
        while (true)
        {
            if (CarriesValue(current))
            {
                current = current.Parent!;
                continue;
            }

            if (current.Parent is not IArgumentOperation { Parameter.Ordinal: 0, Parent: IInvocationOperation call }
                || !this.IsOptionsReceiver(call.TargetMethod, context))
            {
                break;
            }

            current = call;
        }

        return current.Parent switch
        {
            IReturnOperation or IUsingDeclarationOperation => true,
            IArgumentOperation argument => !IsBorrowedArgument(argument),
            IUsingOperation scope => scope.Resources == current,
            IForEachLoopOperation loop => loop.Collection == current && IsDisposableEnumerator(value.Type),
            IFieldInitializerOperation initializer => this.OwnedBy(initializer.InitializedFields[0]),
            IPropertyInitializerOperation initializer => this.OwnedBy(initializer.InitializedProperties[0]),
            IAssignmentOperation assignment => this.OwnedStorage(assignment.Target),
            IInvocationOperation call => call.Instance == current && IsDisposal(call),
            IConditionalAccessOperation access => access.Operation == current && IsDisposal(access.WhenNotNull),
            _ => false,
        };
    }

    private static bool IsDisposal(IOperation operation) =>
        operation is IInvocationOperation { TargetMethod.Name: "Dispose" or "DisposeAsync", Instance: not null };

    private static bool IsBorrowedArgument(IArgumentOperation argument) =>
        argument is { Parameter.Ordinal: 0, Parent: IInvocationOperation { TargetMethod: var callee } }
        && IsHttpSend(callee);

    private static bool IsHttpSend(IMethodSymbol method) =>
        method.Name is "Send" or "SendAsync"
        && TypeNames.FullName(method.ContainingType) is "System.Net.Http.HttpClient" or "System.Net.Http.HttpMessageInvoker";

    private bool OwnedStorage(IOperation? target) =>
        target switch
        {
            IParameterReferenceOperation { Parameter.RefKind: RefKind.Out } => true,
            IMemberReferenceOperation member => this.OwnedBy(member.Member),
            IArrayElementReferenceOperation
            {
                ArrayReference: IFieldReferenceOperation { Field: { DeclaredAccessibility: Accessibility.Private } field },
            } => this.OwnedBy(field),
            _ => false,
        };

    private bool OwnedBy(ISymbol member)
    {
        if (member.IsStatic || member.ContainingType is not { } owner)
        {
            return false;
        }

        if (this.IsDisposable(owner))
        {
            return true;
        }

        return owner.ContainingType is { } outer && this.IsDisposable(outer)
            && UniversalLifecycleAndRetryCeremonyRule.IsPrimitive(outer);
    }

    private static bool IsDisposableEnumerator(ITypeSymbol? type)
    {
        if (type is not { IsValueType: true })
        {
            return false;
        }

        foreach (var contract in type.AllInterfaces)
        {
            if (contract.SpecialType == SpecialType.System_Collections_IEnumerator)
            {
                return true;
            }
        }

        return false;
    }

    private static bool CarriesValue(IOperation value) =>
        value.Parent switch
        {
            IConversionOperation conversion => ResourceTransfer.CarriesOwnership(conversion),
            IParenthesizedOperation or ICoalesceOperation or ITupleOperation => true,
            IConditionalOperation condition => condition.WhenTrue == value || condition.WhenFalse == value,
            IConditionalAccessOperation access => access.WhenNotNull == value
                || (access.WhenNotNull is IInvocationOperation call && ReturnsReceiver(call)),
            IInvocationOperation invocation => invocation.Instance == value && ReturnsReceiver(invocation),
            ISwitchExpressionArmOperation arm => arm.Value == value,
            ISwitchExpressionOperation => value is ISwitchExpressionArmOperation,
            IVariableInitializerOperation or IVariableDeclaratorOperation or IVariableDeclarationOperation or IVariableDeclarationGroupOperation => true,
            _ => false,
        };
}
