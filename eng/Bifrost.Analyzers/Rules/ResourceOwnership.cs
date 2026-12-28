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
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// Checks ownership at the acquisition, including the result of an await. Task implements IDisposable for its
/// optional wait handle. Awaiting a task never transfers ownership of the task itself. Its result is checked
/// independently, including after ConfigureAwait. A service resolved from a dependency injection container
/// remains owned by the container.
/// </summary>
internal sealed class ResourceOwnership
{
    private const string MustScopeAttribute = "Bifrost.Conventions.MustScopeResourceAttribute";
    private readonly BfiSymbolCache symbols;
    private readonly HashSet<string> required;
    private readonly INamedTypeSymbol? asyncDisposable;
    private readonly ConcurrentDictionary<ITypeSymbol, bool> scoped = new(SymbolEqualityComparer.Default);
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
        if (operation.IsImplicit || operation.Type is not { } type || !this.NeedsScope(type)
            || IsBorrowed(operation) || this.Transferred(operation)
            || ResourceTransfer.TryProve(operation, context.ContainingSymbol))
        {
            return;
        }

        this.reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.ReservationAndConnectionScope,
            operation.Syntax.GetLocation(),
            type.Name,
            context.ContainingSymbol?.Name ?? "caller",
            this.entryPoint);
    }

    private static bool IsBorrowed(IOperation operation)
    {
        if (operation is not IInvocationOperation invocation)
        {
            return false;
        }

        return IsBorrowedService(invocation)
            || ReturnsReceiver(invocation)
            || IsAtomicRead(invocation.TargetMethod);
    }

    private static bool IsAtomicRead(IMethodSymbol method) =>
        method.Name switch
        {
            "Read" => TypeNames.FullName(method.ContainingType) == "System.Threading.Volatile",
            "Exchange" or "CompareExchange" => TypeNames.FullName(method.ContainingType) == "System.Threading.Interlocked",
            _ => false,
        };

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

        return this.IsDisposable(effective)
            || definition.Name == "SlotReservation"
            || TypeNames.Attribute(definition, MustScopeAttribute) is not null
            || TypeNames.Attribute(definition, "Bifrost.Schema.Conventions.MustScopeResourceAttribute") is not null
            || TypeNames.Attribute(definition, "Bifrost.Generators.Conventions.MustScopeResourceAttribute") is not null
            || (this.required.Count != 0 && this.required.Contains(TypeNames.FullName(definition)));
    }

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

    private bool Transferred(IOperation value)
    {
        var current = value;
        while (CarriesValue(current))
        {
            current = current.Parent!;
        }

        return current.Parent switch
        {
            IReturnOperation or IArgumentOperation or IUsingDeclarationOperation => true,
            IUsingOperation scope => scope.Resources == current,
            IForEachLoopOperation loop => loop.Collection == current && IsDisposableEnumerator(value.Type),
            IAssignmentOperation { Target: IParameterReferenceOperation { Parameter.RefKind: RefKind.Out } } => true,
            IFieldInitializerOperation initializer => this.OwnedBy(initializer.InitializedFields[0]),
            IPropertyInitializerOperation initializer => this.OwnedBy(initializer.InitializedProperties[0]),
            IAssignmentOperation { Target: IMemberReferenceOperation member } => this.OwnedBy(member.Member),
            IAssignmentOperation
            {
                Target: IArrayElementReferenceOperation
                {
                    ArrayReference: IFieldReferenceOperation { Field: { DeclaredAccessibility: Accessibility.Private } field },
                },
            } => this.OwnedBy(field),
            IInvocationOperation { TargetMethod.Name: "Dispose" or "DisposeAsync", Instance: var receiver } => receiver == current,
            _ => false,
        };
    }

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
            IConversionOperation or IParenthesizedOperation or ICoalesceOperation or ITupleOperation => true,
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
