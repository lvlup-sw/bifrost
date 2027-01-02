// =============================================================================
// <copyright file="CanonicalJsonBufferChecker.Sorts.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// The sort clause of BFI022: a library sort, or a sorted collection, over the properties of
/// <c>JsonElement.EnumerateObject()</c> or over their names.
/// </summary>
internal sealed partial class CanonicalJsonBufferChecker
{
    /// <summary>
    /// Checks a write through the indexer of a sorted collection, such as <c>sorted[property.Name] = value</c>. The
    /// write is an insert that <see cref="CheckInvocation"/> cannot see, because it is not an invocation.
    /// </summary>
    /// <param name="context">The operation context of a property reference.</param>
    public void CheckIndexerWrite(OperationAnalysisContext context)
    {
        var reference = (IPropertyReferenceOperation)context.Operation;
        if (reference.Property.Name == "Name"
            && this.zeroAllocTargets.Count > 0
            && this.types.IsProperty(reference.Property.ContainingType)
            && TypeNames.EnclosingIn(context.ContainingSymbol, this.zeroAllocTargets) is not null)
        {
            this.ReportTarget(context, "JsonProperty.Name", this.zeroAllocEntryPoint);
            return;
        }

        if (!reference.Property.IsIndexer || !IsSortedCollection(reference.Property.ContainingType))
        {
            return;
        }

        if (reference.Parent is not ISimpleAssignmentOperation assignment || !ReferenceEquals(assignment.Target, reference))
        {
            return;
        }

        if (this.Flows(FirstArgument(reference.Arguments), reference, MaxHops))
        {
            this.Report(context, this.sortOwners, SortText(reference.Property.ContainingType.Name + " indexer"), this.sortEntryPoint);
        }
    }

    private static string SortText(string sort) => sort + " over JsonElement.EnumerateObject() properties";

    /// <summary>
    /// Tells whether a method name is one of the library sorts: <c>List&lt;T&gt;.Sort</c>, <c>Array.Sort</c>,
    /// <c>MemoryExtensions.Sort</c>, <c>ImmutableArray&lt;T&gt;.Sort</c>, <c>Enumerable.Order</c>,
    /// <c>OrderDescending</c>, <c>OrderBy</c>, <c>OrderByDescending</c>, <c>ToImmutableSortedSet</c> and their kin.
    /// The name decides alone, so a helper with one of these names does not hide a sort. <c>ThenBy</c> is left out:
    /// its source is an <c>OrderBy</c> that is reported already.
    /// </summary>
    private static bool IsSortName(string name) =>
        name.Length >= 4
        && (name[0] == 'S' || name[0] == 'O' || name[0] == 'T')
        && (name == "Sort"
            || name == "Order"
            || name == "OrderDescending"
            || name.StartsWith("OrderBy", StringComparison.Ordinal)
            || name.StartsWith("ToSorted", StringComparison.Ordinal)
            || name.StartsWith("ToImmutableSorted", StringComparison.Ordinal));

    /// <summary>Tells whether a method name adds an element or a key to a collection.</summary>
    private static bool IsInsertName(string name) =>
        name is "Add" or "TryAdd" or "AddRange" or "Insert" or "InsertRange" or "Push" or "Enqueue"
            or "AddFirst" or "AddLast" or "UnionWith" or "SetItem" or "SetItems";

    /// <summary>
    /// Tells whether a type is a sorted collection of <c>System.Collections.Generic</c> or
    /// <c>System.Collections.Immutable</c>: <c>SortedDictionary</c>, <c>SortedList</c>, <c>SortedSet</c>,
    /// <c>ImmutableSortedDictionary</c>, <c>ImmutableSortedSet</c>, their static factories and their builders.
    /// </summary>
    private static bool IsSortedCollection(INamedTypeSymbol? type)
    {
        var subject = type is { Name: "Builder", ContainingType: { } outer } ? outer : type;
        return subject is not null
            && (subject.Name.StartsWith("Sorted", StringComparison.Ordinal) || subject.Name.StartsWith("ImmutableSorted", StringComparison.Ordinal))
            && subject.ContainingNamespace is
            {
                Name: "Generic" or "Immutable",
                ContainingNamespace: { Name: "Collections", ContainingNamespace: { Name: "System", ContainingNamespace.IsGlobalNamespace: true } },
            };
    }

    private static bool DeclaresLocal(IForEachLoopOperation loop, ISymbol target)
    {
        foreach (var local in loop.Locals)
        {
            if (SymbolEqualityComparer.Default.Equals(local, target))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsElementOf(IOperation? destination, ISymbol target) =>
        destination switch
        {
            IArrayElementReferenceOperation element => Refers(element.ArrayReference, target),
            IPropertyReferenceOperation { Property.IsIndexer: true } indexer => Refers(indexer.Instance, target),
            _ => false,
        };

    private void CheckSort(OperationAnalysisContext context, IInvocationOperation invocation)
    {
        if (this.SortsProperties(invocation))
        {
            this.Report(context, this.sortOwners, SortText(invocation.TargetMethod.Name), this.sortEntryPoint);
        }
    }

    /// <summary>
    /// Tells whether a sort call orders object properties. The sorted sequence is the receiver of an instance method
    /// and the first argument of a static or extension method; a static <c>Sort</c> is checked in every argument,
    /// because <c>Array.Sort(keys, items)</c> orders both arrays.
    /// </summary>
    private bool SortsProperties(IInvocationOperation invocation)
    {
        if (invocation.Instance is { } receiver)
        {
            return this.IsDerived(receiver, invocation, MaxHops);
        }

        if (invocation.TargetMethod.Name != "Sort")
        {
            return this.IsDerived(FirstArgument(invocation.Arguments), invocation, MaxHops);
        }

        foreach (var argument in invocation.Arguments)
        {
            if (this.IsDerived(argument.Value, invocation, MaxHops))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Checks an insert into a sorted collection, or a static factory of one. The key is the first argument of an
    /// instance insert; a factory such as <c>ImmutableSortedSet.CreateRange</c> is checked in every argument.
    /// </summary>
    private void CheckSortedInsert(OperationAnalysisContext context, IInvocationOperation invocation)
    {
        var method = invocation.TargetMethod;
        if (!method.IsStatic && !IsInsertName(method.Name))
        {
            return;
        }

        if (this.InsertsPropertyName(invocation))
        {
            this.Report(context, this.sortOwners, SortText(method.ContainingType.Name + "." + method.Name), this.sortEntryPoint);
        }
    }

    private bool InsertsPropertyName(IInvocationOperation invocation)
    {
        if (!invocation.TargetMethod.IsStatic)
        {
            return this.Flows(FirstArgument(invocation.Arguments), invocation, MaxHops);
        }

        foreach (var argument in invocation.Arguments)
        {
            if (this.Flows(argument.Value, invocation, MaxHops))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Tells whether a sequence expression is one of object properties or of their names. It follows the source of
    /// the expression: the receiver of a call, the first argument of an extension method or a constructor, and a
    /// local back to the values that the method gives it.
    /// </summary>
    private bool IsDerived(IOperation? operation, IOperation site, int hops)
    {
        var current = RoslynUnwrap.AllConversions(operation);
        if (current is null)
        {
            return false;
        }

        if (this.types.MentionsProperty(current.Type))
        {
            return true;
        }

        return current switch
        {
            IInvocationOperation call => this.IsDerivedCall(call, site, hops),
            IObjectCreationOperation creation => this.IsDerivedCreation(creation, site, hops),
            IAwaitOperation awaited => this.IsDerived(awaited.Operation, site, hops),
            ILocalReferenceOperation local => this.IsFilled(local.Local, site, hops),
            IParameterReferenceOperation parameter => this.IsFilled(parameter.Parameter, site, hops),
            IFieldReferenceOperation field => this.IsFilled(field.Field, site, hops),
            _ => false,
        };
    }

    /// <summary>
    /// Follows one call of a sequence chain. A call whose delegate takes a <c>JsonProperty</c> is a projection of
    /// the properties, and it decides alone: the result is a sequence of names when the delegate keeps a name, and
    /// it is no longer one when the delegate keeps only the value. Any other call passes its source on.
    /// </summary>
    private bool IsDerivedCall(IInvocationOperation call, IOperation site, int hops)
    {
        if (call.Type is { IsValueType: true, SpecialType: not SpecialType.None })
        {
            return false;
        }

        var projected = this.ProjectsPropertyName(call);
        if (projected is { } decided)
        {
            return decided;
        }

        return this.IsDerived(call.Instance ?? FirstArgument(call.Arguments), site, hops);
    }

    private bool IsDerivedCreation(IObjectCreationOperation creation, IOperation site, int hops)
    {
        if (creation.Initializer is { } initializer && this.ReadsName(initializer))
        {
            return true;
        }

        return this.IsDerived(FirstArgument(creation.Arguments), site, hops);
    }

    /// <summary>
    /// Returns whether the property delegates of a call keep a property name, or <see langword="null"/> when no
    /// argument of the call is a delegate over <c>JsonProperty</c>. A method group over <c>JsonProperty</c> counts
    /// as one that keeps the name, because its body is out of reach.
    /// </summary>
    private bool? ProjectsPropertyName(IInvocationOperation call)
    {
        bool? projected = null;
        foreach (var argument in call.Arguments)
        {
            var function = this.PropertyFunction(argument.Value);
            if (function is null)
            {
                continue;
            }

            if (function is not IAnonymousFunctionOperation lambda || this.ReturnsName(lambda))
            {
                return true;
            }

            projected = false;
        }

        return projected;
    }

    private bool ReturnsName(IAnonymousFunctionOperation lambda)
    {
        foreach (var operation in lambda.Body.Descendants())
        {
            if (operation is IReturnOperation result && this.ReturnsName(result.ReturnedValue, MaxHops))
            {
                return true;
            }
        }

        return false;
    }

    private bool ReturnsName(IOperation? value, int hops)
    {
        if (hops == 0 || RoslynUnwrap.AllConversions(value) is not ILocalReferenceOperation local)
        {
            return this.KeepsName(value);
        }

        foreach (var definition in LocalValues.Before(local))
        {
            if (this.ReturnsName(definition, hops - 1))
            {
                return true;
            }
        }

        return false;
    }

    private IOperation? PropertyFunction(IOperation value)
    {
        var target = RoslynUnwrap.AllConversions(value);
        if (target is IDelegateCreationOperation creation)
        {
            target = creation.Target;
        }

        var method = target switch
        {
            IAnonymousFunctionOperation lambda => lambda.Symbol,
            IMethodReferenceOperation reference => reference.Method,
            _ => null,
        };
        if (method is null)
        {
            return null;
        }

        foreach (var parameter in method.Parameters)
        {
            if (this.types.IsProperty(parameter.Type))
            {
                return target;
            }
        }

        return null;
    }

    /// <summary>
    /// Tells whether the method body of <paramref name="site"/> fills a local, parameter or field from object
    /// properties: it assigns a derived sequence to it, inserts a property or a name into it, writes one through its
    /// indexer, or declares it as the loop variable over a derived sequence.
    /// </summary>
    private bool IsFilled(ISymbol target, IOperation site, int hops)
    {
        if (hops == 0)
        {
            return false;
        }

        foreach (var operation in Root(site).Descendants())
        {
            if (this.Fills(operation, target, site, hops - 1))
            {
                return true;
            }
        }

        return false;
    }

    private bool Fills(IOperation operation, ISymbol target, IOperation site, int hops) =>
        operation switch
        {
            IVariableDeclaratorOperation declarator => SymbolEqualityComparer.Default.Equals(declarator.Symbol, target) && this.Flows(declarator.Initializer?.Value, site, hops),
            ISimpleAssignmentOperation assignment => this.FillsByAssignment(assignment, target, site, hops),
            IInvocationOperation call => IsInsertName(call.TargetMethod.Name) && Refers(call.Instance, target) && this.AnyArgumentFlows(call, site, hops),
            IForEachLoopOperation loop => DeclaresLocal(loop, target) && this.IsDerived(loop.Collection, site, hops),
            _ => false,
        };

    private bool FillsByAssignment(ISimpleAssignmentOperation assignment, ISymbol target, IOperation site, int hops)
    {
        if (Refers(assignment.Target, target))
        {
            return this.Flows(assignment.Value, site, hops);
        }

        var destination = RoslynUnwrap.AllConversions(assignment.Target);
        return destination is not null
            && IsElementOf(destination, target)
            && (this.KeepsName(assignment.Value) || this.AnyIndexKeepsName(destination));
    }

    private bool AnyIndexKeepsName(IOperation destination)
    {
        foreach (var index in destination.ChildOperations)
        {
            if (this.KeepsName(index is IArgumentOperation argument ? argument.Value : index))
            {
                return true;
            }
        }

        return false;
    }

    private bool AnyArgumentFlows(IInvocationOperation call, IOperation site, int hops)
    {
        foreach (var argument in call.Arguments)
        {
            if (this.Flows(argument.Value, site, hops))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Tells whether a value is a property name, a property, or a sequence derived from properties.</summary>
    private bool Flows(IOperation? value, IOperation site, int hops) =>
        this.KeepsName(value) || this.IsDerived(value, site, hops);

    /// <summary>
    /// Tells whether a value keeps the name of a JSON object property. It does when it is <c>JsonProperty.Name</c> or
    /// a whole <c>JsonProperty</c>; a member or an instance call on such a value, as in <c>property.Name.Trim()</c>;
    /// a static or extension call that takes one, as in <c>Normalize(property.Name)</c>; or a new object, tuple,
    /// array, concatenation or interpolated string that is built from one. It does not when the property is only the
    /// receiver of another member, as in <c>property.Value</c>, and it does not for a lookup: an instance call or an
    /// indexer that takes the name only as an argument, as in <c>groups[property.Name]</c>, yields another value.
    /// </summary>
    private bool KeepsName(IOperation? value)
    {
        var current = RoslynUnwrap.AllConversions(value);
        if (current is null)
        {
            return false;
        }

        if (this.IsNameRead(current) || this.types.IsProperty(current.Type))
        {
            return true;
        }

        return current switch
        {
            IInvocationOperation { Instance: null } call => this.AnyArgumentKeepsName(call),
            IInvocationOperation call => this.IsNameReceiver(call.Instance),
            IMemberReferenceOperation member => this.IsNameReceiver(member.Instance),
            IConditionalOperation choice => this.KeepsName(choice.WhenTrue) || this.KeepsName(choice.WhenFalse),
            ICoalesceOperation coalesce => this.KeepsName(coalesce.Value) || this.KeepsName(coalesce.WhenNull),
            IObjectCreationOperation or IAnonymousObjectCreationOperation or ITupleOperation or IArrayCreationOperation => this.ReadsName(current),
            IBinaryOperation or IInterpolatedStringOperation => this.ReadsName(current),
            _ => false,
        };
    }

    private bool IsNameReceiver(IOperation? receiver) =>
        receiver is not null && !this.types.IsProperty(RoslynUnwrap.AllConversions(receiver)?.Type) && this.KeepsName(receiver);

    private bool AnyArgumentKeepsName(IInvocationOperation call)
    {
        foreach (var argument in call.Arguments)
        {
            if (this.KeepsName(argument.Value))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Tells whether a composite value, such as a tuple or a new object, reads <c>JsonProperty.Name</c> or takes a
    /// whole <c>JsonProperty</c> anywhere inside it.
    /// </summary>
    private bool ReadsName(IOperation composite)
    {
        foreach (var operation in composite.Descendants())
        {
            if (this.IsNameRead(operation) || this.IsPropertyPassedOn(operation))
            {
                return true;
            }
        }

        return false;
    }

    private bool IsNameRead(IOperation operation) =>
        operation is IPropertyReferenceOperation { Property.Name: "Name" } reference
        && this.types.IsProperty(reference.Property.ContainingType);

    private bool IsPropertyPassedOn(IOperation operation)
    {
        if (!this.types.IsProperty(operation.Type))
        {
            return false;
        }

        var receiver = RoslynUnwrap.FirstConsumingParent(operation) switch
        {
            IMemberReferenceOperation member => member.Instance,
            IInvocationOperation call => call.Instance,
            _ => null,
        };
        return !ReferenceEquals(RoslynUnwrap.ImplicitConversions(receiver), operation);
    }
}
