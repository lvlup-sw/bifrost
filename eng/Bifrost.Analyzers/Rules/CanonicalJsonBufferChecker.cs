// =============================================================================
// <copyright file="CanonicalJsonBufferChecker.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// The checks of BFI022 for one compilation. An instance holds only immutable state, so the analyzer may call it from
/// several threads. This part holds the writer clause and the helpers that the three clauses share; the sort clause
/// and the detach clause are in their own parts.
/// </summary>
internal sealed partial class CanonicalJsonBufferChecker
{
    /// <summary>
    /// The number of locals that one check follows from a sorted or cloned expression back to its source. Each step
    /// walks the method body once, and the bound also ends a cycle of locals that assign each other.
    /// </summary>
    private const int MaxHops = 3;

    private readonly CanonicalJsonBufferTypes types;
    private readonly IAssemblySymbol assembly;
    private readonly RuleReporter reporter;
    private readonly HashSet<string> writerOwners;
    private readonly HashSet<string> sortOwners;
    private readonly HashSet<string> detachOwners;
    private readonly HashSet<string> optionsOwners;
    private readonly HashSet<string> zeroAllocTargets;
    private readonly HashSet<string> utf16ParseOwners;
    private readonly string writerEntryPoint;
    private readonly string sortEntryPoint;
    private readonly string detachEntryPoint;
    private readonly string optionsEntryPoint;
    private readonly string zeroAllocEntryPoint;
    private readonly string utf16ParseEntryPoint;

    /// <summary>Initializes a new instance of the <see cref="CanonicalJsonBufferChecker"/> class.</summary>
    /// <param name="scope">The rule scope, which carries the owners and the replacement text of each clause.</param>
    /// <param name="types">The well-known types of the compilation.</param>
    /// <param name="assembly">The assembly under analysis, whose own types a thread-static field may hide a writer in.</param>
    /// <param name="reporter">The reporter.</param>
    public CanonicalJsonBufferChecker(RuleScope scope, CanonicalJsonBufferTypes types, IAssemblySymbol assembly, RuleReporter reporter)
    {
        this.types = types;
        this.assembly = assembly;
        this.reporter = reporter;
        this.writerOwners = new HashSet<string>(scope.List(CanonicalJsonBufferRule.WriterOwners), StringComparer.Ordinal);
        this.sortOwners = new HashSet<string>(scope.List(CanonicalJsonBufferRule.SortOwners), StringComparer.Ordinal);
        this.detachOwners = new HashSet<string>(scope.List(CanonicalJsonBufferRule.DetachOwners), StringComparer.Ordinal);
        this.optionsOwners = new HashSet<string>(scope.List(CanonicalJsonBufferRule.OptionsOwners), StringComparer.Ordinal);
        this.zeroAllocTargets = new HashSet<string>(scope.List(CanonicalJsonBufferRule.ZeroAllocTargets), StringComparer.Ordinal);
        this.utf16ParseOwners = new HashSet<string>(scope.List(CanonicalJsonBufferRule.Utf16ParseOwners), StringComparer.Ordinal);
        this.writerEntryPoint = scope.Setting(CanonicalJsonBufferRule.WriterEntryPoint) ?? scope.EntryPoint;
        this.sortEntryPoint = scope.Setting(CanonicalJsonBufferRule.SortEntryPoint) ?? scope.EntryPoint;
        this.detachEntryPoint = scope.Setting(CanonicalJsonBufferRule.DetachEntryPoint) ?? scope.EntryPoint;
        this.optionsEntryPoint = scope.Setting(CanonicalJsonBufferRule.OptionsEntryPoint) ?? scope.EntryPoint;
        this.zeroAllocEntryPoint = scope.Setting(CanonicalJsonBufferRule.ZeroAllocEntryPoint) ?? scope.EntryPoint;
        this.utf16ParseEntryPoint = scope.Setting(CanonicalJsonBufferRule.Utf16ParseEntryPoint)
            ?? "DetachedJson.ParseElement(ReadOnlySpan<byte>) or Utf8JsonReader over UTF-8 bytes";
    }

    /// <summary>Checks a declared field for a thread-affine writer cache.</summary>
    /// <param name="context">The symbol context of a field.</param>
    public void CheckField(SymbolAnalysisContext context) =>
        this.CheckThreadAffine(context, (IFieldSymbol)context.Symbol, context.Symbol);

    /// <summary>
    /// Checks the backing field of an auto-property. The compiler declares that field, so the analyzer never passes
    /// it to <see cref="CheckField"/>, and <c>[field: ThreadStatic]</c> would hide a writer cache from the rule.
    /// </summary>
    /// <param name="context">The symbol context of a property.</param>
    public void CheckProperty(SymbolAnalysisContext context)
    {
        var property = (IPropertySymbol)context.Symbol;
        if (!property.IsStatic && !this.types.IsThreadLocal(property.Type))
        {
            return;
        }

        foreach (var member in property.ContainingType.GetMembers())
        {
            if (member is not IFieldSymbol backing || !SymbolEqualityComparer.Default.Equals(backing.AssociatedSymbol, property))
            {
                continue;
            }

            this.CheckThreadAffine(context, backing, property);
            return;
        }
    }

    /// <summary>Checks an object creation for a direct writer, ad-hoc serializer options, and sorted property collections.</summary>
    /// <param name="context">The operation context of an object creation.</param>
    public void CheckCreation(OperationAnalysisContext context)
    {
        var creation = (IObjectCreationOperation)context.Operation;
        if (this.types.IsWriter(creation.Type))
        {
            this.Report(context, this.writerOwners, "new Utf8JsonWriter(...)", this.writerEntryPoint);
            return;
        }

        if (this.optionsOwners.Count > 0
            && this.types.IsSerializerOptions(creation.Type)
            && !this.types.IsSerializerContext(context.ContainingSymbol?.ContainingType))
        {
            this.Report(context, this.optionsOwners, "new JsonSerializerOptions(...)", this.optionsEntryPoint);
            return;
        }

        if (this.types.IsReader(creation.Type)
            && this.utf16ParseOwners.Count > 0
            && TypeNames.EnclosingIn(context.ContainingSymbol, this.utf16ParseOwners) is null
            && TypeNames.EnclosingIn(context.ContainingSymbol, this.detachOwners) is null
            && this.IsAllocatedEncodingBytesInput(FirstArgument(creation.Arguments), MaxHops))
        {
            this.ReportTarget(context, "new Utf8JsonReader(Encoding.GetBytes(...))", this.utf16ParseEntryPoint);
            return;
        }

        if (creation.Type is INamedTypeSymbol created
            && IsSortedCollection(created)
            && this.IsDerived(FirstArgument(creation.Arguments), creation, MaxHops))
        {
            this.Report(context, this.sortOwners, SortText("new " + created.Name), this.sortEntryPoint);
        }
    }

    /// <summary>Checks an invocation for a cloned document root, a sort, an insert into a sorted collection, UTF-16 parses, re-parse round-trips, or string-allocating reads inside canonical owners.</summary>
    /// <param name="context">The operation context of an invocation.</param>
    public void CheckInvocation(OperationAnalysisContext context)
    {
        var invocation = (IInvocationOperation)context.Operation;
        var method = invocation.TargetMethod;
        if (method.Name == "GetString" && this.CheckZeroAllocGetString(context, invocation, method))
        {
            return;
        }

        if (method.Name is "Parse" or "ParseValue" or "TryParseValue" or "ParseElement" or "TryParseElement"
            && this.CheckParseInvocation(context, invocation, method))
        {
            return;
        }

        if (method.Name is "RentRelaxed" or "RentValidatedRelaxed" or "RentRelaxedEscaping"
            && method.ContainingType is { Name: "PooledJsonWriterScope" }
            && TypeNames.EnclosingIn(context.ContainingSymbol, this.sortOwners) is null
            && TypeNames.EnclosingIn(context.ContainingSymbol, this.writerOwners) is null
            && TypeNames.EnclosingIn(context.ContainingSymbol, this.zeroAllocTargets) is null
            && FeedsCanonicalDigestOrAuthenticatedEnvelope(context.ContainingSymbol, invocation))
        {
            this.ReportTarget(context, "PooledJsonWriterScope." + method.Name + "()", "PooledJsonWriterScope.RentDefaultEscaping()");
            return;
        }

        if (method.Name == "Clone")
        {
            this.CheckClone(context, invocation);
            return;
        }

        if (IsSortName(method.Name))
        {
            this.CheckSort(context, invocation);
            return;
        }

        if (IsSortedCollection(method.ContainingType))
        {
            this.CheckSortedInsert(context, invocation);
        }
    }

    private bool CheckZeroAllocGetString(OperationAnalysisContext context, IInvocationOperation invocation, IMethodSymbol method)
    {
        if (this.zeroAllocTargets.Count == 0
            || TypeNames.EnclosingIn(context.ContainingSymbol, this.zeroAllocTargets) is null)
        {
            return false;
        }

        if (this.types.IsElement(method.ContainingType)
            && IsStrictElementZeroAllocType(context.ContainingSymbol))
        {
            this.ReportTarget(context, "JsonElement.GetString()", this.zeroAllocEntryPoint);
            return true;
        }

        if (!this.types.IsReader(method.ContainingType) || !IsComparedReaderPropertyName(invocation))
        {
            return false;
        }

        this.ReportTarget(context, "Utf8JsonReader.GetString() on PropertyName", "Utf8JsonReader.ValueTextEquals(ReadOnlySpan<byte>)");
        return true;
    }

    private static bool IsStrictElementZeroAllocType(ISymbol? symbol)
    {
        for (var current = symbol is INamedTypeSymbol named ? named : symbol?.ContainingType; current is not null; current = current.ContainingType)
        {
            var fullName = TypeNames.FullName(current);
            if (fullName is "Bifrost.Durable.Workflow.CanonicalJsonDigest" or "Bifrost.Buffers.CanonicalJson"
                || current.Name is "CanonicalJsonDigest" or "CanonicalJson")
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsComparedReaderPropertyName(IInvocationOperation invocation) =>
        IsInsidePropertyNameBranch(invocation) && IsComparedToStringOrSwitched(invocation);

    private static bool IsInsidePropertyNameBranch(IOperation operation)
    {
        for (var current = operation.Parent; current is not null; current = current.Parent)
        {
            if (current is IConditionalOperation conditional && MentionsPropertyNameToken(conditional.Condition))
            {
                return true;
            }

            if (current is ISwitchCaseOperation switchCase && CaseMentionsPropertyNameToken(switchCase))
            {
                return true;
            }

            if (current is ISwitchExpressionArmOperation arm && MentionsPropertyNameToken(arm.Pattern))
            {
                return true;
            }
        }

        return false;
    }

    private static bool CaseMentionsPropertyNameToken(ISwitchCaseOperation switchCase)
    {
        foreach (var clause in switchCase.Clauses)
        {
            if (MentionsPropertyNameToken(clause))
            {
                return true;
            }
        }

        return false;
    }

    private static bool MentionsPropertyNameToken(IOperation? operation)
    {
        if (operation is null)
        {
            return false;
        }

        foreach (var node in operation.DescendantsAndSelf())
        {
            if (node is IFieldReferenceOperation field
                && field.Field.Name == "PropertyName"
                && field.Field.ContainingType?.Name == "JsonTokenType")
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsComparedToStringOrSwitched(IInvocationOperation invocation)
    {
        var parent = RoslynUnwrap.FirstConsumingParent(invocation);
        if (parent is IBinaryOperation { OperatorKind: BinaryOperatorKind.Equals or BinaryOperatorKind.NotEquals }
            or ISwitchOperation
            or ISwitchExpressionOperation)
        {
            return true;
        }

        if (parent is IArgumentOperation { Parent: IInvocationOperation outerCall }
            && outerCall.TargetMethod.Name is "Equals" or "Compare" or "CompareOrdinal")
        {
            return true;
        }

        if (parent is IVariableInitializerOperation { Parent: IVariableDeclaratorOperation declarator })
        {
            return LocalIsComparedOrSwitched(Root(invocation), declarator.Symbol);
        }

        return false;
    }

    private static bool LocalIsComparedOrSwitched(IOperation root, ILocalSymbol local)
    {
        foreach (var node in root.Descendants())
        {
            if (node is not ILocalReferenceOperation localRef
                || !SymbolEqualityComparer.Default.Equals(localRef.Local, local))
            {
                continue;
            }

            var parent = RoslynUnwrap.FirstConsumingParent(localRef);
            if (parent is IBinaryOperation { OperatorKind: BinaryOperatorKind.Equals or BinaryOperatorKind.NotEquals }
                or ISwitchOperation
                or ISwitchExpressionOperation)
            {
                return true;
            }

            if (parent is IArgumentOperation { Parent: IInvocationOperation call }
                && call.TargetMethod.Name is "Equals" or "Compare" or "CompareOrdinal")
            {
                return true;
            }
        }

        return false;
    }

    private bool CheckParseInvocation(OperationAnalysisContext context, IInvocationOperation invocation, IMethodSymbol method)
    {
        bool isJsonDocParse = method.Name is "Parse" or "ParseValue" or "TryParseValue" && this.types.IsDocument(method.ContainingType);
        bool isDetachedParse = method.Name is "ParseElement" or "TryParseElement" && method.ContainingType is { Name: "DetachedJson" };
        if (!isJsonDocParse && !isDetachedParse)
        {
            return false;
        }

        var firstArg = FirstArgument(invocation.Arguments);
        if (TypeNames.EnclosingIn(context.ContainingSymbol, this.detachOwners) is null
            && this.IsRawJsonInput(firstArg, MaxHops))
        {
            this.ReportTarget(
                context,
                method.ContainingType.Name + "." + method.Name + "(...) after raw JSON extraction",
                "inspect the existing JsonElement or UTF-8 span directly without re-parsing");
            return true;
        }

        if (this.utf16ParseOwners.Count == 0
            || TypeNames.EnclosingIn(context.ContainingSymbol, this.utf16ParseOwners) is not null
            || TypeNames.EnclosingIn(context.ContainingSymbol, this.detachOwners) is not null)
        {
            return false;
        }

        if (this.IsAllocatedEncodingBytesInput(firstArg, MaxHops))
        {
            this.ReportTarget(
                context,
                method.ContainingType.Name + "." + method.Name + "(Encoding.GetBytes(...))",
                this.utf16ParseEntryPoint);
            return true;
        }

        if (firstArg is null || !IsUtf16InputType(firstArg.Type))
        {
            return false;
        }

        if (isJsonDocParse)
        {
            this.ReportTarget(context, "JsonDocument.Parse(UTF-16)", this.utf16ParseEntryPoint);
            return true;
        }

        if (!firstArg.ConstantValue.HasValue)
        {
            return false;
        }

        this.ReportTarget(context, "DetachedJson.ParseElement(string)", this.utf16ParseEntryPoint);
        return true;
    }

    private bool IsAllocatedEncodingBytesInput(IOperation? input, int hops)
    {
        var value = RoslynUnwrap.AllConversions(input);
        if (value is ILocalReferenceOperation local && hops > 0)
        {
            return this.LocalContainsAllocatedEncodingBytes(local, hops - 1)
                && this.OnlyUsedForJsonParseOrRead(Root(local), local.Local, hops - 1);
        }

        if (value is not IInvocationOperation call)
        {
            return false;
        }

        var method = call.TargetMethod;
        if (method.Name == "GetBytes"
            && call.Type is IArrayTypeSymbol { ElementType.SpecialType: SpecialType.System_Byte }
            && BoundedBufferNames.IsEncoding(method.ContainingType))
        {
            return true;
        }

        return method.Name is "AsMemory" or "AsSpan"
            && this.IsAllocatedEncodingBytesInput(call.Instance ?? FirstArgument(call.Arguments), hops);
    }

    private bool LocalContainsAllocatedEncodingBytes(ILocalReferenceOperation local, int hops)
    {
        foreach (var value in ReachingLocalValues.At(local))
        {
            if (this.IsAllocatedEncodingBytesInput(value, hops))
            {
                return true;
            }
        }

        return false;
    }

    private bool OnlyUsedForJsonParseOrRead(IOperation root, ILocalSymbol local, int hops)
    {
        foreach (var operation in root.Descendants())
        {
            if (operation is ILocalReferenceOperation localRef
                && SymbolEqualityComparer.Default.Equals(localRef.Local, local)
                && !this.IsJsonParseOrReadConsumer(root, localRef, hops))
            {
                return false;
            }
        }

        return true;
    }

    private bool IsJsonParseOrReadConsumer(IOperation root, ILocalReferenceOperation localRef, int hops)
    {
        var consumer = RoslynUnwrap.FirstConsumingParent(localRef, includeExplicitConversions: true);
        if (consumer is ISimpleAssignmentOperation assignment)
        {
            if (RoslynUnwrap.AllConversions(assignment.Target) == localRef)
            {
                return true;
            }

            return hops > 0
                && RoslynUnwrap.AllConversions(assignment.Target) is ILocalReferenceOperation assignedLocal
                && this.OnlyUsedForJsonParseOrRead(root, assignedLocal.Local, hops - 1);
        }

        if (consumer is IVariableInitializerOperation { Parent: IVariableDeclaratorOperation alias } && hops > 0)
        {
            return this.OnlyUsedForJsonParseOrRead(root, alias.Symbol, hops - 1);
        }

        if (consumer is IArgumentOperation { Parent: IObjectCreationOperation creation })
        {
            return this.types.IsReader(creation.Type);
        }

        if (consumer is IInvocationOperation { TargetMethod.Name: "AsSpan" or "AsMemory" } sliceCall)
        {
            consumer = RoslynUnwrap.FirstConsumingParent(sliceCall, includeExplicitConversions: true);
        }
        else if (consumer is IArgumentOperation { Parent: IInvocationOperation { TargetMethod.Name: "AsSpan" or "AsMemory" } extSlice })
        {
            consumer = RoslynUnwrap.FirstConsumingParent(extSlice, includeExplicitConversions: true);
        }

        return consumer switch
        {
            IVariableInitializerOperation { Parent: IVariableDeclaratorOperation sliceAlias } when hops > 0 =>
                this.OnlyUsedForJsonParseOrRead(root, sliceAlias.Symbol, hops - 1),
            ISimpleAssignmentOperation sliceAssign when hops > 0 && RoslynUnwrap.AllConversions(sliceAssign.Target) is ILocalReferenceOperation sliceTarget =>
                this.OnlyUsedForJsonParseOrRead(root, sliceTarget.Local, hops - 1),
            IArgumentOperation { Parent: IObjectCreationOperation readerCreation } => this.types.IsReader(readerCreation.Type),
            IArgumentOperation { Parent: IInvocationOperation parseCall } =>
                (parseCall.TargetMethod.Name is "Parse" or "ParseValue" or "TryParseValue" && this.types.IsDocument(parseCall.TargetMethod.ContainingType))
                || (parseCall.TargetMethod.Name is "ParseElement" or "TryParseElement" && parseCall.TargetMethod.ContainingType is { Name: "DetachedJson" }),
            _ => false,
        };
    }

    private static bool IsUtf16InputType(ITypeSymbol? type)
    {
        if (type is null)
        {
            return false;
        }

        if (type.SpecialType == SpecialType.System_String)
        {
            return true;
        }

        return type is INamedTypeSymbol { IsGenericType: true, TypeArguments.Length: 1 } named
            && named.TypeArguments[0].SpecialType == SpecialType.System_Char
            && TypeNames.FullName(named.OriginalDefinition) is "System.ReadOnlyMemory`1" or "System.ReadOnlySpan`1";
    }

    private bool IsRawJsonInput(IOperation? input, int hops)
    {
        var value = RoslynUnwrap.AllConversions(input);
        if (value is ILocalReferenceOperation local && hops > 0)
        {
            return this.LocalContainsRawJson(local, hops - 1);
        }

        if (value is IConditionalOperation branch)
        {
            return this.IsRawJsonInput(branch.WhenTrue, hops) || this.IsRawJsonInput(branch.WhenFalse, hops);
        }

        if (value is not IInvocationOperation call)
        {
            return false;
        }

        var method = call.TargetMethod;
        if ((method.Name == "GetRawText" && this.types.IsElement(method.ContainingType))
            || (method.Name == "GetRawUtf8Value" && this.types.IsJsonMarshal(method.ContainingType)))
        {
            return true;
        }

        return method.Name switch
        {
            "GetBytes" or "GetString" or "AsMemory" or "AsSpan" => this.IsRawJsonInput(FirstArgument(call.Arguments), hops),
            "ToArray" or "ToString" => this.IsRawJsonInput(call.Instance ?? FirstArgument(call.Arguments), hops),
            _ => false,
        };
    }

    private bool LocalContainsRawJson(ILocalReferenceOperation local, int hops)
    {
        foreach (var value in ReachingLocalValues.At(local))
        {
            if (this.IsRawJsonInput(value, hops))
            {
                return true;
            }
        }

        return false;
    }

    private static bool FeedsCanonicalDigestOrAuthenticatedEnvelope(ISymbol? containingSymbol, IInvocationOperation rentCall)
    {
        if (IsCanonicalOrAuthenticatedPayloadProducer(containingSymbol))
        {
            return true;
        }

        int rentStart = rentCall.Syntax.SpanStart;
        foreach (var op in Root(rentCall).Descendants())
        {
            if (op is IInvocationOperation call
                && call.Syntax.SpanStart >= rentStart
                && IsDigestOrAuthenticatedCryptoCall(call.TargetMethod))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsDigestOrAuthenticatedCryptoCall(IMethodSymbol target)
    {
        string? typeName = target.ContainingType?.Name;
        if (typeName is "Utf8Sha256" or "SHA256" or "HMACSHA256" or "AesGcm" or "IncrementalHash")
        {
            return true;
        }

        return target.Name is "HashData"
            or "TryHashData"
            or "ComputeHash"
            or "ComputeHmac"
            or "WriteFingerprint"
            or "Encrypt"
            or "Decrypt";
    }

    private static bool IsCanonicalOrAuthenticatedPayloadProducer(ISymbol? symbol)
    {
        if (symbol is null)
        {
            return false;
        }

        if (HasCanonicalOrAuthenticatedToken(symbol.Name))
        {
            return true;
        }

        for (var current = symbol.ContainingType; current is not null; current = current.ContainingType)
        {
            if (HasCanonicalOrAuthenticatedToken(current.Name)
                || current.Name is "ScopedQueryCursor" or "PinnedSelection"
                || (current.Name == "CarrierIntent" && symbol.Name == "KernelPayload"))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasCanonicalOrAuthenticatedToken(string name) =>
        name.IndexOf("Digest", StringComparison.OrdinalIgnoreCase) >= 0
        || name.IndexOf("Fingerprint", StringComparison.OrdinalIgnoreCase) >= 0
        || name.IndexOf("AuthenticatedData", StringComparison.OrdinalIgnoreCase) >= 0
        || name.IndexOf("SignaturePayload", StringComparison.OrdinalIgnoreCase) >= 0;

    private void ReportTarget(OperationAnalysisContext context, string call, string entryPoint) =>
        this.reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.CanonicalJsonBuffer,
            context.Operation.Syntax.GetLocation(),
            call,
            Place(context.ContainingSymbol),
            entryPoint);

    private static string Place(ISymbol? symbol)
    {
        if (symbol is null)
        {
            return "this code";
        }

        return symbol.ContainingType is { } type ? TypeNames.FullName(type) + "." + symbol.Name : symbol.Name;
    }

    private static IOperation Root(IOperation operation)
    {
        var root = operation;
        while (root.Parent is { } parent)
        {
            root = parent;
        }

        return root;
    }

    private static IOperation? FirstArgument(System.Collections.Immutable.ImmutableArray<IArgumentOperation> arguments)
    {
        foreach (var argument in arguments)
        {
            if (argument.Parameter is { Ordinal: 0 })
            {
                return argument.Value;
            }
        }

        return null;
    }

    private static bool Refers(IOperation? operation, ISymbol target) =>
        RoslynUnwrap.AllConversions(operation) switch
        {
            ILocalReferenceOperation local => SymbolEqualityComparer.Default.Equals(local.Local, target),
            IParameterReferenceOperation parameter => SymbolEqualityComparer.Default.Equals(parameter.Parameter, target),
            IFieldReferenceOperation field => SymbolEqualityComparer.Default.Equals(field.Field, target),
            IDeclarationExpressionOperation declaration => Refers(declaration.Expression, target),
            _ => false,
        };

    private void CheckThreadAffine(SymbolAnalysisContext context, IFieldSymbol field, ISymbol declared)
    {
        var affinity = this.ThreadAffinity(field);
        if (affinity is null)
        {
            return;
        }

        var carried = this.types.CarriedWriter(field.Type, this.assembly);
        if (carried is null || TypeNames.EnclosingIn(declared, this.writerOwners) is not null)
        {
            return;
        }

        this.reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.CanonicalJsonBuffer,
            RoslynSymbols.SourceLocationOrNone(declared),
            affinity + carried.WithNullableAnnotation(NullableAnnotation.None).ToDisplayString(),
            Place(declared),
            this.writerEntryPoint);
    }

    private string? ThreadAffinity(IFieldSymbol field)
    {
        if (field.IsStatic && this.types.HasThreadStatic(field))
        {
            return "[ThreadStatic] ";
        }

        return this.types.IsThreadLocal(field.Type) ? "ThreadLocal<T> of " : null;
    }

    private void Report(OperationAnalysisContext context, HashSet<string> owners, string symbol, string entryPoint)
    {
        if (TypeNames.EnclosingIn(context.ContainingSymbol, owners) is not null)
        {
            return;
        }

        this.reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.CanonicalJsonBuffer,
            context.Operation.Syntax.GetLocation(),
            symbol,
            Place(context.ContainingSymbol),
            entryPoint);
    }
}
