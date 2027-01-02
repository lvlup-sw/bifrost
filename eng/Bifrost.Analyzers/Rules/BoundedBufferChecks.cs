// =============================================================================
// <copyright file="BoundedBufferChecks.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Linq;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// The analysis actions of <see cref="BoundedBufferAndArrayPoolRule"/> for one compilation. An instance holds the
/// owner lists of the scope and no other state, so the actions are safe to run at the same time.
/// </summary>
/// <remarks>
/// Each action first compares the name of the member in use with the few names that the rule bans, and it returns at
/// once for every other member. The owner test and the message text are built only after a ban matched, so code
/// without a banned use allocates nothing here.
/// </remarks>
internal sealed class BoundedBufferChecks
{
    private const string ArrayPoolDropIn =
        "using var lease = PooledArrayLease<T>.Rent(length), or ValueByteBuffer.Acquire(stackalloc byte[256], length) for a UTF-8 scratch";

    private const string BufferWriterDropIn = "using var writer = new PooledByteBufferWriter(initialCapacity, maxBytes)";

    private const string StreamGrowthDropIn =
        "using var payload = await BoundedStreamReader.ReadToPooledWriterAsync(stream, maxBytes, cancellationToken)";

    private const string PipeFramingDropIn =
        "await using var lines = new NdjsonPipeReader(reader, maxLineBytes) with lines.ReadNextLineAsync(cancellationToken), or BoundedNdjsonFrameReader over a Stream";

    private const string Utf8HashDropIn =
        "Utf8Sha256.HexLower(text), Utf8Sha256.WriteDigest(text, destination) or Utf8Sha256.DeterministicGuid(text)";

    private const string CosineDropIn = "VectorMath.CosineSimilarity(left, right) or VectorMath.CosineSimilarityOrZero(left, right)";

    private const string CacheDropIn = "BoundedCache.Lru<TKey, TValue>(capacity) or BoundedCache.Lfu<TKey, TValue>(capacity)";

    private const string ManagedCacheDropIn = "BoundedCache.Lru<TKey, TValue>(capacity), BoundedCache.Lfu<TKey, TValue>(capacity), or services.AddBifrostFusionCache()";

    private const string HttpBodyDropIn =
        "BoundedIngress.ReadAsync<T>, Http2RelayClient, BoundedStreamReader.ReadJsonAsync(content, typeInfo, maxBytes, cancellationToken), or BoundedStreamReader.ReadToPooledWriterAsync(stream, maxBytes, cancellationToken)";

    private const string ThreadScratchDropIn = "BoundedCache.Lru/Lfu<TKey, TValue> or a canonical threadScratchOwner";

    private const string StaticMapDropIn =
        "BoundedCache.Lru/Lfu<TKey, TValue>(capacity) or ConditionalWeakTable<Type, FrozenDictionary<...>>";

    private const string PooledJsonDigestDropIn =
        "using var writer = PooledJsonWriterScope.RentDefaultEscaping() with Utf8Sha256.HexLower(writer.WrittenSpan)";

    private const string OverTextConversion = " over Encoding.GetBytes";

    private const string OverJsonUtf8Bytes = " over JsonSerializer.SerializeToUtf8Bytes";

    private readonly RuleReporter reporter;
    private readonly HashSet<string> arrayPoolOwners;
    private readonly HashSet<string> bufferWriterOwners;
    private readonly HashSet<string> streamGrowthOwners;
    private readonly HashSet<string> pipeFramingOwners;
    private readonly HashSet<string> utf8HashOwners;
    private readonly HashSet<string> cosineOwners;
    private readonly HashSet<string> cacheOwners;
    private readonly HashSet<string> fusionCacheOwners;
    private readonly HashSet<string> httpBodyOwners;
    private readonly HashSet<string> threadScratchOwners;
    private readonly HashSet<string> staticMapOwners;
    private readonly bool checksHttpBody;

    /// <summary>Initializes a new instance of the <see cref="BoundedBufferChecks"/> class.</summary>
    /// <param name="scope">The scope of the rule.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="project">The assembly name of the compilation.</param>
    public BoundedBufferChecks(RuleScope scope, RuleReporter reporter, string project)
    {
        this.reporter = reporter;
        this.arrayPoolOwners = Owners(scope, BoundedBufferAndArrayPoolRule.ArrayPoolOwners);
        this.bufferWriterOwners = Owners(scope, BoundedBufferAndArrayPoolRule.BufferWriterOwners);
        this.streamGrowthOwners = Owners(scope, BoundedBufferAndArrayPoolRule.StreamGrowthOwners);
        this.pipeFramingOwners = Owners(scope, BoundedBufferAndArrayPoolRule.PipeFramingOwners);
        this.utf8HashOwners = Owners(scope, BoundedBufferAndArrayPoolRule.Utf8HashOwners);
        this.cosineOwners = Owners(scope, BoundedBufferAndArrayPoolRule.CosineOwners);
        this.cacheOwners = Owners(scope, BoundedBufferAndArrayPoolRule.CacheOwners);
        this.fusionCacheOwners = Owners(scope, BoundedBufferAndArrayPoolRule.FusionCacheOwners);
        this.httpBodyOwners = Owners(scope, BoundedBufferAndArrayPoolRule.HttpBodyOwners);
        this.threadScratchOwners = Owners(scope, BoundedBufferAndArrayPoolRule.ThreadScratchOwners);
        this.staticMapOwners = Owners(scope, BoundedBufferAndArrayPoolRule.StaticMapOwners);
        this.checksHttpBody = scope.List(BoundedBufferAndArrayPoolRule.HttpBodyProjects).Contains(project, StringComparer.Ordinal);
    }

    /// <summary>Checks one invocation against every clause that bans a call.</summary>
    /// <param name="context">The operation context of an <see cref="IInvocationOperation"/>.</param>
    public void CheckInvocation(OperationAnalysisContext context)
    {
        var invocation = (IInvocationOperation)context.Operation;
        var method = invocation.TargetMethod;
        switch (method.Name)
        {
            case "Rent":
            case "Return":
                this.CheckPoolCall(context, method, invocation.Instance);
                return;
            case "Create":
                this.CheckCreate(context, invocation, method);
                return;
            case "CreateHash":
                this.CheckIncrementalHash(context, invocation, method);
                return;
            case "Sha256Hex":
            case "HexLower":
            case "WriteDigest":
            case "DeterministicGuid":
                this.CheckByteDigest(context, invocation, method);
                return;
            case "HashData":
            case "TryHashData":
            case "HashDataAsync":
                this.CheckHashData(context, invocation, method);
                return;
            case "ComputeHash":
            case "TryComputeHash":
                this.CheckComputeHash(context, invocation);
                return;
            case "CosineSimilarity":
                this.CheckCosine(context, method);
                return;
            case "AddMemoryCache":
            case "AddStackExchangeRedisCache":
            case "AddFusionCache":
            case "WithSystemTextJsonSerializer":
                this.CheckManagedCacheWiring(context, method);
                return;
            case "Read":
            case "ReadAsync":
            case "ReadAtLeast":
            case "ReadAtLeastAsync":
            case "ReadByte":
            case "TryRead":
                this.CheckReadLoop(context, invocation, method);
                return;
            case "ReadAsStream":
            case "ReadAsStreamAsync":
            case "ReadAsByteArrayAsync":
            case "ReadAsStringAsync":
                this.CheckHttpContent(context, method);
                return;
            case "ReadFromJsonAsync":
            case "ReadFromJsonAsAsyncEnumerable":
            case "GetStringAsync":
            case "GetByteArrayAsync":
            case "GetStreamAsync":
            case "GetFromJsonAsync":
            case "GetFromJsonAsAsyncEnumerable":
            case "DeleteFromJsonAsync":
                this.CheckHttpShortcut(context, method);
                return;
        }
    }

    /// <summary>Checks one method group, so that a banned call cannot hide behind a delegate.</summary>
    /// <param name="context">The operation context of an <see cref="IMethodReferenceOperation"/>.</param>
    public void CheckMethodReference(OperationAnalysisContext context)
    {
        var reference = (IMethodReferenceOperation)context.Operation;
        var method = reference.Method;
        switch (method.Name)
        {
            case "Rent":
            case "Return":
                this.CheckPoolCall(context, method, reference.Instance);
                return;
            case "Create":
                this.CheckPoolCreate(context, method);
                return;
            case "CosineSimilarity":
                this.CheckCosine(context, method);
                return;
            case "AddMemoryCache":
            case "AddStackExchangeRedisCache":
            case "AddFusionCache":
            case "WithSystemTextJsonSerializer":
                this.CheckManagedCacheWiring(context, method);
                return;
            case "ReadAsStream":
            case "ReadAsStreamAsync":
            case "ReadAsByteArrayAsync":
            case "ReadAsStringAsync":
                this.CheckHttpContent(context, method);
                return;
            case "ReadFromJsonAsync":
            case "ReadFromJsonAsAsyncEnumerable":
            case "GetStringAsync":
            case "GetByteArrayAsync":
            case "GetStreamAsync":
            case "GetFromJsonAsync":
            case "GetFromJsonAsAsyncEnumerable":
            case "DeleteFromJsonAsync":
                this.CheckHttpShortcut(context, method);
                return;
        }
    }

    /// <summary>Checks one property read: the shared array pool and the body reader of an HTTP request.</summary>
    /// <param name="context">The operation context of an <see cref="IPropertyReferenceOperation"/>.</param>
    public void CheckPropertyReference(OperationAnalysisContext context)
    {
        var reference = (IPropertyReferenceOperation)context.Operation;
        var property = reference.Property;
        if (property.Name == "Shared")
        {
            this.CheckSharedPool(context, reference);
            return;
        }

        if (this.checksHttpBody && property.Name == "BodyReader" && BoundedBufferNames.IsHttpRequest(property.ContainingType))
        {
            this.ReportHttpBody(context, "HttpRequest.BodyReader");
        }
    }

    /// <summary>Checks one object creation: a BitFaster cache type, raw MemoryCache, or raw FusionCache.</summary>
    /// <param name="context">The operation context of an <see cref="IObjectCreationOperation"/>.</param>
    public void CheckObjectCreation(OperationAnalysisContext context)
    {
        var created = ((IObjectCreationOperation)context.Operation).Type;
        if (BoundedBufferNames.IsCachePackageType(created) && !IsOwner(context, this.cacheOwners))
        {
            this.ReportBuffer(
                context,
                context.Operation.Syntax.GetLocation(),
                "new " + created?.ToDisplayString(SymbolDisplayFormat.MinimallyQualifiedFormat),
                CacheDropIn);
            return;
        }

        if (BoundedBufferNames.IsRawMemoryOrFusionCache(created) && !IsOwner(context, this.fusionCacheOwners))
        {
            this.ReportBuffer(
                context,
                context.Operation.Syntax.GetLocation(),
                "new " + created?.ToDisplayString(SymbolDisplayFormat.MinimallyQualifiedFormat),
                ManagedCacheDropIn);
        }
    }

    /// <summary>Checks one declared type: a class or struct that brings its own <c>IBufferWriter&lt;byte&gt;</c>.</summary>
    /// <param name="context">The symbol context of an <see cref="INamedTypeSymbol"/>.</param>
    public void CheckNamedType(SymbolAnalysisContext context)
    {
        var type = (INamedTypeSymbol)context.Symbol;
        if (type.TypeKind is not (TypeKind.Class or TypeKind.Struct)
            || !ImplementsByteWriter(type, context.Compilation)
            || ImplementsByteWriter(type.BaseType, context.Compilation)
            || TypeNames.EnclosingIn(type, this.bufferWriterOwners) is not null)
        {
            return;
        }

        this.reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.BoundedBufferAndArrayPool,
            RoslynSymbols.SourceLocationOrNone(type),
            type.Name + " : IBufferWriter<byte>",
            type.ContainingType?.Name ?? type.ContainingNamespace?.ToDisplayString() ?? type.Name,
            BufferWriterDropIn);
    }

    /// <summary>Checks one declared field for a Ring 1 <c>[ThreadStatic]</c>/<c>ThreadLocal&lt;T&gt;</c> memoization field or unbounded static <c>ConcurrentDictionary</c> type/string cache.</summary>
    /// <param name="context">The symbol context of an <see cref="IFieldSymbol"/>.</param>
    public void CheckField(SymbolAnalysisContext context)
    {
        if (!this.checksHttpBody)
        {
            return;
        }

        var field = (IFieldSymbol)context.Symbol;
        if (this.threadScratchOwners.Count > 0)
        {
            this.CheckThreadScratchField(context, field, field);
        }

        this.CheckStaticConcurrentMap(context, field, field);
    }

    /// <summary>Checks auto-property backing fields for <c>[field: ThreadStatic]</c>, <c>ThreadLocal&lt;T&gt;</c>, or static <c>ConcurrentDictionary</c> type/string caches.</summary>
    /// <param name="context">The symbol context of an <see cref="IPropertySymbol"/>.</param>
    public void CheckProperty(SymbolAnalysisContext context)
    {
        if (!this.checksHttpBody)
        {
            return;
        }

        var property = (IPropertySymbol)context.Symbol;
        if (!property.IsStatic && !IsThreadLocalType(property.Type))
        {
            return;
        }

        foreach (var member in property.ContainingType.GetMembers())
        {
            if (member is not IFieldSymbol backing || !SymbolEqualityComparer.Default.Equals(backing.AssociatedSymbol, property))
            {
                continue;
            }

            if (this.threadScratchOwners.Count > 0)
            {
                this.CheckThreadScratchField(context, backing, property);
            }

            this.CheckStaticConcurrentMap(context, backing, property);
            return;
        }
    }

    private void CheckStaticConcurrentMap(SymbolAnalysisContext context, IFieldSymbol field, ISymbol declared)
    {
        if (!field.IsStatic
            || !BoundedBufferNames.IsConcurrentDictionary(field.Type)
            || field.Type is not INamedTypeSymbol { TypeArguments.Length: 2 } mapType
            || !HasTypeOrStringMapKey(mapType.TypeArguments[0]))
        {
            return;
        }

        if (TypeNames.EnclosingIn(declared, this.staticMapOwners) is not null
            || TypeNames.EnclosingIn(declared, this.cacheOwners) is not null)
        {
            return;
        }

        string keyDisplay = mapType.TypeArguments[0].ToDisplayString(SymbolDisplayFormat.MinimallyQualifiedFormat);
        this.reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.BoundedBufferAndArrayPool,
            RoslynSymbols.SourceLocationOrNone(declared),
            "static ConcurrentDictionary<" + keyDisplay + ", ...> '" + declared.Name + "'",
            Place(declared),
            StaticMapDropIn);
    }

    private static bool HasTypeOrStringMapKey(ITypeSymbol type)
    {
        if (type.SpecialType == SpecialType.System_String || RoslynSymbols.HasFullName(type, "System.Type"))
        {
            return true;
        }

        if (!type.IsTupleType || type is not INamedTypeSymbol tuple)
        {
            return false;
        }

        foreach (var element in tuple.TupleElements)
        {
            if (HasTypeOrStringMapKey(element.Type))
            {
                return true;
            }
        }

        return false;
    }

    private void CheckThreadScratchField(SymbolAnalysisContext context, IFieldSymbol field, ISymbol declared)
    {
        bool isThreadLocal = IsThreadLocalType(field.Type);
        bool isThreadStatic = field.IsStatic && HasThreadStaticAttribute(field);
        if (!isThreadLocal && !isThreadStatic)
        {
            return;
        }

        if (TypeNames.EnclosingIn(declared, this.threadScratchOwners) is not null)
        {
            return;
        }

        if (!isThreadLocal && !IsMemoizationType(field.Type) && IsPermittedNonMemoThreadStatic(field))
        {
            return;
        }

        string label = isThreadLocal
            ? "ThreadLocal<T> field '" + declared.Name + "'"
            : "[ThreadStatic] field '" + declared.Name + "'";
        this.reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.BoundedBufferAndArrayPool,
            RoslynSymbols.SourceLocationOrNone(declared),
            label,
            Place(declared),
            ThreadScratchDropIn);
    }

    private static bool IsThreadLocalType(ITypeSymbol type) =>
        type is INamedTypeSymbol { IsGenericType: true } named
        && TypeNames.FullName(named.OriginalDefinition) == "System.Threading.ThreadLocal`1";

    private static bool HasThreadStaticAttribute(IFieldSymbol field)
    {
        foreach (var attribute in field.GetAttributes())
        {
            if (attribute.AttributeClass is { } attrClass
                && TypeNames.FullName(attrClass) == "System.ThreadStaticAttribute")
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsPermittedNonMemoThreadStatic(IFieldSymbol field)
    {
        if (field.Type.IsUnmanagedType)
        {
            return true;
        }

        for (var current = field.ContainingType; current is not null; current = current.ContainingType)
        {
            if (HasResourcePrimitiveAttribute(current))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasResourcePrimitiveAttribute(INamedTypeSymbol type)
    {
        foreach (var attribute in type.GetAttributes())
        {
            if (attribute.AttributeClass is { Name: "ResourcePrimitiveAttribute" })
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsMemoizationType(ITypeSymbol type)
    {
        if (type.IsTupleType || type.SpecialType == SpecialType.System_String)
        {
            return true;
        }

        if (type is not INamedTypeSymbol named)
        {
            return false;
        }

        string name = named.OriginalDefinition.Name;
        if (name is "Dictionary" or "ConcurrentDictionary" or "HashSet" or "FrozenSet" or "FrozenDictionary"
            or "ImmutableDictionary" or "ImmutableHashSet" or "ConditionalWeakTable" or "ICache"
            or "List" or "Queue" or "Stack" or "KeyValuePair" or "ValueTuple" or "JsonElement" or "JsonDocument")
        {
            return true;
        }

        foreach (var argument in named.TypeArguments)
        {
            if (IsMemoizationType(argument))
            {
                return true;
            }
        }

        return false;
    }

    private static HashSet<string> Owners(RuleScope scope, string list) => new(scope.List(list), StringComparer.Ordinal);

    private static bool ImplementsByteWriter(INamedTypeSymbol? type, Compilation compilation)
    {
        if (type is null)
        {
            return false;
        }

        foreach (var contract in type.AllInterfaces)
        {
            if (BoundedBufferNames.IsBufferWriter(contract) && AdmitsByte(contract.TypeArguments.FirstOrDefault(), compilation))
            {
                return true;
            }
        }

        return false;
    }

    private static bool AdmitsByte(ITypeSymbol? element, Compilation compilation)
    {
        if (element is not ITypeParameterSymbol parameter)
        {
            return element?.SpecialType == SpecialType.System_Byte;
        }

        if (parameter.HasReferenceTypeConstraint)
        {
            return false;
        }

        var bytes = compilation.GetSpecialType(SpecialType.System_Byte);
        foreach (var constraint in parameter.ConstraintTypes)
        {
            var bound = Substitute(constraint, parameter, bytes);
            if (compilation.ClassifyCommonConversion(bytes, bound) is not { IsImplicit: true, IsUserDefined: false })
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>Test a self constraint such as IComparable&lt;T&gt; with the actual element type.</summary>
    private static ITypeSymbol Substitute(ITypeSymbol constraint, ITypeParameterSymbol parameter, ITypeSymbol element)
    {
        if (SymbolEqualityComparer.Default.Equals(constraint, parameter))
        {
            return element;
        }

        if (constraint is not INamedTypeSymbol { Arity: > 0 } generic)
        {
            return constraint;
        }

        var arguments = generic.TypeArguments.ToArray();
        for (var index = 0; index < arguments.Length; index++)
        {
            arguments[index] = Substitute(arguments[index], parameter, element);
        }

        return generic.ConstructedFrom.Construct(arguments);
    }

    private static string PoolText(INamedTypeSymbol pool) => pool.ToDisplayString(SymbolDisplayFormat.MinimallyQualifiedFormat);

    private static bool IsShared(IOperation? instance) =>
        RoslynUnwrap.AllConversions(instance) is IPropertyReferenceOperation { Property.Name: "Shared" };

    private static bool IsReceiverOfPoolCall(IPropertyReferenceOperation reference) => RoslynUnwrap.FirstConsumingParent(reference) switch
    {
        IInvocationOperation { TargetMethod.Name: "Rent" or "Return" } call => IsShared(call.Instance),
        IMethodReferenceOperation { Method.Name: "Rent" or "Return" } group => IsShared(group.Instance),
        _ => false,
    };

    private static IOperation? FirstArgument(IInvocationOperation invocation)
    {
        foreach (var argument in invocation.Arguments)
        {
            if (argument.Parameter is { Ordinal: 0 })
            {
                return argument.Value;
            }
        }

        return null;
    }

    private static string Place(ISymbol? containing) =>
        (containing as INamedTypeSymbol)?.Name ?? containing?.ContainingType?.Name ?? "caller";

    private static bool IsOwner(OperationAnalysisContext context, HashSet<string> owners) =>
        TypeNames.EnclosingIn(context.ContainingSymbol, owners) is not null;

    private void CheckPoolCall(OperationAnalysisContext context, IMethodSymbol method, IOperation? instance)
    {
        if (!BoundedBufferNames.IsArrayPool(method.ContainingType) || IsOwner(context, this.arrayPoolOwners))
        {
            return;
        }

        this.ReportBuffer(context, context.Operation.Syntax.GetLocation(), PoolText(method.ContainingType) + (IsShared(instance) ? ".Shared." : ".") + method.Name, ArrayPoolDropIn);
    }

    private void CheckPoolCreate(OperationAnalysisContext context, IMethodSymbol method)
    {
        if (!method.IsStatic || !BoundedBufferNames.IsArrayPool(method.ContainingType) || IsOwner(context, this.arrayPoolOwners))
        {
            return;
        }

        this.ReportBuffer(context, context.Operation.Syntax.GetLocation(), PoolText(method.ContainingType) + ".Create", ArrayPoolDropIn);
    }

    private void CheckSharedPool(OperationAnalysisContext context, IPropertyReferenceOperation reference)
    {
        var pool = reference.Property.ContainingType;
        if (!BoundedBufferNames.IsArrayPool(pool) || IsReceiverOfPoolCall(reference) || IsOwner(context, this.arrayPoolOwners))
        {
            return;
        }

        this.ReportBuffer(context, reference.Syntax.GetLocation(), PoolText(pool) + ".Shared", ArrayPoolDropIn);
    }

    private void CheckCreate(OperationAnalysisContext context, IInvocationOperation invocation, IMethodSymbol method)
    {
        if (!method.IsStatic)
        {
            return;
        }

        if (BoundedBufferNames.IsArrayPool(method.ContainingType))
        {
            this.CheckPoolCreate(context, method);
            return;
        }

        if (BoundedBufferNames.IsSha256(method.ContainingType))
        {
            this.CheckHashCreation(context, invocation, "SHA256.Create");
        }
    }

    private void CheckIncrementalHash(OperationAnalysisContext context, IInvocationOperation invocation, IMethodSymbol method)
    {
        if (!method.IsStatic
            || !BoundedBufferNames.IsIncrementalHash(method.ContainingType)
            || RoslynUnwrap.AllConversions(FirstArgument(invocation)) is not IPropertyReferenceOperation { Property: { Name: "SHA256" } algorithm }
            || !BoundedBufferNames.IsHashAlgorithmName(algorithm.ContainingType))
        {
            return;
        }

        this.CheckHashCreation(context, invocation, "IncrementalHash.CreateHash(HashAlgorithmName.SHA256)");
    }

    private void CheckHashCreation(OperationAnalysisContext context, IInvocationOperation invocation, string text)
    {
        if (IsOwner(context, this.utf8HashOwners) || !BoundedBufferShapes.ConvertsText(BoundedBufferShapes.Root(invocation)))
        {
            return;
        }

        this.ReportBuffer(context, invocation.Syntax.GetLocation(), text + OverTextConversion, Utf8HashDropIn);
    }

    private void CheckByteDigest(OperationAnalysisContext context, IInvocationOperation invocation, IMethodSymbol method)
    {
        if (!BoundedBufferNames.IsByteDigest(method) || IsOwner(context, this.utf8HashOwners))
        {
            return;
        }

        var firstArg = FirstArgument(invocation);
        var name = method.ContainingType.Name + "." + method.Name;
        if (BoundedBufferShapes.IsTextBytes(firstArg, allocatedUtf8Only: true))
        {
            this.ReportBuffer(context, invocation.Syntax.GetLocation(), name + OverTextConversion, Utf8HashDropIn);
            return;
        }

        if (!BoundedBufferNames.IsGeneratorPolyfillDigest(method)
            && BoundedBufferShapes.IsSerializedJsonDigestBytes(firstArg))
        {
            this.ReportBuffer(context, invocation.Syntax.GetLocation(), name + OverJsonUtf8Bytes, PooledJsonDigestDropIn);
        }
    }

    private void CheckHashData(OperationAnalysisContext context, IInvocationOperation invocation, IMethodSymbol method)
    {
        if (!method.IsStatic
            || !BoundedBufferNames.IsSha256(method.ContainingType)
            || IsOwner(context, this.utf8HashOwners))
        {
            return;
        }

        var firstArg = FirstArgument(invocation);
        if (BoundedBufferShapes.IsTextBytes(firstArg))
        {
            this.ReportBuffer(context, invocation.Syntax.GetLocation(), "SHA256." + method.Name + OverTextConversion, Utf8HashDropIn);
            return;
        }

        if (BoundedBufferShapes.IsSerializedJsonDigestBytes(firstArg))
        {
            this.ReportBuffer(context, invocation.Syntax.GetLocation(), "SHA256." + method.Name + OverJsonUtf8Bytes, PooledJsonDigestDropIn);
        }
    }

    private void CheckComputeHash(OperationAnalysisContext context, IInvocationOperation invocation)
    {
        var receiver = RoslynUnwrap.AllConversions(invocation.Instance);
        if (!BoundedBufferNames.IsSha256(receiver?.Type)
            || IsOwner(context, this.utf8HashOwners)
            || !BoundedBufferShapes.IsTextBytes(FirstArgument(invocation))
            || (receiver is ILocalReferenceOperation && BoundedBufferShapes.CreatesSha256(BoundedBufferShapes.Root(invocation))))
        {
            return;
        }

        this.ReportBuffer(context, invocation.Syntax.GetLocation(), "SHA256." + invocation.TargetMethod.Name + OverTextConversion, Utf8HashDropIn);
    }

    private void CheckCosine(OperationAnalysisContext context, IMethodSymbol method)
    {
        if (!BoundedBufferNames.IsTensorPrimitives(method.ContainingType) || IsOwner(context, this.cosineOwners))
        {
            return;
        }

        this.ReportBuffer(context, context.Operation.Syntax.GetLocation(), "TensorPrimitives.CosineSimilarity", CosineDropIn);
    }

    private void CheckManagedCacheWiring(OperationAnalysisContext context, IMethodSymbol method)
    {
        if (!BoundedBufferNames.IsRawManagedCacheWiring(method) || IsOwner(context, this.fusionCacheOwners))
        {
            return;
        }

        var symbol = (method.ContainingType?.Name ?? string.Empty) + "." + method.Name;
        this.ReportBuffer(context, context.Operation.Syntax.GetLocation(), symbol, ManagedCacheDropIn);
    }

    private void CheckReadLoop(OperationAnalysisContext context, IInvocationOperation invocation, IMethodSymbol method)
    {
        if (BoundedBufferNames.IsStreamRead(method))
        {
            this.CheckStreamLoop(context, invocation, method);
            return;
        }

        if (BoundedBufferNames.IsPipeRead(method))
        {
            this.CheckPipeLoop(context, invocation, method);
        }
    }

    private void CheckStreamLoop(OperationAnalysisContext context, IInvocationOperation invocation, IMethodSymbol method)
    {
        var loop = BoundedBufferShapes.OutermostLoop(invocation);
        if (loop is null
            || IsOwner(context, this.streamGrowthOwners)
            || !BoundedBufferShapes.IsFirstRead(loop, invocation, static candidate => BoundedBufferNames.IsStreamRead(candidate)))
        {
            return;
        }

        var growth = BoundedBufferShapes.GrowthOf(loop, this.streamGrowthOwners, context.Compilation, context.CancellationToken);
        if (growth is null)
        {
            return;
        }

        this.ReportBuffer(context, loop.Syntax.GetFirstToken().GetLocation(), "Stream." + method.Name + " loop that grows its buffer with " + growth, StreamGrowthDropIn);
    }

    private void CheckPipeLoop(OperationAnalysisContext context, IInvocationOperation invocation, IMethodSymbol method)
    {
        var loop = BoundedBufferShapes.OutermostLoop(invocation);
        if (loop is null
            || IsOwner(context, this.pipeFramingOwners)
            || !BoundedBufferShapes.IsFirstRead(loop, invocation, static candidate => BoundedBufferNames.IsPipeRead(candidate)))
        {
            return;
        }

        var framing = BoundedBufferShapes.NewlineFramingOf(loop, this.pipeFramingOwners, context.Compilation, context.CancellationToken);
        if (framing is null)
        {
            return;
        }

        this.ReportBuffer(context, loop.Syntax.GetFirstToken().GetLocation(), "PipeReader." + method.Name + " loop that frames on " + framing, PipeFramingDropIn);
    }

    private void CheckHttpContent(OperationAnalysisContext context, IMethodSymbol method)
    {
        if (!this.checksHttpBody || !BoundedBufferNames.IsHttpContent(method.ContainingType))
        {
            return;
        }

        this.ReportHttpBody(context, "HttpContent." + method.Name);
    }

    private void CheckHttpShortcut(OperationAnalysisContext context, IMethodSymbol method)
    {
        if (!this.checksHttpBody || !BoundedBufferNames.IsHttpBodyShortcut(method))
        {
            return;
        }

        this.ReportHttpBody(context, (method.ContainingType.Name == "HttpContentJsonExtensions" ? "HttpContent." : "HttpClient.") + method.Name);
    }

    private void ReportBuffer(OperationAnalysisContext context, Location location, string symbol, string dropIn) =>
        this.reporter.Report(context.ReportDiagnostic, BfiCatalog.BoundedBufferAndArrayPool, location, symbol, Place(context.ContainingSymbol), dropIn);

    private void ReportHttpBody(OperationAnalysisContext context, string symbol)
    {
        if (IsOwner(context, this.httpBodyOwners))
        {
            return;
        }

        this.reporter.Report(context.ReportDiagnostic, BfiCatalog.RawHttpBoundary, context.Operation.Syntax.GetLocation(), symbol, Place(context.ContainingSymbol), HttpBodyDropIn);
    }
}
