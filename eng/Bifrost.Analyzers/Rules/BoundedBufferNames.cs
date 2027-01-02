// =============================================================================
// <copyright file="BoundedBufferNames.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.CodeAnalysis;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// Recognizes the framework and package types that <see cref="BoundedBufferAndArrayPoolRule"/> bans, by the resolved symbol's
/// metadata name and namespace. The comparison walks the namespace chain and allocates nothing, so it is safe on
/// every invocation of a compilation. A derived type counts as its base: <c>FileStream.ReadAsync</c> is a
/// <c>Stream</c> read, and a custom pool that derives from <c>ArrayPool&lt;T&gt;</c> is an array pool.
/// </summary>
internal static class BoundedBufferNames
{
    private static readonly string[] BifrostBuffers = { "Bifrost", "Buffers" };

    private static readonly string[] BifrostServices = { "Bifrost", "Services" };

    private static readonly string[] GeneratorModel = { "Bifrost", "Generators", "ServiceModel" };

    private static readonly string[] SystemBuffers = { "System", "Buffers" };

    private static readonly string[] SystemCollectionsConcurrent = { "System", "Collections", "Concurrent" };

    private static readonly string[] SystemIo = { "System", "IO" };

    private static readonly string[] SystemIoPipelines = { "System", "IO", "Pipelines" };

    private static readonly string[] SystemText = { "System", "Text" };

    private static readonly string[] SystemTextJson = { "System", "Text", "Json" };

    private static readonly string[] SystemCryptography = { "System", "Security", "Cryptography" };

    private static readonly string[] SystemNumericsTensors = { "System", "Numerics", "Tensors" };

    private static readonly string[] SystemNetHttp = { "System", "Net", "Http" };

    private static readonly string[] SystemNetHttpJson = { "System", "Net", "Http", "Json" };

    private static readonly string[] AspNetCoreHttp = { "Microsoft", "AspNetCore", "Http" };

    private static readonly string[] ExtensionsCachingMemory = { "Microsoft", "Extensions", "Caching", "Memory" };

    private static readonly string[] ExtensionsDependencyInjection = { "Microsoft", "Extensions", "DependencyInjection" };

    private static readonly string[] FusionCaching = { "ZiggyCreatures", "Caching", "Fusion" };

    /// <summary>Tells whether a type is <c>System.Buffers.ArrayPool&lt;T&gt;</c> or derives from it.</summary>
    /// <param name="type">The type that declares the member in use.</param>
    /// <returns><see langword="true"/> for an array pool.</returns>
    public static bool IsArrayPool(ITypeSymbol? type) => DerivesFrom(type, "ArrayPool`1", SystemBuffers);

    /// <summary>Tells whether a type is <c>System.Collections.Concurrent.ConcurrentDictionary&lt;TKey, TValue&gt;</c>.</summary>
    /// <param name="type">The field or property type.</param>
    /// <returns><see langword="true"/> for ConcurrentDictionary.</returns>
    public static bool IsConcurrentDictionary(ITypeSymbol? type) =>
        type is INamedTypeSymbol { Arity: 2 } named && Is(named, "ConcurrentDictionary`2", SystemCollectionsConcurrent);

    /// <summary>Tells whether an interface is <c>System.Buffers.IBufferWriter&lt;T&gt;</c>.</summary>
    /// <param name="type">The interface.</param>
    /// <returns><see langword="true"/> for the buffer writer interface.</returns>
    public static bool IsBufferWriter(INamedTypeSymbol type) => Is(type, "IBufferWriter`1", SystemBuffers);

    /// <summary>Tells whether a type is <c>System.Text.Encoding</c> or derives from it.</summary>
    /// <param name="type">The type that declares the member in use.</param>
    /// <returns><see langword="true"/> for a text encoding.</returns>
    public static bool IsEncoding(ITypeSymbol? type) => DerivesFrom(type, "Encoding", SystemText);

    /// <summary>Tells whether a type is <c>System.Security.Cryptography.SHA256</c> or derives from it.</summary>
    /// <param name="type">The type that declares the member in use, or the type of a receiver.</param>
    /// <returns><see langword="true"/> for SHA-256.</returns>
    public static bool IsSha256(ITypeSymbol? type) => DerivesFrom(type, "SHA256", SystemCryptography);

    /// <summary>Tells whether a method is a static <c>SHA256.HashData</c>, <c>TryHashData</c>, or <c>HashDataAsync</c> call.</summary>
    /// <param name="method">The invoked method.</param>
    /// <returns><see langword="true"/> for static SHA-256 hash methods.</returns>
    public static bool IsStaticSha256Hash(IMethodSymbol method) =>
        method.IsStatic
        && method.Name is "HashData" or "TryHashData" or "HashDataAsync"
        && IsSha256(method.ContainingType);

    /// <summary>Tells whether a type is <c>System.Security.Cryptography.IncrementalHash</c>.</summary>
    /// <param name="type">The type that declares the member in use.</param>
    /// <returns><see langword="true"/> for the incremental hash.</returns>
    public static bool IsIncrementalHash(ITypeSymbol? type) => Is(type, "IncrementalHash", SystemCryptography);

    /// <summary>Tells whether a type is <c>System.Security.Cryptography.HashAlgorithmName</c>.</summary>
    /// <param name="type">The type that declares the member in use.</param>
    /// <returns><see langword="true"/> for the hash algorithm name.</returns>
    public static bool IsHashAlgorithmName(ITypeSymbol? type) => Is(type, "HashAlgorithmName", SystemCryptography);

    /// <summary>Tells whether a type is <c>System.Numerics.Tensors.TensorPrimitives</c>.</summary>
    /// <param name="type">The type that declares the member in use.</param>
    /// <returns><see langword="true"/> for the tensor primitives.</returns>
    public static bool IsTensorPrimitives(ITypeSymbol? type) => Is(type, "TensorPrimitives", SystemNumericsTensors);

    /// <summary>
    /// Tells whether a type comes from the <c>BitFaster.Caching</c> package: its namespace is
    /// <c>BitFaster.Caching</c> or lies below it, as the caches, their builders and their schedulers do.
    /// </summary>
    /// <param name="type">The type that an expression creates.</param>
    /// <returns><see langword="true"/> for a type of the cache package.</returns>
    public static bool IsCachePackageType(ITypeSymbol? type)
    {
        INamespaceSymbol? second = null;
        var top = type?.ContainingNamespace;
        while (top is { IsGlobalNamespace: false, ContainingNamespace.IsGlobalNamespace: false })
        {
            second = top;
            top = top.ContainingNamespace;
        }

        return top is { Name: "BitFaster", IsGlobalNamespace: false } && second is { Name: "Caching" };
    }

    /// <summary>
    /// Tells whether a type is <c>Microsoft.Extensions.Caching.Memory.MemoryCache</c> or
    /// <c>ZiggyCreatures.Caching.Fusion.FusionCache</c> (or derives from either).
    /// </summary>
    /// <param name="type">The type that an expression creates.</param>
    /// <returns><see langword="true"/> for a raw MemoryCache or FusionCache construction.</returns>
    public static bool IsRawMemoryOrFusionCache(ITypeSymbol? type) =>
        DerivesFrom(type, "MemoryCache", ExtensionsCachingMemory)
        || DerivesFrom(type, "FusionCache", FusionCaching);

    /// <summary>
    /// Tells whether a method is a raw DI registration or serializer bypass for <c>MemoryCache</c>,
    /// <c>StackExchangeRedisCache</c>, or <c>FusionCache</c> (<c>AddMemoryCache</c>,
    /// <c>AddStackExchangeRedisCache</c>, <c>AddFusionCache</c>, or <c>WithSystemTextJsonSerializer</c>).
    /// </summary>
    /// <param name="method">The called or referenced method.</param>
    /// <returns><see langword="true"/> when the method bypasses <c>AddBifrostFusionCache</c>.</returns>
    public static bool IsRawManagedCacheWiring(IMethodSymbol method)
    {
        var owner = method.ContainingType;
        return method.Name switch
        {
            "AddMemoryCache" => Is(owner, "MemoryCacheServiceCollectionExtensions", ExtensionsDependencyInjection),
            "AddStackExchangeRedisCache" => HasNamespace(owner?.ContainingNamespace, ExtensionsDependencyInjection),
            "AddFusionCache" => HasNamespace(owner?.ContainingNamespace, ExtensionsDependencyInjection)
                || HasNamespacePrefix(owner?.ContainingNamespace, FusionCaching),
            "WithSystemTextJsonSerializer" => HasNamespacePrefix(owner?.ContainingNamespace, FusionCaching),
            _ => false,
        };
    }

    /// <summary>Tells whether a method is <c>System.Text.Json.JsonSerializer.SerializeToUtf8Bytes</c>.</summary>
    /// <param name="method">The invoked method.</param>
    /// <returns><see langword="true"/> for <c>JsonSerializer.SerializeToUtf8Bytes</c>.</returns>
    public static bool IsJsonUtf8BytesSerialization(IMethodSymbol method) =>
        method.IsStatic && method.Name == "SerializeToUtf8Bytes" && Is(method.ContainingType, "JsonSerializer", SystemTextJson);

    /// <summary>Tells whether a digest helper is the netstandard2.0 source-generator polyfill.</summary>
    /// <param name="method">The invoked digest method.</param>
    /// <returns><see langword="true"/> for <c>Bifrost.Generators.ServiceModel.PortablePlatform.Sha256Hex</c>.</returns>
    public static bool IsGeneratorPolyfillDigest(IMethodSymbol method) =>
        method.Name == "Sha256Hex" && Is(method.ContainingType, "PortablePlatform", GeneratorModel);

    /// <summary>Tells whether a type is <c>System.Net.Http.HttpContent</c> or derives from it.</summary>
    /// <param name="type">The type that declares the member in use.</param>
    /// <returns><see langword="true"/> for HTTP content.</returns>
    public static bool IsHttpContent(ITypeSymbol? type) => DerivesFrom(type, "HttpContent", SystemNetHttp);

    /// <summary>
    /// Tells whether a method reads a whole HTTP response body in one call: a <c>Get*Async</c> shortcut of
    /// <c>HttpClient</c>, or the JSON extension of <c>HttpContent</c> or <c>HttpClient</c>. The JSON extension of an
    /// ASP.NET Core <c>HttpRequest</c> is another type and is not one of them.
    /// </summary>
    /// <param name="method">The method in use.</param>
    /// <returns><see langword="true"/> for a shortcut that takes no byte limit.</returns>
    public static bool IsHttpBodyShortcut(IMethodSymbol method) => method.Name switch
    {
        "ReadFromJsonAsync" or "ReadFromJsonAsAsyncEnumerable" => Is(method.ContainingType, "HttpContentJsonExtensions", SystemNetHttpJson),
        "GetFromJsonAsync" or "GetFromJsonAsAsyncEnumerable" or "DeleteFromJsonAsync" => Is(method.ContainingType, "HttpClientJsonExtensions", SystemNetHttpJson),
        "GetStringAsync" or "GetByteArrayAsync" or "GetStreamAsync" => DerivesFrom(method.ContainingType, "HttpClient", SystemNetHttp),
        _ => false,
    };

    /// <summary>Tells whether a type is <c>Microsoft.AspNetCore.Http.HttpRequest</c> or derives from it.</summary>
    /// <param name="type">The type that declares the member in use.</param>
    /// <returns><see langword="true"/> for an HTTP request.</returns>
    public static bool IsHttpRequest(ITypeSymbol? type) => DerivesFrom(type, "HttpRequest", AspNetCoreHttp);

    /// <summary>Tells whether a method reads bytes from a <c>System.IO.Stream</c>.</summary>
    /// <param name="method">The invoked method.</param>
    /// <returns><see langword="true"/> for <c>Read</c>, <c>ReadAsync</c>, <c>ReadAtLeast</c>, <c>ReadAtLeastAsync</c> and <c>ReadByte</c>.</returns>
    public static bool IsStreamRead(IMethodSymbol method) =>
        method.Name is "Read" or "ReadAsync" or "ReadAtLeast" or "ReadAtLeastAsync" or "ReadByte"
        && DerivesFrom(method.ContainingType, "Stream", SystemIo);

    /// <summary>Tells whether a method reads a buffer from a <c>System.IO.Pipelines.PipeReader</c>.</summary>
    /// <param name="method">The invoked method.</param>
    /// <returns><see langword="true"/> for <c>ReadAsync</c>, <c>ReadAtLeastAsync</c> and <c>TryRead</c>.</returns>
    public static bool IsPipeRead(IMethodSymbol method) =>
        method.Name is "ReadAsync" or "ReadAtLeastAsync" or "TryRead"
        && DerivesFrom(method.ContainingType, "PipeReader", SystemIoPipelines);

    /// <summary>Tells whether a method converts text to bytes through a <c>System.Text.Encoding</c>.</summary>
    /// <param name="method">The invoked method.</param>
    /// <returns><see langword="true"/> for <c>GetBytes</c> and <c>TryGetBytes</c>.</returns>
    public static bool IsTextConversion(IMethodSymbol method) =>
        method.Name is "GetBytes" or "TryGetBytes" && IsEncoding(method.ContainingType);

    /// <summary>Recognizes the runtime and generator digest helpers that take an existing byte buffer.</summary>
    /// <param name="method">The resolved call, including overload resolution.</param>
    /// <returns>Whether this call accepts bytes instead of UTF-8 text.</returns>
    public static bool IsByteDigest(IMethodSymbol method)
    {
        if (!method.IsStatic || method.Parameters.IsEmpty)
        {
            return false;
        }

        var type = method.ContainingType;
        return method.Name switch
        {
            "Sha256Hex" => method.Parameters.Length == 1
                && (Is(type, "PortablePlatform", BifrostServices) || Is(type, "PortablePlatform", GeneratorModel)),
            "HexLower" or "DeterministicGuid" => method.Parameters.Length == 1
                && Is(type, "Utf8Sha256", BifrostBuffers)
                && IsByteSpanParameter(method.Parameters[0]),
            "WriteDigest" => method.Parameters.Length == 2
                && Is(type, "Utf8Sha256", BifrostBuffers)
                && IsByteSpanParameter(method.Parameters[0]),
            _ => false,
        };
    }

    private static bool IsByteSpanParameter(IParameterSymbol parameter) =>
        parameter.Type is INamedTypeSymbol { TypeArguments.Length: 1 } span
        && span.TypeArguments[0].SpecialType == SpecialType.System_Byte;

    private static bool DerivesFrom(ITypeSymbol? type, string metadataName, string[] spaces)
    {
        for (var current = type; current is not null; current = current.BaseType)
        {
            if (Is(current, metadataName, spaces))
            {
                return true;
            }
        }

        return false;
    }

    private static bool Is(ITypeSymbol? type, string metadataName, string[] spaces) =>
        type is { ContainingType: null }
        && type.OriginalDefinition.MetadataName == metadataName
        && HasNamespace(type.ContainingNamespace, spaces);

    private static bool HasNamespace(INamespaceSymbol? space, string[] spaces)
    {
        for (var index = spaces.Length - 1; index >= 0; index--)
        {
            if (space is null || space.Name != spaces[index])
            {
                return false;
            }

            space = space.ContainingNamespace;
        }

        return space is { IsGlobalNamespace: true };
    }

    private static bool HasNamespacePrefix(INamespaceSymbol? space, string[] prefix)
    {
        for (var current = space; current is { IsGlobalNamespace: false }; current = current.ContainingNamespace)
        {
            if (HasNamespace(current, prefix))
            {
                return true;
            }
        }

        return false;
    }
}
