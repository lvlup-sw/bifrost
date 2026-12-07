using System.Collections;
using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;

namespace Strategos.Ontology.MCP.Internal;

/// <summary>
/// Caches compiled CLR property getters while preserving dictionary-backed polyglot fallbacks (INV-8).
/// </summary>
internal static class CompiledPropertyAccessorCache
{
    private static readonly ConcurrentDictionary<(Type Type, string PropertyName), Func<object, object?>?> Accessors = new();

    [RequiresUnreferencedCode("Reflects over the target CLR type once per (Type, PropertyName) pair.")]
    public static Func<object, object?>? GetClrAccessor(Type targetType, string propertyName) =>
        Accessors.GetOrAdd((targetType, propertyName), static key => BuildClrAccessor(key.Type, key.PropertyName));

    [UnconditionalSuppressMessage(
        "Trimming",
        "IL2026:Members annotated with 'RequiresUnreferencedCodeAttribute' require dynamic access",
        Justification = "Callers in MCP tools retain ontology CLR types via the OntologyGraph and IObjectSetProvider.")]
    public static bool TryReadValue(object instance, string propertyName, out object? value)
    {
        if (instance is IReadOnlyDictionary<string, object?> readOnlyDict)
        {
            if (readOnlyDict.TryGetValue(propertyName, out value))
            {
                return true;
            }

            if (instance.GetType() == typeof(Dictionary<string, object?>))
            {
                return false;
            }
        }
        else if (instance is IDictionary<string, object?> dict)
        {
            if (dict.TryGetValue(propertyName, out value))
            {
                return true;
            }
        }
        else if (instance is IDictionary untypedDict)
        {
            if (untypedDict.Contains(propertyName))
            {
                value = untypedDict[propertyName];
                return true;
            }
        }

        var accessor = GetClrAccessor(instance.GetType(), propertyName);
        if (accessor is null)
        {
            value = null;
            return false;
        }

        value = accessor(instance);
        return true;
    }

    public static string? ExtractStringProperty(object? instance, string propertyName)
    {
        if (instance is null)
        {
            return null;
        }

        if (!TryReadValue(instance, propertyName, out var raw) || raw is null)
        {
            return null;
        }

        return raw as string ?? raw.ToString();
    }

    [RequiresUnreferencedCode("Reflects over targetType to compile a typed property getter delegate.")]
    private static Func<object, object?>? BuildClrAccessor(Type targetType, string propertyName)
    {
        if (targetType == typeof(object) || targetType == typeof(Dictionary<string, object?>))
        {
            return null;
        }

        var property = ResolveProperty(targetType, propertyName);
        if (property is null
            || property.GetIndexParameters().Length > 0
            || property.GetMethod is not { IsPublic: true })
        {
            return null;
        }

        if (IsDictionaryLikeType(targetType)
            && (IsFrameworkCollectionDeclaringType(property.DeclaringType)
                || IsDictionaryInterfaceGetter(targetType, property.GetMethod)))
        {
            return null;
        }

        var instanceParam = Expression.Parameter(typeof(object), "instance");
        var typedInstance = targetType.IsValueType
            ? Expression.Unbox(instanceParam, targetType)
            : Expression.Convert(instanceParam, targetType);
        var propertyAccess = Expression.Property(typedInstance, property);
        var boxedResult = property.PropertyType.IsValueType
            ? Expression.Convert(propertyAccess, typeof(object))
            : Expression.TypeAs(propertyAccess, typeof(object));

        return Expression.Lambda<Func<object, object?>>(boxedResult, instanceParam).Compile();
    }

    [RequiresUnreferencedCode("Reflects over targetType hierarchy to locate a public instance property.")]
    private static PropertyInfo? ResolveProperty(Type targetType, string propertyName)
    {
        if (targetType.IsInterface)
        {
            return targetType.GetProperty(propertyName, BindingFlags.Public | BindingFlags.Instance);
        }

        for (var current = targetType; current is not null && current != typeof(object); current = current.BaseType)
        {
            var declared = current.GetProperty(
                propertyName,
                BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly);
            if (declared is not null)
            {
                return declared;
            }
        }

        return null;
    }

    [RequiresUnreferencedCode("Inspects implemented interfaces to detect dictionary-like types.")]
    private static bool IsDictionaryLikeType(Type type)
    {
        if (typeof(IDictionary).IsAssignableFrom(type))
        {
            return true;
        }

        if (type.IsInterface && IsGenericDictionaryInterface(type))
        {
            return true;
        }

        var interfaces = type.GetInterfaces();
        for (var i = 0; i < interfaces.Length; i++)
        {
            if (IsGenericDictionaryInterface(interfaces[i]))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsGenericDictionaryInterface(Type iface)
    {
        if (!iface.IsGenericType)
        {
            return false;
        }

        var genericDef = iface.GetGenericTypeDefinition();
        return genericDef == typeof(IDictionary<,>) || genericDef == typeof(IReadOnlyDictionary<,>);
    }

    private static bool IsGenericDictionaryOrCollectionInterface(Type iface)
    {
        if (iface == typeof(IDictionary) || iface == typeof(ICollection))
        {
            return true;
        }

        if (!iface.IsGenericType)
        {
            return false;
        }

        var genericDef = iface.GetGenericTypeDefinition();
        return genericDef == typeof(IDictionary<,>)
            || genericDef == typeof(IReadOnlyDictionary<,>)
            || genericDef == typeof(ICollection<>)
            || genericDef == typeof(IReadOnlyCollection<>);
    }

    private static bool IsFrameworkCollectionDeclaringType(Type? declaringType) =>
        declaringType?.Namespace is { } ns
        && (string.Equals(ns, "System.Collections", StringComparison.Ordinal)
            || ns.StartsWith("System.Collections.", StringComparison.Ordinal));

    [RequiresUnreferencedCode("Inspects interface method maps to exclude intrinsic dictionary/collection getters.")]
    private static bool IsDictionaryInterfaceGetter(Type targetType, MethodInfo getter)
    {
        if (targetType.IsInterface)
        {
            return IsGenericDictionaryOrCollectionInterface(targetType);
        }

        var interfaces = targetType.GetInterfaces();
        for (var i = 0; i < interfaces.Length; i++)
        {
            var iface = interfaces[i];
            if (!IsGenericDictionaryOrCollectionInterface(iface))
            {
                continue;
            }

            var map = targetType.GetInterfaceMap(iface);
            for (var m = 0; m < map.TargetMethods.Length; m++)
            {
                if (map.TargetMethods[m] == getter)
                {
                    return true;
                }
            }
        }

        return false;
    }
}
