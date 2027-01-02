using System.Collections;
using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;

namespace Bifrost.Ontology.MCP.Internal;

/// <summary>
/// Caches compiled CLR property getters per <see cref="Type"/> without unbounded negative caching of arbitrary property names,
/// while preserving dictionary-backed polyglot fallbacks (INV-8).
/// </summary>
internal static class CompiledPropertyAccessorCache
{
    private static readonly ConditionalWeakTable<Type, FrozenDictionary<string, Func<object, object?>>> AccessorsByType = new();

    [RequiresUnreferencedCode("Reflects over the target CLR type once per Type.")]
    public static Func<object, object?>? GetClrAccessor(Type targetType, string propertyName) =>
        AccessorsByType.GetValue(targetType, BuildTypeAccessors).TryGetValue(propertyName, out var accessor)
            ? accessor
            : null;

    [UnconditionalSuppressMessage(
        "Trimming",
        "IL2026:Members annotated with 'RequiresUnreferencedCodeAttribute' require dynamic access",
        Justification = "Callers in MCP tools retain ontology CLR types via the OntologyGraph and IObjectSetProvider.")]
    public static bool TryReadValue(object instance, string propertyName, out object? value)
    {
        if (TryReadFromDictionary(instance, propertyName, out value, out bool handled))
        {
            return handled;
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
        if (instance is null || !TryReadValue(instance, propertyName, out var raw) || raw is null)
        {
            return null;
        }

        return raw as string ?? raw.ToString();
    }

    private static bool TryReadFromDictionary(object instance, string propertyName, out object? value, out bool found)
    {
        if (instance is IReadOnlyDictionary<string, object?> readOnlyDict)
        {
            if (readOnlyDict.TryGetValue(propertyName, out value))
            {
                found = true;
                return true;
            }

            if (instance.GetType() == typeof(Dictionary<string, object?>))
            {
                found = false;
                return true;
            }
        }

        if (instance is IDictionary<string, object?> dict && dict.TryGetValue(propertyName, out value))
        {
            found = true;
            return true;
        }

        if (instance is IDictionary untypedDict && untypedDict.Contains(propertyName))
        {
            value = untypedDict[propertyName];
            found = true;
            return true;
        }

        value = null;
        found = false;
        return false;
    }

    [RequiresUnreferencedCode("Reflects over targetType hierarchy once to compile all readable public instance property getters.")]
    private static FrozenDictionary<string, Func<object, object?>> BuildTypeAccessors(Type targetType)
    {
        if (targetType == typeof(object) || targetType == typeof(Dictionary<string, object?>))
        {
            return FrozenDictionary<string, Func<object, object?>>.Empty;
        }

        bool isDictionaryLike = IsDictionaryLikeType(targetType);
        var map = new Dictionary<string, Func<object, object?>>(StringComparer.Ordinal);
        if (targetType.IsInterface)
        {
            PopulateDeclaredAccessors(targetType, targetType, isDictionaryLike, BindingFlags.Public | BindingFlags.Instance, map);
            return ToFrozenOrEmpty(map);
        }

        for (var current = targetType; current is not null && current != typeof(object); current = current.BaseType)
        {
            PopulateDeclaredAccessors(
                targetType,
                current,
                isDictionaryLike,
                BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly,
                map);
        }

        return ToFrozenOrEmpty(map);
    }

    private static FrozenDictionary<string, Func<object, object?>> ToFrozenOrEmpty(Dictionary<string, Func<object, object?>> map) =>
        map.Count == 0
            ? FrozenDictionary<string, Func<object, object?>>.Empty
            : map.ToFrozenDictionary(StringComparer.Ordinal);

    [RequiresUnreferencedCode("Reflects over declared properties to compile typed property getter delegates.")]
    private static void PopulateDeclaredAccessors(
        Type targetType,
        Type declaringView,
        bool isDictionaryLike,
        BindingFlags flags,
        Dictionary<string, Func<object, object?>> destination)
    {
        var properties = declaringView.GetProperties(flags);
        var seenNamesOnLevel = new HashSet<string>(StringComparer.Ordinal);
        var acceptedOnLevel = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < properties.Length; i++)
        {
            var property = properties[i];
            if (!seenNamesOnLevel.Add(property.Name))
            {
                _ = acceptedOnLevel.Remove(property.Name) && destination.Remove(property.Name);
                continue;
            }

            if (destination.ContainsKey(property.Name))
            {
                continue;
            }

            var compiled = TryCompilePropertyAccessor(targetType, property, isDictionaryLike);
            if (compiled is null)
            {
                continue;
            }

            destination[property.Name] = compiled;
            acceptedOnLevel.Add(property.Name);
        }
    }

    [RequiresUnreferencedCode("Compiles an expression tree for a validated public instance property.")]
    private static Func<object, object?>? TryCompilePropertyAccessor(Type targetType, PropertyInfo property, bool isDictionaryLike)
    {
        if (property.GetIndexParameters().Length > 0
            || property.GetMethod is not { IsPublic: true } getter
            || property.PropertyType.IsByRefLike
            || property.PropertyType.IsPointer)
        {
            return null;
        }

        if (isDictionaryLike
            && (IsFrameworkCollectionDeclaringType(property.DeclaringType)
                || IsDictionaryInterfaceGetter(targetType, getter)))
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

    private static bool IsGenericDictionaryInterface(Type iface) =>
        iface.IsGenericType
        && (iface.GetGenericTypeDefinition() == typeof(IDictionary<,>)
            || iface.GetGenericTypeDefinition() == typeof(IReadOnlyDictionary<,>));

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
            if (IsGenericDictionaryOrCollectionInterface(iface)
                && MapTargetsGetter(targetType.GetInterfaceMap(iface), getter))
            {
                return true;
            }
        }

        return false;
    }

    private static bool MapTargetsGetter(InterfaceMapping map, MethodInfo getter)
    {
        for (var m = 0; m < map.TargetMethods.Length; m++)
        {
            if (map.TargetMethods[m] == getter)
            {
                return true;
            }
        }

        return false;
    }
}
