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
            return readOnlyDict.TryGetValue(propertyName, out value);
        }

        if (instance is IDictionary<string, object?> dict)
        {
            return dict.TryGetValue(propertyName, out value);
        }

        if (instance is IDictionary untypedDict)
        {
            if (untypedDict.Contains(propertyName))
            {
                value = untypedDict[propertyName];
                return true;
            }

            value = null;
            return false;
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
        if (targetType == typeof(object))
        {
            return null;
        }

        var property = targetType.GetProperty(propertyName, BindingFlags.Public | BindingFlags.Instance);
        if (property is null || property.GetIndexParameters().Length > 0 || property.GetMethod is null)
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
}
