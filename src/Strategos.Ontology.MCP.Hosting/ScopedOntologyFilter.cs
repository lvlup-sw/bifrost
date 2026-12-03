using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;

using ModelContextProtocol;
using ModelContextProtocol.Protocol;

using Strategos.Ontology.Descriptors;

namespace Strategos.Ontology.MCP.Hosting;

internal static class ScopedOntologyFilter
{
    [RequiresDynamicCode("Runtime descriptor types are required by the MCP host.")]
    [RequiresUnreferencedCode("The filter reads a declared property of a runtime ontology type.")]
    internal static LambdaExpression? Bind(ObjectTypeDescriptor descriptor, string? filter)
    {
        if (filter is null)
        {
            return null;
        }

        var (name, value) = ReadEquality(filter);
        if (!descriptor.Properties.Any(property => property.Name == name && property.PropertyType == typeof(string)
                && property.Kind == PropertyKind.Scalar && !property.IsComputed)
            || descriptor.ClrType is not { } type
            || type.GetProperty(name) is not { PropertyType: var propertyType, GetMethod: { IsStatic: false } } property
            || propertyType != typeof(string) || property.GetIndexParameters().Length != 0)
        {
            throw Unsupported();
        }

        var row = Expression.Parameter(type, "row");
        return Expression.Lambda(Expression.Equal(Expression.Property(row, property), Expression.Constant(value)), row);
    }

    internal static string RequireSourceId(ObjectTypeDescriptor descriptor, string? filter)
    {
        if (filter is not null)
        {
            var (name, value) = ReadEquality(filter);
            if (descriptor.KeyProperty is { PropertyType: var type } key && type == typeof(string) && key.Name == name)
            {
                return value;
            }
        }

        throw new McpProtocolException("LinkedObjects requires equality on the source's declared string key.", McpErrorCode.InvalidParams);
    }

    private static (string Name, string Value) ReadEquality(string filter)
    {
        int separator = filter.IndexOf("==", StringComparison.Ordinal);
        if (filter.Length > 4096 || separator < 1 || filter.Contains('\0'))
        {
            throw Unsupported();
        }

        string name = filter[..separator].Trim();
        string literal = filter[(separator + 2)..].Trim();
        if (literal.Length < 2 || literal[0] != '\'' || literal[^1] != '\'' || literal.AsSpan(1, literal.Length - 2).Contains('\''))
        {
            throw Unsupported();
        }

        return (name, literal[1..^1]);
    }

    private static McpProtocolException Unsupported() =>
        new("A scoped filter requires one declared string property and a single-quoted equality value.", McpErrorCode.InvalidParams);
}
