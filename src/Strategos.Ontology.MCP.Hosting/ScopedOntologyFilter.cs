using System.Diagnostics.CodeAnalysis;
using System.Globalization;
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

        var (name, comparison, literal) = ReadComparison(filter);
        var declared = descriptor.Properties.FirstOrDefault(candidate =>
            candidate.Name == name && candidate.Kind == PropertyKind.Scalar && !candidate.IsComputed);
        if (declared is null
            || descriptor.ClrType is not { } type
            || type.GetProperty(name) is not { PropertyType: var propertyType, GetMethod: { IsStatic: false } } property
            || propertyType != declared.PropertyType || property.GetIndexParameters().Length != 0)
        {
            throw Unsupported();
        }

        var value = propertyType switch
        {
            _ when propertyType == typeof(string) && comparison == ExpressionType.Equal => Expression.Constant(ReadString(literal)),
            _ when propertyType == typeof(decimal) => Expression.Constant(ReadDecimal(literal)),
            _ => throw Unsupported(),
        };
        var row = Expression.Parameter(type, "row");
        return Expression.Lambda(Expression.MakeBinary(comparison, Expression.Property(row, property), value), row);
    }

    internal static string RequireSourceId(ObjectTypeDescriptor descriptor, string? filter)
    {
        if (filter is not null)
        {
            var (name, comparison, literal) = ReadComparison(filter);
            if (comparison == ExpressionType.Equal
                && descriptor.KeyProperty is { PropertyType: var type } key && type == typeof(string) && key.Name == name)
            {
                return ReadString(literal);
            }
        }

        throw new McpProtocolException("LinkedObjects requires equality on the source's declared string key.", McpErrorCode.InvalidParams);
    }

    private static (string Name, ExpressionType Comparison, string Literal) ReadComparison(string filter)
    {
        if (filter.Length > 4096 || filter.Contains('\0'))
        {
            throw Unsupported();
        }

        int separator = filter.AsSpan().IndexOfAny('=', '<', '>');
        if (separator < 1 || separator == filter.Length - 1)
        {
            throw Unsupported();
        }

        bool hasEquals = filter[separator + 1] == '=';
        var comparison = (filter[separator], hasEquals) switch
        {
            ('=', true) => ExpressionType.Equal,
            ('<', false) => ExpressionType.LessThan,
            ('<', true) => ExpressionType.LessThanOrEqual,
            ('>', false) => ExpressionType.GreaterThan,
            ('>', true) => ExpressionType.GreaterThanOrEqual,
            _ => throw Unsupported(),
        };
        return (filter[..separator].Trim(), comparison, filter[(separator + (hasEquals ? 2 : 1))..].Trim());
    }

    private static string ReadString(string literal)
    {
        if (literal.Length < 2 || literal[0] != '\'' || literal[^1] != '\'' || literal.AsSpan(1, literal.Length - 2).Contains('\''))
        {
            throw Unsupported();
        }

        return literal[1..^1];
    }

    private static decimal ReadDecimal(string literal)
    {
        const NumberStyles styles = NumberStyles.AllowLeadingSign | NumberStyles.AllowDecimalPoint;
        const string fixedPoint = "0.############################";

        if (!decimal.TryParse(literal, styles, CultureInfo.InvariantCulture, out var value)
            || NormalizeDecimal(literal) != (value == 0m ? "0" : value.ToString(fixedPoint, CultureInfo.InvariantCulture)))
        {
            throw Unsupported();
        }

        return value;
    }

    private static string NormalizeDecimal(string literal)
    {
        var sign = literal[0] == '-' ? "-" : string.Empty;
        var unsigned = literal[0] is '+' or '-' ? literal[1..] : literal;
        int point = unsigned.IndexOf('.');
        var whole = (point < 0 ? unsigned : unsigned[..point]).TrimStart('0');
        var fraction = point < 0 ? string.Empty : unsigned[(point + 1)..].TrimEnd('0');
        if (whole.Length == 0 && fraction.Length == 0)
        {
            return "0";
        }

        return sign + (whole.Length == 0 ? "0" : whole) + (fraction.Length == 0 ? string.Empty : "." + fraction);
    }

    private static McpProtocolException Unsupported() =>
        new("A scoped filter requires one declared stored property with string equality or a decimal comparison.", McpErrorCode.InvalidParams);
}
