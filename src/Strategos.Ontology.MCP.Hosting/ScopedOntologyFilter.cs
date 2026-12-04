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

        if (descriptor.ClrType is not { } type)
        {
            throw Unsupported();
        }

        RequireFilterText(filter);
        var row = Expression.Parameter(type, "row");
        return Expression.Lambda(BindPredicate(descriptor, row, filter), row);
    }

    internal static string RequireSourceId(ObjectTypeDescriptor descriptor, string? filter)
    {
        if (filter is not null)
        {
            RequireFilterText(filter);
            var (name, comparison, literal) = ReadComparison(filter);
            if (comparison == ExpressionType.Equal
                && descriptor.KeyProperty is { PropertyType: var type } key && type == typeof(string) && key.Name == name)
            {
                return ReadString(literal);
            }
        }

        throw new McpProtocolException("LinkedObjects requires equality on the source's declared string key.", McpErrorCode.InvalidParams);
    }

    [RequiresUnreferencedCode("The filter reads a declared property of a runtime ontology type.")]
    private static Expression BindPredicate(ObjectTypeDescriptor descriptor, ParameterExpression row, string filter)
    {
        Expression? alternatives = null;
        Expression? conjunction = null;
        bool quoted = false;
        int start = 0;
        for (int index = 0; index < filter.Length; index++)
        {
            char next = filter[index];
            if (next == '\'')
            {
                quoted = !quoted;
            }

            if (quoted || next is not ('&' or '|'))
            {
                continue;
            }

            if (index + 1 == filter.Length || filter[index + 1] != next)
            {
                throw Unsupported();
            }

            var comparison = BindComparison(descriptor, row, filter[start..index]);
            conjunction = Append(conjunction, comparison, ExpressionType.AndAlso);
            if (next == '|')
            {
                alternatives = Append(alternatives, conjunction, ExpressionType.OrElse);
                conjunction = null;
            }

            index++;
            start = index + 1;
        }

        var last = BindComparison(descriptor, row, filter[start..]);
        var finalClause = Append(conjunction, last, ExpressionType.AndAlso);
        return Append(alternatives, finalClause, ExpressionType.OrElse);
    }

    private static Expression Append(Expression? left, Expression right, ExpressionType operation) =>
        left is null ? right : Expression.MakeBinary(operation, left, right);

    [RequiresUnreferencedCode("The filter reads a declared property of a runtime ontology type.")]
    private static Expression BindComparison(ObjectTypeDescriptor descriptor, ParameterExpression row, string filter)
    {
        var (name, comparison, literal) = ReadComparison(filter);
        var declared = descriptor.Properties.FirstOrDefault(candidate =>
            candidate.Name == name && candidate.Kind == PropertyKind.Scalar && !candidate.IsComputed);
        if (declared is null
            || row.Type.GetProperty(name) is not { PropertyType: var propertyType, GetMethod: { IsStatic: false } } property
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
        return Expression.MakeBinary(comparison, Expression.Property(row, property), value);
    }

    private static void RequireFilterText(string filter)
    {
        if (filter.Length > 4096 || filter.Contains('\0'))
        {
            throw Unsupported();
        }
    }

    private static (string Name, ExpressionType Comparison, string Literal) ReadComparison(string filter)
    {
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
        new("A scoped filter requires declared stored property comparisons with string equality or decimal operators. Join comparisons with && or ||.", McpErrorCode.InvalidParams);
}
