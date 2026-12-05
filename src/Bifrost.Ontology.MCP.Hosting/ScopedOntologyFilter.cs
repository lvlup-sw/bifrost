using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Linq.Expressions;

using ModelContextProtocol;
using ModelContextProtocol.Protocol;

using Strategos.Ontology.Descriptors;

namespace Strategos.Ontology.MCP.Hosting;

internal static class ScopedOntologyFilter
{
    private const int MaxGroupDepth = 16;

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
        int position = 0;
        var predicate = BindPredicate(descriptor, row, filter, ref position, depth: 0);
        if (position != filter.Length)
        {
            throw Unsupported();
        }

        return Expression.Lambda(predicate, row);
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
    private static Expression BindPredicate(
        ObjectTypeDescriptor descriptor, ParameterExpression row, string filter, ref int position, int depth)
    {
        Expression? alternatives = null;
        Expression? conjunction = null;
        while (true)
        {
            var term = BindTerm(descriptor, row, filter, ref position, depth);
            conjunction = Append(conjunction, term, ExpressionType.AndAlso);
            if (position == filter.Length || filter[position] == ')')
            {
                return Append(alternatives, conjunction, ExpressionType.OrElse);
            }

            char operation = filter[position];
            if (operation is not ('&' or '|') || position + 1 == filter.Length || filter[position + 1] != operation)
            {
                throw Unsupported();
            }

            if (operation == '|')
            {
                alternatives = Append(alternatives, conjunction, ExpressionType.OrElse);
                conjunction = null;
            }

            position += 2;
        }
    }

    [RequiresUnreferencedCode("The filter reads a declared property of a runtime ontology type.")]
    private static Expression BindTerm(
        ObjectTypeDescriptor descriptor, ParameterExpression row, string filter, ref int position, int depth)
    {
        SkipWhitespace(filter, ref position);
        if (position < filter.Length && filter[position] == '(')
        {
            if (depth == MaxGroupDepth)
            {
                throw Unsupported();
            }

            position++;
            var group = BindPredicate(descriptor, row, filter, ref position, depth + 1);
            if (position == filter.Length || filter[position] != ')')
            {
                throw Unsupported();
            }

            position++;
            SkipWhitespace(filter, ref position);
            return group;
        }

        int start = position;
        bool quoted = false;
        while (position < filter.Length)
        {
            char current = filter[position];
            if (current == '\'')
            {
                quoted = !quoted;
            }
            else if (!quoted && current is '(' or ')' or '&' or '|')
            {
                break;
            }

            position++;
        }

        return BindComparison(descriptor, row, filter[start..position]);
    }

    private static void SkipWhitespace(string filter, ref int position)
    {
        while (position < filter.Length && char.IsWhiteSpace(filter[position]))
        {
            position++;
        }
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
            _ when propertyType == typeof(string) && comparison is ExpressionType.Equal or ExpressionType.NotEqual => Expression.Constant(ReadString(literal)),
            _ when propertyType == typeof(decimal) && comparison != ExpressionType.NotEqual => Expression.Constant(ReadDecimal(literal)),
            _ => throw Unsupported(),
        };
        var bound = Expression.MakeBinary(comparison, Expression.Property(row, property), value);
        return comparison == ExpressionType.NotEqual
            ? Expression.Call(bound.Method ?? throw Unsupported(), bound.Left, bound.Right)
            : bound;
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
        int separator = filter.AsSpan().IndexOfAny("=!<>");
        if (separator < 1 || separator == filter.Length - 1)
        {
            throw Unsupported();
        }

        bool hasEquals = filter[separator + 1] == '=';
        var comparison = (filter[separator], hasEquals) switch
        {
            ('=', true) => ExpressionType.Equal,
            ('!', true) => ExpressionType.NotEqual,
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
        new("A scoped filter requires declared stored property comparisons with string equality or inequality, or decimal operators. Combine comparisons with &&, ||, and parentheses.", McpErrorCode.InvalidParams);
}
