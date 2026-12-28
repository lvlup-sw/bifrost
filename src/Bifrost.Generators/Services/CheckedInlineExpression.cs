// =============================================================================
// <copyright file="CheckedInlineExpression.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;
using Bifrost.Analyzers.Shared;
using Bifrost.Generators.Helpers;
using Bifrost.Generators.ServiceModel.Compilation;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Generators.Services;

/// <summary>Only named methods expose a callable symbol. An inline binding carries a lowered body instead.</summary>
internal abstract class BindingImplementation
{
    private readonly IMethodSymbol source;

    protected BindingImplementation(IMethodSymbol source) => this.source = source;

    internal ImmutableArray<IParameterSymbol> Parameters => this.source.Parameters;

    internal virtual ImmutableArray<ITypeSymbol> ParameterTypes =>
        this.source.Parameters.Select(static p => p.Type).ToImmutableArray();

    internal ImmutableArray<AttributeData> Attributes => this.source.GetAttributes();

    internal virtual ITypeSymbol ReturnType => this.source.ReturnType;

    internal virtual bool SameSource(BindingImplementation other) => AuthoringSymbols.Is(this.source, other.source);

    internal sealed class Named : BindingImplementation
    {
        internal Named(IMethodSymbol method)
            : base(method)
        {
            this.Method = method is { MethodKind: MethodKind.Ordinary, IsStatic: true }
                ? method
                : throw new ArgumentException("Expected a named static binding.", nameof(method));
        }

        internal IMethodSymbol Method { get; }
    }
}

internal sealed partial class DeclarationInterpreter
{
    /// <summary>
    /// The only constructor is behind semantic lowering. The tree retains resolved types, constants and
    /// members, never source expressions. Both named and inline selectors traverse the implicit return.
    /// </summary>
    internal sealed class CheckedInlineExpression : BindingImplementation
    {
        private CheckedInlineExpression(
            IMethodSymbol method,
            Node body,
            ImmutableArray<(string Name, ITypeSymbol Type)> syntheticParameters = default,
            ITypeSymbol? syntheticReturnType = null)
            : base(method)
        {
            this.Body = body;
            this.SyntheticParameters = syntheticParameters;
            this.SyntheticReturnType = syntheticReturnType;
        }

        internal Node Body { get; }

        internal ImmutableArray<(string Name, ITypeSymbol Type)> SyntheticParameters { get; }

        internal ITypeSymbol? SyntheticReturnType { get; }

        internal override ImmutableArray<ITypeSymbol> ParameterTypes =>
            this.SyntheticParameters.IsDefaultOrEmpty
                ? base.ParameterTypes
                : this.SyntheticParameters.Select(static p => p.Type).ToImmutableArray();

        internal override ITypeSymbol ReturnType => this.SyntheticReturnType ?? base.ReturnType;

        internal override bool SameSource(BindingImplementation other) =>
            this.SyntheticParameters.IsDefaultOrEmpty && other is CheckedInlineExpression { SyntheticParameters.IsDefaultOrEmpty: true }
                ? base.SameSource(other)
                : ReferenceEquals(this, other);

        internal static CheckedInlineExpression Lower(DeclarationInterpreter owner, IAnonymousFunctionOperation lambda, bool selector = false)
        {
            if (!lambda.Symbol.IsStatic || lambda.Symbol.IsAsync ||
                lambda.Syntax is not LambdaExpressionSyntax { Body: ExpressionSyntax } ||
                lambda.Symbol.Parameters.Any(p => !owner.CanName(p.Type)) || !owner.CanName(lambda.Symbol.ReturnType))
            {
                throw UnsafeBinding(lambda);
            }

            return new(lambda.Symbol, owner.LowerBody(lambda.Body, selector));
        }

        internal static CheckedInlineExpression LowerImperative(
            DeclarationInterpreter owner,
            IMethodSymbol bodyMethod,
            IOperation expression,
            ImmutableArray<(string Name, ITypeSymbol Type)> parameters,
            ITypeSymbol returnType,
            Func<IOperation, Node?>? substitute = null,
            bool selector = false)
        {
            if (parameters.Any(p => !owner.CanName(p.Type)) || !owner.CanName(returnType))
            {
                throw UnsafeBinding(expression);
            }

            return new(bodyMethod, owner.LowerExpression(expression, selector, substitute), parameters, returnType);
        }

        internal static void CheckSelector(DeclarationInterpreter owner, IBlockOperation body) => owner.LowerBody(body, selector: true);

        /// <summary>Lowers the expression body of a named static method, so that the portable back end can read it.</summary>
        /// <remarks>The tree serves only the portable back end. The C# binding of a named method still calls the method.</remarks>
        internal static CheckedInlineExpression LowerNamed(DeclarationInterpreter owner, IMethodSymbol method, IBlockOperation body, bool selector) =>
            new(method, owner.LowerBody(body, selector));

        /// <summary>Lowers the checked tree into the canonical text of a portable expression. It is the second back end over the tree (DR-6).</summary>
        /// <param name="inputs">The named inputs of the position, in parameter order.</param>
        /// <param name="childState">True for the completion of a single child call, whose second parameter is the final state of the child.</param>
        /// <param name="route">The constant of the route that a branch guard selects, or null for any other position.</param>
        /// <returns>The RFC 8785 canonical text of the expression.</returns>
        /// <exception cref="PortableRefusal">The tree uses a form that has no portable equivalent.</exception>
        internal string ToPortable(ImmutableArray<string> inputs, bool childState, object? route)
        {
            var names = this.SyntheticParameters.IsDefaultOrEmpty
                ? this.Parameters.Select(static p => p.Name).ToImmutableArray()
                : this.SyntheticParameters.Select(static p => p.Name).ToImmutableArray();
            var writer = new PortableWriter(names, !this.SyntheticParameters.IsDefaultOrEmpty, inputs, childState);
            var body = writer.Lower(this.Body, route is null ? PortableWriter.IntegralWidth(this.ReturnType) : SpecialType.None);
            if (route is not null)
            {
                body = writer.TryFoldRouteSwitch(this.Body, route, out var folded)
                    ? folded!
                    : PortableWriter.Expression("binary", ("op", "equal"), ("left", body), ("right", PortableWriter.Integer(route)));
            }

            return PortableWriter.Canonical(body);
        }

        internal sealed record Node(
            OperationKind Kind,
            ITypeSymbol? Type,
            ImmutableArray<Node> Children,
            ISymbol? Symbol = null,
            object? Constant = null,
            SyntaxKind Token = SyntaxKind.None,
            CommonConversion? Conversion = null,
            bool Checked = false,
            bool Implicit = false,
            bool TryCast = false,
            bool SuppressNullableWarning = false,
            bool Lifted = false,
            Location? Location = null);

        /// <summary>A form of the checked tree that has no portable equivalent.</summary>
        /// <param name="construct">The name of the form, for the diagnostic.</param>
        /// <param name="location">The span of the form.</param>
        /// <param name="unchecked">True when the form is arithmetic outside a checked expression.</param>
        internal sealed class PortableRefusal(string construct, Location? location, bool @unchecked) : Exception(construct)
        {
            internal string Construct { get; } = construct;

            internal Location? Location { get; } = location;

            internal bool Unchecked { get; } = @unchecked;
        }

        /// <summary>
        /// Writes the portable expression of a checked tree. An expression is held as plain JSON values: a dictionary
        /// for an object, a list for an array, and a string, a long, a Boolean or null for a scalar. The canonical codec
        /// then gives the one text of the expression.
        /// </summary>
        /// <remarks>
        /// <para>
        /// A JSON member name comes from <c>JsonPropertyName</c> or else from the camel case rule of the web
        /// serializer profile. An enum is an integer, an instant and a duration are the portable string forms. The host
        /// compares this profile with its serializer at startup (task 2.10).
        /// </para>
        /// <para>
        /// Integer arithmetic must be checked, because unchecked C# arithmetic wraps where the evaluator fails. Decimal
        /// and instant arithmetic throws in C# when the result leaves its range. A <c>TimeSpan</c> can be negative where a
        /// duration of the contract cannot, so the profile converter of the host refuses to write a negative or too large
        /// duration, and the C# binding fails where the evaluator fails.
        /// </para>
        /// </remarks>
        private sealed class PortableWriter(ImmutableArray<string> names, bool synthetic, ImmutableArray<string> inputs, bool childState)
        {
            private const long MaximumSafeInteger = 9007199254740991;
            private const long TicksPerMillisecond = 10000;
            private const long MaximumDurationMilliseconds = 99999999999999;
            private Location? at;

            internal static SpecialType IntegralWidth(ITypeSymbol? type) =>
                IsIntegral(type) ? Underlying(type)!.SpecialType : SpecialType.None;

            internal static Dictionary<string, object?> Expression(string kind, params (string Name, object? Value)[] members)
            {
                var expression = new Dictionary<string, object?>(StringComparer.Ordinal) { ["kind"] = kind };
                foreach (var (name, value) in members)
                {
                    expression[name] = value;
                }

                return expression;
            }

            internal static Dictionary<string, object?> Integer(object value)
            {
                var number = Convert.ToDecimal(value, CultureInfo.InvariantCulture);
                return number >= -MaximumSafeInteger && number <= MaximumSafeInteger
                    ? Literal("integer", (long)number)
                    : Literal("integer-string", number.ToString(CultureInfo.InvariantCulture));
            }

            internal static string Canonical(object expression)
            {
                using var jsonScope = PooledJsonWriterScope.Rent();
                Write(jsonScope.Writer, expression);
                return CanonicalGraphJson.TryCanonicalize(jsonScope.WrittenSpan, out var canonical, out _)
                    ? Encoding.UTF8.GetString(canonical)
                    : throw new InvalidOperationException("The portable expression is not valid JSON.");
            }

            internal object Lower(Node node, SpecialType checkedWidth = SpecialType.None)
            {
                var previous = this.at;
                this.at = node.Location ?? this.at;
                try
                {
                    return this.LowerNode(node, checkedWidth);
                }
                finally
                {
                    this.at = previous;
                }
            }

            internal bool TryFoldRouteSwitch(Node root, object route, out object? folded)
            {
                folded = null;
                var node = UnwrapImplicitConversions(root);
                if (node.Kind != OperationKind.SwitchExpression || node.Children.Length < 3)
                {
                    return false;
                }

                var targetRoute = Convert.ToDecimal(route, CultureInfo.InvariantCulture);
                var fallbackArm = node.Children[node.Children.Length - 1];
                if (fallbackArm.Children[0].Kind != OperationKind.DiscardPattern
                    || !TryReadRouteConstant(fallbackArm.Children[1], out var fallbackRoute)
                    || fallbackRoute == targetRoute)
                {
                    return false;
                }

                int matchingArmIndex = -1;
                for (int armIndex = 1; armIndex < node.Children.Length - 1; armIndex++)
                {
                    if (!TryReadRouteConstant(node.Children[armIndex].Children[1], out var armRoute))
                    {
                        return false;
                    }

                    if (armRoute != targetRoute)
                    {
                        continue;
                    }

                    if (matchingArmIndex >= 0)
                    {
                        return false;
                    }

                    matchingArmIndex = armIndex;
                }

                if (matchingArmIndex < 0)
                {
                    return false;
                }

                var matchingPattern = node.Children[matchingArmIndex].Children[0];
                if (matchingArmIndex > 1)
                {
                    if (!TryReadConstantPatternValue(matchingPattern, out var matchingConstant))
                    {
                        return false;
                    }

                    for (int priorIndex = 1; priorIndex < matchingArmIndex; priorIndex++)
                    {
                        if (!TryReadConstantPatternValue(node.Children[priorIndex].Children[0], out var priorConstant)
                            || Equals(priorConstant, matchingConstant))
                        {
                            return false;
                        }
                    }
                }

                var subject = this.Lower(node.Children[0]);
                folded = this.Pattern(subject, CanBeNull(node.Children[0].Type), matchingPattern);
                return true;
            }

            private static Node UnwrapImplicitConversions(Node node)
            {
                while (node.Kind == OperationKind.Conversion && (node.Implicit || node.Conversion?.IsIdentity == true))
                {
                    node = node.Children[0];
                }

                return node;
            }

            private static bool TryReadRouteConstant(Node node, out decimal route)
            {
                node = UnwrapImplicitConversions(node);
                if (node.Kind is OperationKind.FieldReference or OperationKind.Literal
                    && node.Constant is int or long or short or byte or sbyte or ushort or uint or ulong)
                {
                    route = Convert.ToDecimal(node.Constant, CultureInfo.InvariantCulture);
                    return true;
                }

                route = default;
                return false;
            }

            private static bool TryReadConstantPatternValue(Node pattern, out object? value)
            {
                if (pattern.Kind == OperationKind.ConstantPattern)
                {
                    var inner = UnwrapImplicitConversions(pattern.Children[0]);
                    if (inner.Kind is OperationKind.Literal or OperationKind.FieldReference)
                    {
                        value = inner.Constant;
                        return true;
                    }
                }

                value = null;
                return false;
            }

            private static Dictionary<string, object?> Literal(string type, object? value = null)
            {
                var literal = new Dictionary<string, object?>(StringComparer.Ordinal) { ["type"] = type };
                if (type != "null")
                {
                    literal["value"] = value;
                }

                return Expression("literal", ("value", literal));
            }

            private static Dictionary<string, object?> Binary(string op, object left, object right) =>
                Expression("binary", ("op", op), ("left", left), ("right", right));

            private static Dictionary<string, object?> Unary(string op, object operand) => Expression("unary", ("op", op), ("operand", operand));

            private static Dictionary<string, object?> Field(string input, List<object?> path) =>
                Expression("field", ("input", input), ("path", path));

            /// <summary>
            /// Writes the read of a member of a value. Each read has one form: a member of a <c>field</c> read is that field
            /// with the longer path, a member of a <c>member</c> read is that read with the longer path, and a member of
            /// any other value is a <c>member</c> read of that value, such as the state of an element of <c>arms</c>.
            /// </summary>
            private static Dictionary<string, object?> Member(object receiver, string name)
            {
                var read = (Dictionary<string, object?>)receiver;
                if (IsKind(read, "field") || IsKind(read, "member"))
                {
                    var longer = new Dictionary<string, object?>(read, StringComparer.Ordinal)
                    {
                        ["path"] = new List<object?>((List<object?>)read["path"]!) { name },
                    };
                    return longer;
                }

                return Expression("member", ("operand", read), ("path", new List<object?> { name }));
            }

            private static bool IsKind(object expression, string kind) =>
                expression is Dictionary<string, object?> map && map["kind"] as string == kind;

            private static void Write(Utf8JsonWriter writer, object? value)
            {
                switch (value)
                {
                    case null:
                        writer.WriteNullValue();
                        break;
                    case string text:
                        writer.WriteStringValue(text);
                        break;
                    case long number:
                        writer.WriteNumberValue(number);
                        break;
                    case bool truth:
                        writer.WriteBooleanValue(truth);
                        break;
                    case Dictionary<string, object?> map:
                        writer.WriteStartObject();
                        foreach (var name in map.Keys.OrderBy(static name => name, StringComparer.Ordinal))
                        {
                            writer.WritePropertyName(name);
                            Write(writer, map[name]);
                        }

                        writer.WriteEndObject();
                        break;
                    case List<object?> list:
                        writer.WriteStartArray();
                        foreach (var item in list)
                        {
                            Write(writer, item);
                        }

                        writer.WriteEndArray();
                        break;
                    default:
                        throw new InvalidOperationException("Unexpected portable value.");
                }
            }

            private static string JsonName(IPropertySymbol property) => SerializedContractWalker.JsonName(property);

            private static bool IsFloating(ITypeSymbol? type) =>
                Underlying(type)?.SpecialType is SpecialType.System_Double or SpecialType.System_Single;

            private static bool IsIntegral(ITypeSymbol? type) => Underlying(type)?.SpecialType is SpecialType.System_Int32
                or SpecialType.System_Int64 or SpecialType.System_Int16 or SpecialType.System_Byte or SpecialType.System_SByte
                or SpecialType.System_UInt16 or SpecialType.System_UInt32 or SpecialType.System_UInt64;

            private static ITypeSymbol? Underlying(ITypeSymbol? type) =>
                type is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T } nullable ? nullable.TypeArguments[0] : type;

            private static string Duration(long milliseconds)
            {
                var seconds = (milliseconds / 1000).ToString(CultureInfo.InvariantCulture);
                var fraction = (milliseconds % 1000).ToString("000", CultureInfo.InvariantCulture).TrimEnd('0');
                return "PT" + seconds + (fraction.Length == 0 ? string.Empty : "." + fraction) + "S";
            }

            private static string Order(SyntaxKind token) => token switch
            {
                SyntaxKind.LessThanToken => "less-than",
                SyntaxKind.LessThanEqualsToken => "less-than-or-equal",
                SyntaxKind.GreaterThanToken => "greater-than",
                _ => "greater-than-or-equal",
            };

            private PortableRefusal Refuse(string construct) => new(construct, this.at, false);

            private object LowerNode(Node node, SpecialType checkedWidth)
            {
                var parts = node.Children;
                if (IsFloating(node.Type))
                {
                    throw this.Refuse("a floating-point value");
                }

                switch (node.Kind)
                {
                    case OperationKind.ParameterReference:
                        return this.Parameter(node);
                    case OperationKind.PropertyReference when node.Symbol is IPropertySymbol { Name: "Length" } && IsSequence(parts[0].Type):
                        return Unary("length", this.Lower(parts[0]));
                    case OperationKind.PropertyReference when node.Symbol is IPropertySymbol property:
                        return Member(this.Lower(parts[0]), JsonName(this.RequireSerializedProperty(property)));
                    case OperationKind.ArrayElementReference:
                        return Binary("index", this.Lower(parts[0]), this.Lower(parts[1]));
                    case OperationKind.Literal:
                        return this.Constant(node.Constant);
                    case OperationKind.FieldReference when node.Type?.TypeKind == TypeKind.Enum:
                        return Integer(node.Constant ?? throw new InvalidOperationException("Enum field constant is missing."));
                    case OperationKind.FieldReference:
                        return this.Constant(node.Constant);
                    case OperationKind.DefaultValue:
                        return this.Default(node.Type);
                    case OperationKind.Argument:
                        return this.Lower(parts[0], checkedWidth);
                    case OperationKind.Conversion:
                        return this.Conversion(node, checkedWidth);
                    case OperationKind.Coalesce:
                        var value = this.Lower(parts[0], checkedWidth);
                        return Expression("if", ("condition", Binary("equal", value, Literal("null"))), ("then", this.Lower(parts[1], checkedWidth)), ("else", value));
                    case OperationKind.Binary:
                        return this.BinaryNode(node, checkedWidth);
                    case OperationKind.Unary:
                        return this.UnaryNode(node, checkedWidth);
                    case OperationKind.Conditional:
                        return Expression("if", ("condition", this.Lower(parts[0])), ("then", this.Lower(parts[1], checkedWidth)), ("else", this.Lower(parts[2], checkedWidth)));
                    case OperationKind.IsPattern:
                        return this.Pattern(this.Lower(parts[0]), CanBeNull(parts[0].Type), parts[1]);
                    case OperationKind.SwitchExpression:
                        var subject = this.Lower(parts[0]);
                        var subjectCanBeNull = CanBeNull(parts[0].Type);
                        object choice = this.Lower(parts[parts.Length - 1].Children[1], checkedWidth);
                        for (int arm = parts.Length - 2; arm >= 1; arm--)
                        {
                            choice = Expression("if", ("condition", this.Pattern(subject, subjectCanBeNull, parts[arm].Children[0])),
                                ("then", this.Lower(parts[arm].Children[1], checkedWidth)), ("else", choice));
                        }

                        return choice;
                    case OperationKind.Invocation:
                        return this.TimeSpanFactory(node);
                    case OperationKind.ObjectCreation:
                        return this.Construct(node);
                    case OperationKind.With:
                        var set = new List<object?>();
                        foreach (var assignment in parts[1].Children)
                        {
                            if (assignment.Children[0].Symbol is not IPropertySymbol assignedProperty)
                            {
                                throw this.Refuse("a member assignment that is not a property");
                            }

                            var property = this.RequireSerializedProperty(assignedProperty);
                            set.Add(new Dictionary<string, object?>(StringComparer.Ordinal)
                            {
                                ["path"] = new List<object?> { JsonName(property) },
                                ["value"] = this.Lower(assignment.Children[1], IntegralWidth(property.Type)),
                            });
                        }

                        return Expression("update", ("target", this.Lower(parts[0])), ("set", set));
                    case OperationKind.InterpolatedString:
                        return this.Text(parts);
                    default:
                        throw this.Refuse("the form " + node.Kind);
                }
            }

            private object Parameter(Node node)
            {
                int index = node.Symbol is IParameterSymbol parameter && !synthetic
                    ? parameter.Ordinal
                    : names.IndexOf(node.Constant as string ?? node.Symbol!.Name);
                if (index < 0 || index >= inputs.Length)
                {
                    throw this.Refuse("a parameter that the position does not have");
                }

                return Field(inputs[index], childState && index == 1 ? ["state"] : []);
            }

            private object Constant(object? value) => value switch
            {
                null => Literal("null"),
                bool truth => Literal("boolean", truth),
                string text => Literal("string", text),
                decimal number => this.Decimal(number),
                int or long or short or byte or sbyte or ushort or uint or ulong => Integer(value),
                _ => throw this.Refuse(value is char ? "a character" : "a floating-point value"),
            };

            private object Decimal(decimal number)
            {
                var text = number.ToString(CultureInfo.InvariantCulture);
                if (text.IndexOf('.') >= 0)
                {
                    text = text.TrimEnd('0').TrimEnd('.');
                }

                var digits = text.TrimStart('-');
                int point = digits.IndexOf('.');
                if ((point < 0 ? digits.Length : point) > 18 || (point >= 0 && digits.Length - point - 1 > 10))
                {
                    throw this.Refuse("a decimal outside 18 integer digits and 10 fraction digits");
                }

                return Literal("decimal", text == "-0" ? "0" : text);
            }

            private object Default(ITypeSymbol? type)
            {
                if (type is null || type.IsReferenceType || type.OriginalDefinition.SpecialType == SpecialType.System_Nullable_T)
                {
                    return Literal("null");
                }

                if (type.SpecialType == SpecialType.System_Boolean)
                {
                    return Literal("boolean", false);
                }

                if (IsIntegral(type) || type.SpecialType == SpecialType.System_Decimal || type.TypeKind == TypeKind.Enum)
                {
                    return Literal("integer", 0L);
                }

                return type.ToDisplayString() switch
                {
                    "System.DateTimeOffset" => Literal("instant", "0001-01-01T00:00:00.000Z"),
                    "System.TimeSpan" => Literal("duration", "PT0S"),
                    _ => throw this.Refuse("the default value of a structure"),
                };
            }

            /// <summary>
            /// Lowers a conversion. An implicit conversion keeps the value: a widening to an integer or a decimal, a
            /// nullable or a reference conversion. A conversion to a floating-point type is refused by its type.
            /// </summary>
            private object Conversion(Node node, SpecialType checkedWidth)
            {
                if (node.Implicit || node.Conversion?.IsIdentity == true)
                {
                    var childWidth = IntegralWidth(node.Type) == IntegralWidth(node.Children[0].Type) ? checkedWidth : SpecialType.None;
                    return this.Lower(node.Children[0], childWidth);
                }

                throw this.Refuse("an explicit conversion");
            }

            private object BinaryNode(Node node, SpecialType checkedWidth)
            {
                var parts = node.Children;
                switch (node.Token)
                {
                    case SyntaxKind.AmpersandAmpersandToken:
                        return this.Flatten("all", parts);
                    case SyntaxKind.BarBarToken:
                        return this.Flatten("any", parts);
                    case SyntaxKind.EqualsEqualsToken:
                        return Binary("equal", this.Lower(parts[0]), this.Lower(parts[1]));
                    case SyntaxKind.ExclamationEqualsToken:
                        return Binary("not-equal", this.Lower(parts[0]), this.Lower(parts[1]));
                    case SyntaxKind.LessThanToken:
                    case SyntaxKind.LessThanEqualsToken:
                    case SyntaxKind.GreaterThanToken:
                    case SyntaxKind.GreaterThanEqualsToken:
                        if (node.Lifted)
                        {
                            throw this.Refuse("an order of a value that can be null");
                        }

                        return Binary(Order(node.Token), this.Lower(parts[0]), this.Lower(parts[1]));
                    case SyntaxKind.PlusToken when node.Type?.SpecialType == SpecialType.System_String:
                        return this.Text(parts);
                    case SyntaxKind.PlusToken:
                    case SyntaxKind.MinusToken:
                        this.RequireArithmetic(node, checkedWidth);
                        return Binary(node.Token == SyntaxKind.PlusToken ? "add" : "subtract", this.Lower(parts[0]), this.Lower(parts[1]));
                    case SyntaxKind.AsteriskToken:
                        throw this.Refuse("multiplication");
                    case SyntaxKind.SlashToken:
                        throw this.Refuse("division");
                    case SyntaxKind.PercentToken:
                        throw this.Refuse("a remainder");
                    default:
                        throw this.Refuse("the operator " + SyntaxFacts.GetText(node.Token));
                }
            }

            private void RequireArithmetic(Node node, SpecialType checkedWidth)
            {
                if (node.Lifted)
                {
                    throw this.Refuse("arithmetic on a value that can be null");
                }

                if (!IsIntegral(node.Type))
                {
                    return;
                }

                if (!node.Checked)
                {
                    throw new PortableRefusal("arithmetic", this.at, true);
                }

                if (IntegralWidth(node.Type) != checkedWidth)
                {
                    throw this.Refuse("checked integer arithmetic outside a member or result of the same integer type");
                }
            }

            private object Flatten(string kind, ImmutableArray<Node> parts)
            {
                var operands = new List<object?>();
                foreach (var part in parts)
                {
                    var operand = this.Lower(part);
                    if (IsKind(operand, kind))
                    {
                        operands.AddRange((List<object?>)((Dictionary<string, object?>)operand)["operands"]!);
                    }
                    else
                    {
                        operands.Add(operand);
                    }
                }

                return Expression(kind, ("operands", operands));
            }

            private object Text(ImmutableArray<Node> parts)
            {
                var pieces = new List<object?>();
                foreach (var part in parts)
                {
                    if (part.Type?.SpecialType == SpecialType.System_String && part.Type.NullableAnnotation == NullableAnnotation.Annotated)
                    {
                        this.at = part.Location ?? this.at;
                        throw this.Refuse("a string that can be null in a concatenation");
                    }

                    var piece = this.Lower(part);
                    if (IsIntegral(part.Type))
                    {
                        piece = Unary("integer-to-string", piece);
                    }

                    if (IsKind(piece, "text"))
                    {
                        pieces.AddRange((List<object?>)((Dictionary<string, object?>)piece)["parts"]!);
                    }
                    else
                    {
                        pieces.Add(piece);
                    }
                }

                return Expression("text", ("parts", pieces));
            }

            private static bool CanBeNull(ITypeSymbol? type) =>
                type is null
                || type.OriginalDefinition.SpecialType == SpecialType.System_Nullable_T
                || type.NullableAnnotation == NullableAnnotation.Annotated;

            private IPropertySymbol RequireSerializedProperty(IPropertySymbol property)
            {
                var ignore = property.GetAttributes().FirstOrDefault(static a =>
                    a.AttributeClass?.ToDisplayString() == "System.Text.Json.Serialization.JsonIgnoreAttribute");
                if (ignore is null || ignore.NamedArguments.Any(static pair => pair.Key == "Condition" && pair.Value.Value is 0))
                {
                    return property;
                }

                if (ignore.NamedArguments.Any(static pair => pair.Key == "Condition" && pair.Value.Value is not 1))
                {
                    throw this.Refuse("a member that the serializer writes only under a condition");
                }

                throw this.Refuse("a member excluded by JsonIgnore");
            }

            private object UnaryNode(Node node, SpecialType checkedWidth)
            {
                var operand = node.Children[0];
                switch (node.Token)
                {
                    case SyntaxKind.ExclamationToken when node.Lifted:
                        throw this.Refuse("negation of a value that can be null");
                    case SyntaxKind.ExclamationToken:
                        return Unary("not", this.Lower(operand));
                    case SyntaxKind.PlusToken:
                        return this.Lower(operand, checkedWidth);
                    case SyntaxKind.MinusToken when operand.Kind == OperationKind.Literal && node.Constant is int or long or short or sbyte or decimal:
                        return this.Constant(node.Constant);
                    case SyntaxKind.MinusToken:
                        this.RequireArithmetic(node, checkedWidth);
                        return Binary("subtract", Literal("integer", 0L), this.Lower(operand));
                    default:
                        throw this.Refuse("the operator " + SyntaxFacts.GetText(node.Token));
                }
            }

            private object Pattern(object subject, bool subjectCanBeNull, Node pattern) => pattern.Kind switch
            {
                OperationKind.ConstantPattern => Binary("equal", subject, this.Lower(pattern.Children[0])),
                OperationKind.RelationalPattern when subjectCanBeNull => throw this.Refuse("an order of a value that can be null"),
                OperationKind.RelationalPattern => Binary(Order(pattern.Token), subject, this.Lower(pattern.Children[0])),
                OperationKind.DiscardPattern => Literal("boolean", true),
                _ => throw new PortableRefusal("a type pattern", pattern.Location ?? this.at, false),
            };

            private object TimeSpanFactory(Node node)
            {
                decimal ticks = 0;
                foreach (var argument in node.Children.Where(static child => child.Kind == OperationKind.Argument))
                {
                    var value = argument.Children[0];
                    while (value.Kind == OperationKind.Conversion && value.Implicit)
                    {
                        value = value.Children[0];
                    }

                    if (value.Kind != OperationKind.Literal || value.Constant is not (int or long or short or byte or double or float))
                    {
                        throw this.Refuse("a duration computed from data");
                    }

                    if ((value.Constant is double doubleConstant && (double.IsNaN(doubleConstant) || double.IsInfinity(doubleConstant)))
                        || (value.Constant is float floatConstant && (float.IsNaN(floatConstant) || float.IsInfinity(floatConstant))))
                    {
                        throw this.Refuse("a duration that is negative, finer than a millisecond or too long");
                    }

                    var argumentName = argument.Symbol?.Name ?? string.Empty;
                    var methodName = node.Symbol?.Name ?? string.Empty;
                    var unit = (argumentName == "value" && methodName.Length >= 4 ? methodName.Substring(4) : argumentName).ToLowerInvariant() switch
                    {
                        "days" => 864_000_000_000m,
                        "hours" => 36_000_000_000m,
                        "minutes" => 600_000_000m,
                        "seconds" => 10_000_000m,
                        "milliseconds" => 10_000m,
                        "microseconds" => 10m,
                        _ => 1m,
                    };
                    try
                    {
                        ticks += Convert.ToDecimal(value.Constant, CultureInfo.InvariantCulture) * unit;
                    }
                    catch (OverflowException)
                    {
                        throw this.Refuse("a duration that is negative, finer than a millisecond or too long");
                    }
                }

                if (ticks < 0 || ticks % TicksPerMillisecond != 0 || ticks / TicksPerMillisecond > MaximumDurationMilliseconds)
                {
                    throw this.Refuse("a duration that is negative, finer than a millisecond or too long");
                }

                return Literal("duration", Duration((long)(ticks / TicksPerMillisecond)));
            }

            /// <summary>
            /// Lowers the construction of a record to an object with each serialized member. An operation key is the one
            /// exception: its wire form is the string of its value, so <c>new OperationKey(x)</c> lowers to the lowering of
            /// <c>x</c>, and the evaluator checks the identifier format as the constructor does.
            /// </summary>
            private object Construct(Node node)
            {
                var type = node.Type as INamedTypeSymbol ?? throw new InvalidOperationException("Object creation requires a named type.");
                if (type.ToDisplayString() == "Bifrost.Services.OperationKey"
                    && node.Children.Count() == 1 && node.Children.First().Kind == OperationKind.Argument)
                {
                    return this.Lower(node.Children.First());
                }

                var serialized = this.CollectSerializedConstructMembers(type);
                var members = new Dictionary<string, object?>(StringComparer.Ordinal);
                foreach (var part in node.Children)
                {
                    if (part.Kind == OperationKind.Argument)
                    {
                        this.ApplyConstructArgument(part, serialized, members);
                        continue;
                    }

                    this.ApplyConstructInitializer(part, serialized, members);
                }

                foreach (var item in serialized)
                {
                    if (!members.ContainsKey(item.JsonName))
                    {
                        members[item.JsonName] = this.Default(item.Type);
                    }
                }

                return Expression("object", ("members", members));
            }

            private List<(string Name, string JsonName, ITypeSymbol Type, ISymbol Symbol)> CollectSerializedConstructMembers(
                INamedTypeSymbol type)
            {
                var serialized = new List<(string Name, string JsonName, ITypeSymbol Type, ISymbol Symbol)>();
                var overridden = new HashSet<ISymbol>(SymbolEqualityComparer.Default);
                var seenJsonNames = new HashSet<string>(StringComparer.Ordinal);
                for (var current = type; current is not null && current.SpecialType != SpecialType.System_Object; current = current.BaseType)
                {
                    foreach (var member in current.GetMembers())
                    {
                        this.CollectSingleConstructMember(member, overridden, seenJsonNames, serialized);
                    }
                }

                return serialized;
            }

            private void CollectSingleConstructMember(
                ISymbol member,
                HashSet<ISymbol> overridden,
                HashSet<string> seenJsonNames,
                List<(string Name, string JsonName, ITypeSymbol Type, ISymbol Symbol)> serialized)
            {
                if (member.IsStatic || member.IsImplicitlyDeclared)
                {
                    return;
                }

                if (member is IPropertySymbol { OverriddenProperty: { } overriddenBase })
                {
                    RecordOverriddenAncestors(overriddenBase, overridden);
                }

                if (overridden.Contains(member))
                {
                    return;
                }

                var attributes = member.GetAttributes();
                var included = attributes.Any(static a =>
                    a.AttributeClass?.ToDisplayString() == "System.Text.Json.Serialization.JsonIncludeAttribute");
                ITypeSymbol? memberType = member switch
                {
                    IFieldSymbol field when included => field.Type,
                    IPropertySymbol { IsIndexer: false } property when included ||
                        property.GetMethod?.DeclaredAccessibility == Accessibility.Public => property.Type,
                    _ => null,
                };
                if (memberType is null || this.IsIgnoredConstructMember(attributes))
                {
                    return;
                }

                var jsonName = SerializedContractWalker.JsonName(member);
                if (!seenJsonNames.Add(jsonName))
                {
                    throw this.Refuse("duplicate serialized member names");
                }

                serialized.Add((member.Name, jsonName, memberType, member));
            }

            private static void RecordOverriddenAncestors(IPropertySymbol overriddenBase, HashSet<ISymbol> overridden)
            {
                for (var ancestor = overriddenBase; ancestor is not null; ancestor = ancestor.OverriddenProperty)
                {
                    overridden.Add(ancestor);
                }
            }

            private bool IsIgnoredConstructMember(ImmutableArray<AttributeData> attributes)
            {
                var ignore = attributes.FirstOrDefault(static a =>
                    a.AttributeClass?.ToDisplayString() == "System.Text.Json.Serialization.JsonIgnoreAttribute");
                if (ignore is null)
                {
                    return false;
                }

                var conditionArg = ignore.NamedArguments.FirstOrDefault(static pair => pair.Key == "Condition");
                if (conditionArg.Key is null || conditionArg.Value.Value is 1)
                {
                    return true;
                }

                if (conditionArg.Value.Value is not 0)
                {
                    throw this.Refuse("a member that the serializer writes only under a condition");
                }

                return false;
            }

            private void ApplyConstructArgument(
                Node part,
                List<(string Name, string JsonName, ITypeSymbol Type, ISymbol Symbol)> serialized,
                Dictionary<string, object?> members)
            {
                var parameterName = part.Symbol?.Name;
                var matched = serialized.FirstOrDefault(p => p.Name == parameterName);
                if (matched.Symbol is null)
                {
                    throw this.Refuse("a constructor argument that is not a serialized member");
                }

                members[matched.JsonName] = this.Lower(part, IntegralWidth(matched.Type));
            }

            private void ApplyConstructInitializer(
                Node part,
                List<(string Name, string JsonName, ITypeSymbol Type, ISymbol Symbol)> serialized,
                Dictionary<string, object?> members)
            {
                foreach (var assignment in part.Children)
                {
                    if (assignment.Children[0].Symbol is not IPropertySymbol assignedProperty)
                    {
                        throw this.Refuse("a member assignment that is not a property");
                    }

                    var property = this.RequireSerializedProperty(assignedProperty);
                    var matched = FindSerializedPropertyMatch(serialized, property);
                    if (matched.Symbol is null)
                    {
                        throw this.Refuse("an initializer assignment that is not a serialized member");
                    }

                    members[matched.JsonName] = this.Lower(assignment.Children[1], IntegralWidth(matched.Type));
                }
            }

            private static (string Name, string JsonName, ITypeSymbol Type, ISymbol Symbol) FindSerializedPropertyMatch(
                List<(string Name, string JsonName, ITypeSymbol Type, ISymbol Symbol)> serialized,
                IPropertySymbol property) =>
                serialized.FirstOrDefault(p =>
                    SymbolEqualityComparer.Default.Equals(p.Symbol, property)
                    || (p.Symbol is IPropertySymbol candidate && OverridesOrMatches(candidate, property)));

            private static bool OverridesOrMatches(IPropertySymbol derived, IPropertySymbol target)
            {
                for (var current = derived; current is not null; current = current.OverriddenProperty)
                {
                    if (SymbolEqualityComparer.Default.Equals(current, target))
                    {
                        return true;
                    }
                }

                return false;
            }
        }
    }

    private bool CanName(ITypeSymbol type) =>
        type.TypeKind is not (TypeKind.Error or TypeKind.Dynamic or TypeKind.TypeParameter or TypeKind.Pointer or TypeKind.FunctionPointer)
        && this.compilation.IsSymbolAccessibleWithin(type, this.compilation.Assembly)
        && type switch
        {
            IArrayTypeSymbol array => this.CanName(array.ElementType),
            INamedTypeSymbol named => !named.IsFileLocal && named.TypeArguments.All(this.CanName)
                && (named.ContainingType is null || this.CanName(named.ContainingType)),
            _ => false,
        };

    private CheckedInlineExpression.Node LowerBody(IBlockOperation body, bool selector)
    {
        if (body.Operations.Length != 1 || body.Operations[0] is not IReturnOperation { ReturnedValue: { } value })
        {
            throw UnsafeBinding(body);
        }

        return this.LowerExpression(value, selector);
    }

    private CheckedInlineExpression.Node LowerExpression(
        IOperation operation,
        bool selector,
        Func<IOperation, CheckedInlineExpression.Node?>? substitute = null)
    {
        this.cancellationToken.ThrowIfCancellationRequested();
        if (operation.Type is { } type && !this.CanName(type))
        {
            throw UnsafeBinding(operation);
        }

        var value = substitute?.Invoke(operation) ?? this.LowerValue(operation, selector, substitute);
        value = value with { Location = operation.Syntax.GetLocation() };
        if (operation.IsImplicit)
        {
            return value;
        }

        return IsNullSuppressedSyntax(operation.Syntax)
            ? value with { SuppressNullableWarning = true }
            : value;
    }

    private static bool IsNullSuppressedSyntax(SyntaxNode syntax)
    {
        var unwrappedTarget = syntax is ExpressionSyntax expression
            ? RoslynUnwrap.Parens(expression)
            : syntax;
        foreach (var ancestor in syntax.Ancestors())
        {
            if (ancestor is ParenthesizedExpressionSyntax)
            {
                continue;
            }

            return ancestor is PostfixUnaryExpressionSyntax postfix
                && postfix.IsKind(SyntaxKind.SuppressNullableWarningExpression)
                && ReferenceEquals(RoslynUnwrap.Parens(postfix.Operand), unwrappedTarget);
        }

        return false;
    }

    private CheckedInlineExpression.Node LowerValue(
        IOperation operation,
        bool selector,
        Func<IOperation, CheckedInlineExpression.Node?>? substitute = null)
    {
        var kind = operation.Kind;
        var result = operation.Type;
        CheckedInlineExpression.Node Lower(IOperation child) => this.LowerExpression(child, selector, substitute);

        switch (operation)
        {
            case IParameterReferenceOperation parameter:
                return new(kind, result, [], parameter.Parameter);
            case ILiteralOperation literal:
                return new(kind, result, [], Constant: literal.ConstantValue.Value);
            case IDefaultValueOperation:
            case IDiscardPatternOperation:
                return new(kind, result, []);
            case IFieldReferenceOperation { Field: { HasConstantValue: true } field } when
                field.Type.TypeKind != TypeKind.Enum || this.compilation.IsSymbolAccessibleWithin(field, this.compilation.Assembly):
                return new(kind, result, [], field, field.ConstantValue);
            case IPropertyReferenceOperation { Instance: { } sequence, Property: { Name: "Length", IsIndexer: false } length }
                when IsSequence(sequence.Type) && (length.ContainingType.SpecialType == SpecialType.System_Array || IsImmutableArray(length.ContainingType)):
                return new(kind, result, [Lower(sequence)], length);
            case IPropertyReferenceOperation { Instance: { } list, Property.IsIndexer: true, Arguments.Length: 1 } indexer
                when IsImmutableArray(list.Type) && indexer.Arguments[0].Value.Type?.SpecialType == SpecialType.System_Int32:
                return new(OperationKind.ArrayElementReference, result, [Lower(list), Lower(indexer.Arguments[0].Value)]);
            case IArrayElementReferenceOperation { Indices.Length: 1 } element
                when element.ArrayReference.Type is IArrayTypeSymbol { Rank: 1 } && element.Indices[0].Type?.SpecialType == SpecialType.System_Int32:
                return new(kind, result, [Lower(element.ArrayReference), Lower(element.Indices[0])]);
            case IInterpolatedStringOperation interpolation when interpolation.Parts.All(IsPlainPart):
                return new(kind, result, [.. interpolation.Parts.Select(part => part is IInterpolationOperation hole
                    ? Lower(hole.Expression)
                    : new CheckedInlineExpression.Node(OperationKind.Literal, result, [],
                        Constant: ((IInterpolatedStringTextOperation)part).Text.ConstantValue.Value))]);
            case IPropertyReferenceOperation { Instance: { } receiver } property when this.IsRecordProperty(property.Property):
                return new(kind, result, [Lower(receiver)], property.Property);
            case IInstanceReferenceOperation { IsImplicit: true, ReferenceKind: InstanceReferenceKind.ImplicitReceiver }:
                return new(kind, result, []);
            case IObjectCreationOperation { Constructor: { } ctor } creation when this.IsDataRecord(ctor.ContainingType)
                && this.compilation.IsSymbolAccessibleWithin(ctor, this.compilation.Assembly)
                && (this.IsFrameworkValueRecord(ctor.ContainingType)
                    || ctor.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax() is RecordDeclarationSyntax):
                return new(kind, result, [.. creation.ChildOperations.Select(Lower)], ctor);
            case IArgumentOperation argument when argument.Parameter is not null
                && BuiltIn(argument.InConversion) && BuiltIn(argument.OutConversion):
                return new(kind, result, [Lower(argument.Value)], argument.Parameter, Conversion: argument.InConversion);
            case IWithOperation { Type: INamedTypeSymbol record } copy when this.IsDataRecord(record)
                && (this.IsFrameworkValueRecord(record) || record.IsValueType || copy.CloneMethod is { IsImplicitlyDeclared: true }
                    && record.InstanceConstructors.Any(c => c.IsImplicitlyDeclared && c.Parameters.Length == 1
                        && AuthoringSymbols.Is(c.Parameters[0].Type, record))):
                return new(kind, result, [Lower(copy.Operand), Lower(copy.Initializer)], copy.CloneMethod);
            case IObjectOrCollectionInitializerOperation initializer:
                return new(kind, result, [.. initializer.Initializers.Select(Lower)]);
            case ISimpleAssignmentOperation
                {
                    Parent: IObjectOrCollectionInitializerOperation,
                    Target: IPropertyReferenceOperation { Instance: IInstanceReferenceOperation { IsImplicit: true }, Property.SetMethod: { } setter },
                } assignment when this.compilation.IsSymbolAccessibleWithin(setter, this.compilation.Assembly):
                return new(kind, result, [Lower(assignment.Target), Lower(assignment.Value)], setter);
            case IConversionOperation conversion when conversion.OperatorMethod is null && BuiltIn(conversion.Conversion):
                return new(kind, result, [Lower(conversion.Operand)], Conversion: conversion.Conversion,
                    Checked: conversion.IsChecked, Implicit: conversion.IsImplicit, TryCast: conversion.IsTryCast);
            case ICoalesceOperation coalesce:
                var value = Lower(coalesce.Value);
                if (!BuiltIn(coalesce.ValueConversion))
                {
                    throw UnsafeBinding(coalesce.Value);
                }

                return new(kind, result, [value, Lower(coalesce.WhenNull)], Conversion: coalesce.ValueConversion);
            case IBinaryOperation binary when binary.Syntax is BinaryExpressionSyntax syntax:
                var left = Lower(binary.LeftOperand);
                var right = Lower(binary.RightOperand);
                if ((binary.OperatorMethod is not null && (binary.IsLifted || !this.IsTimeOperator(binary.OperatorMethod))) ||
                    (result?.SpecialType == SpecialType.System_String &&
                    (left.Type?.SpecialType != SpecialType.System_String || right.Type?.SpecialType != SpecialType.System_String)))
                {
                    throw UnsafeBinding(binary);
                }

                return new(kind, result, [left, right], binary.OperatorMethod, Token: syntax.OperatorToken.Kind(), Checked: binary.IsChecked,
                    Lifted: binary.IsLifted);
            case IUnaryOperation unary when unary.OperatorMethod is null && unary.Syntax is PrefixUnaryExpressionSyntax prefix:
                return new(kind, result, [Lower(unary.Operand)], Token: prefix.OperatorToken.Kind(),
                    Constant: unary.Operand is ILiteralOperation && unary.ConstantValue.HasValue ? unary.ConstantValue.Value : null,
                    Checked: unary.IsChecked, Lifted: unary.IsLifted);
            case IConditionalOperation { WhenFalse: { } otherwise, IsRef: false } conditional:
                return new(kind, result, [Lower(conditional.Condition), Lower(conditional.WhenTrue), Lower(otherwise)]);
            case IIsPatternOperation test:
                return new(kind, result, [Lower(test.Value), Lower(test.Pattern)]);
            case IConstantPatternOperation constant:
                return new(kind, result, [Lower(constant.Value)]);
            case ITypePatternOperation pattern when this.CanName(pattern.MatchedType):
                return new(kind, pattern.MatchedType, []);
            case IRelationalPatternOperation relational when relational.Syntax is RelationalPatternSyntax comparison:
                return new(kind, result, [Lower(relational.Value)], Token: comparison.OperatorToken.Kind());
            case ISwitchExpressionOperation choice when choice.IsExhaustive:
                return new(kind, result, [Lower(choice.Value), .. choice.Arms.Select(Lower)]);
            case ISwitchExpressionArmOperation { Guard: null } arm:
                return new(kind, result, [Lower(arm.Pattern), Lower(arm.Value)]);
            case ISwitchExpressionArmOperation { Guard: { } guard } when selector:
                throw RouteError(guard, "Move switch guards into the recorded state or use unguarded patterns.");
            case ISwitchExpressionOperation when selector:
                throw RouteError(operation, "Cover all selector inputs with an exhaustive switch expression.");
            case IInvocationOperation call when call.TargetMethod.IsStatic && this.IsType(call.TargetMethod.ContainingType, "System.TimeSpan")
                && call.TargetMethod.Name is "FromDays" or "FromHours" or "FromMinutes" or "FromSeconds" or "FromMilliseconds" or "FromTicks":
                return new(kind, result, [.. call.Arguments.Select(Lower)], call.TargetMethod);
            default:
                throw UnsafeBinding(operation);
        }

        static bool BuiltIn(CommonConversion conversion) =>
            conversion.Exists && !conversion.IsUserDefined && conversion.MethodSymbol is null;

        static bool IsPlainPart(IInterpolatedStringContentOperation part) => part switch
        {
            IInterpolatedStringTextOperation { Text.ConstantValue: { HasValue: true, Value: string } } => true,
            IInterpolationOperation { Alignment: null, FormatString: null, Expression.Type: { } type } =>
                type.SpecialType is SpecialType.System_String or SpecialType.System_Int32 or SpecialType.System_Int64
                    or SpecialType.System_Int16 or SpecialType.System_Byte or SpecialType.System_SByte or SpecialType.System_UInt16
                    or SpecialType.System_UInt32 or SpecialType.System_UInt64,
            _ => false,
        };
    }

    /// <summary>
    /// Tells whether an operator of <see cref="DateTimeOffset"/> or <see cref="TimeSpan"/> is one that a binding may use:
    /// addition, subtraction, equality or order. Both the C# binding and the portable evaluator define each of them.
    /// </summary>
    private bool IsTimeOperator(IMethodSymbol method) =>
        method is { MethodKind: MethodKind.UserDefinedOperator, IsStatic: true, Parameters.Length: 2 }
        && (this.IsType(method.ContainingType, "System.DateTimeOffset") || this.IsType(method.ContainingType, "System.TimeSpan"))
        && method.Name is "op_Addition" or "op_Subtraction" or "op_Equality" or "op_Inequality" or "op_LessThan"
            or "op_LessThanOrEqual" or "op_GreaterThan" or "op_GreaterThanOrEqual";

    /// <summary>Tells whether a type is a one-dimensional array or an immutable array: a sequence with a length and an index.</summary>
    private static bool IsSequence(ITypeSymbol? type) => type is IArrayTypeSymbol { Rank: 1 } || IsImmutableArray(type);

    private static bool IsImmutableArray(ITypeSymbol? type) =>
        type is INamedTypeSymbol { MetadataName: "ImmutableArray`1", ContainingNamespace: { Name: "Immutable" } container }
        && container.ContainingNamespace is { Name: "Collections", ContainingNamespace: { Name: "System", ContainingNamespace.IsGlobalNamespace: true } };
}
