// =============================================================================
// <copyright file="ServiceDeclarationPipeline.InlineBindings.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;

using Node = Bifrost.Generators.Services.DeclarationInterpreter.CheckedInlineExpression.Node;

namespace Bifrost.Generators.Services;

internal static partial class ServiceDeclarationPipeline
{
    private static BindingCall EmitInlineBinding(DeclarationInterpreter.CheckedInlineExpression inline, int index, StringBuilder accessors)
    {
        var name = "Inline" + index.ToString(CultureInfo.InvariantCulture);
        IEnumerable<string> parameters;
        ITypeSymbol returnType;
        if (!inline.SyntheticParameters.IsDefaultOrEmpty)
        {
            parameters = inline.SyntheticParameters.Select(p =>
                p.Type.ToDisplayString(BindingTypeFormat) + " @" + p.Name);
            returnType = inline.SyntheticReturnType ?? inline.ReturnType;
        }
        else
        {
            var names = new HashSet<string>(inline.Parameters.Select(p => p.Name), StringComparer.Ordinal);
            parameters = inline.Parameters.Select(p =>
            {
                var parameterName = p.Name;
                if (p.IsDiscard)
                {
                    parameterName = "discard" + p.Ordinal.ToString(CultureInfo.InvariantCulture);
                    while (!names.Add(parameterName))
                    {
                        parameterName += "_";
                    }
                }

                return p.Type.ToDisplayString(BindingTypeFormat) + " @" + parameterName;
            });
            returnType = inline.ReturnType;
        }

        var expression = RenderInline(inline.Body);
        accessors.Append("        private static ").Append(returnType.ToDisplayString(BindingTypeFormat))
            .Append(' ').Append(name).Append('(').Append(string.Join(", ", parameters)).Append(") => ")
            .Append(expression).Append(";\n");
        return new(name, false, null);
    }

    private static string RenderInline(Node node)
    {
        var parts = node.Children;
        string Child(int index) => RenderInline(parts[index]);
        string TypeName() => node.Type!.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat);
        string Operator() => SyntaxFacts.GetText(node.Token);
        string Numeric(string operation) => (node.Checked ? "checked(" : "unchecked(") + operation + ")";
        string Arguments() => "(" + string.Join(", ", parts.Where(p => p.Kind == OperationKind.Argument).Select(RenderInline)) + ")";

        var expression = node.Kind switch
        {
            OperationKind.ParameterReference => "@" + (node.Constant as string ?? node.Symbol!.Name),
            OperationKind.Literal => Literal(node.Constant),
            OperationKind.DefaultValue => "default(" + TypeName() + ")",
            OperationKind.FieldReference when node.Type!.TypeKind == TypeKind.Enum => TypeName() + ".@" + node.Symbol!.Name,
            OperationKind.FieldReference => "((" + TypeName() + ")" + Literal(node.Constant) + ")",
            OperationKind.PropertyReference => (parts[0].Kind == OperationKind.InstanceReference ? string.Empty : "(" + Child(0) + ").")
                + "@" + node.Symbol!.Name,
            OperationKind.ObjectCreation => "new " + TypeName() + Arguments()
                + (parts.LastOrDefault() is { Kind: OperationKind.ObjectOrCollectionInitializer } init ? RenderInline(init) : string.Empty),
            OperationKind.Argument => "@" + node.Symbol!.Name + ": " + Child(0),
            OperationKind.With => "(" + Child(0) + " with " + Child(1) + ")",
            OperationKind.ObjectOrCollectionInitializer => "{ " + string.Join(", ", parts.Select(RenderInline)) + " }",
            OperationKind.SimpleAssignment => Child(0) + " = " + Child(1),
            OperationKind.Conversion when node.Implicit => Child(0),
            OperationKind.Conversion when node.TryCast => "(" + Child(0) + " as " + TypeName() + ")",
            OperationKind.Conversion => Numeric("(" + node.Type!.ToDisplayString(BindingTypeFormat) + ")(" + Child(0) + ")"),
            OperationKind.Coalesce => "(" + Child(0) + " ?? " + Child(1) + ")",
            OperationKind.Binary => Numeric(Child(0) + " " + Operator() + " " + Child(1)),
            OperationKind.Unary => Numeric(Operator() + "(" + Child(0) + ")"),
            OperationKind.Conditional => "(" + Child(0) + " ? " + Child(1) + " : " + Child(2) + ")",
            OperationKind.IsPattern => "(" + Child(0) + " is " + Child(1) + ")",
            OperationKind.ConstantPattern => Child(0),
            OperationKind.TypePattern => TypeName(),
            OperationKind.RelationalPattern => Operator() + " " + Child(0),
            OperationKind.DiscardPattern => "_",
            OperationKind.SwitchExpression => "(" + Child(0) + " switch { " + string.Join(", ", parts.Skip(1).Select(RenderInline)) + " })",
            OperationKind.SwitchExpressionArm => Child(0) + " => " + Child(1),
            OperationKind.Invocation => node.Symbol!.ContainingType.ToDisplayString(BindingTypeFormat) + "." + node.Symbol.Name + Arguments(),
            _ => throw new InvalidOperationException("Unexpected lowered expression."),
        };
        return node.SuppressNullableWarning ? "(" + expression + ")!" : expression;
    }

    private static string Literal(object? value) => value switch
    {
        null => "null",
        decimal number => SyntaxFactory.Literal(number).Text,
        double number when double.IsNaN(number) => "double.NaN",
        double number when double.IsPositiveInfinity(number) => "double.PositiveInfinity",
        double number when double.IsNegativeInfinity(number) => "double.NegativeInfinity",
        float number when float.IsNaN(number) => "float.NaN",
        float number when float.IsPositiveInfinity(number) => "float.PositiveInfinity",
        float number when float.IsNegativeInfinity(number) => "float.NegativeInfinity",
        double number => SyntaxFactory.Literal(number).Text,
        float number => SyntaxFactory.Literal(number).Text,
        long number => SyntaxFactory.Literal(number).Text,
        uint number => SyntaxFactory.Literal(number).Text,
        ulong number => SyntaxFactory.Literal(number).Text,
        _ => SymbolDisplay.FormatPrimitive(value, true, false),
    };
}
