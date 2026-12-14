// =============================================================================
// <copyright file="ServiceDeclarationPipeline.InlineBindings.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;

namespace Bifrost.Generators.Services;

internal static partial class ServiceDeclarationPipeline
{
    private static BindingCall EmitInlineBinding(Compilation compilation, IMethodSymbol method, int index, StringBuilder accessors)
    {
        var lambda = (LambdaExpressionSyntax)method.DeclaringSyntaxReferences.Single().GetSyntax();
        var model = compilation.GetSemanticModel(lambda.SyntaxTree);
        var name = "Inline" + index.ToString(CultureInfo.InvariantCulture);
        var names = new HashSet<string>(method.Parameters.Select(p => p.Name), StringComparer.Ordinal);
        var parameters = method.Parameters.Select(p =>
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
        var expression = new InlineNames(model).Visit(lambda.Body)!.NormalizeWhitespace().ToFullString();
        accessors.Append("        private static ").Append(method.ReturnType.ToDisplayString(BindingTypeFormat))
            .Append(' ').Append(name).Append('(').Append(string.Join(", ", parameters)).Append(") => ")
            .Append(expression).Append(";\n");
        return new(name, false, null);
    }

    /// <summary>Preserves symbols when moving an expression from its source file into the catalog namespace.</summary>
    private sealed class InlineNames(SemanticModel model) : CSharpSyntaxRewriter
    {
        private static string ConstantExpression(IFieldSymbol field)
        {
            var value = field.ConstantValue;
            var literal = value switch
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
            return "((" + field.Type.ToDisplayString(BindingTypeFormat) + ")" + literal + ")";
        }

        public override SyntaxNode? Visit(SyntaxNode? node)
        {
            if (node is ExpressionSyntax expression && node is IdentifierNameSyntax or QualifiedNameSyntax
                or AliasQualifiedNameSyntax or GenericNameSyntax or MemberAccessExpressionSyntax)
            {
                switch (model.GetSymbolInfo(expression).Symbol)
                {
                    case INamedTypeSymbol type:
                        return SyntaxFactory.ParseTypeName(type.ToDisplayString(BindingTypeFormat)).WithTriviaFrom(node);
                    case IFieldSymbol { HasConstantValue: true, Type.TypeKind: TypeKind.Enum } member:
                        return SyntaxFactory.ParseExpression(member.ContainingType.ToDisplayString(BindingTypeFormat) + ".@" + member.Name)
                            .WithTriviaFrom(node);
                    case IFieldSymbol { HasConstantValue: true } field:
                        return SyntaxFactory.ParseExpression(ConstantExpression(field))
                            .WithTriviaFrom(node);
                    case IMethodSymbol { IsStatic: true } method when node.Parent is InvocationExpressionSyntax:
                        return SyntaxFactory.ParseExpression(method.ContainingType.ToDisplayString(BindingTypeFormat) + "." + method.Name)
                            .WithTriviaFrom(node);
                }
            }

            return base.Visit(node);
        }
    }
}
