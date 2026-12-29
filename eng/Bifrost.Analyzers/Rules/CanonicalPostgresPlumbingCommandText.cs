// =============================================================================
// <copyright file="CanonicalPostgresPlumbingCommandText.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Threading;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// Reads a command text of BFI020 and finds each part that is neither a constant nor a proof-carrying identifier.
/// </summary>
/// <remarks>
/// <para>
/// A hole of an interpolated string is valid only when it is a constant or its static type is a declared identifier
/// type (<c>QuotedPgIdentifier</c>, <c>QualifiedPgObject</c>). Nothing else is valid in a hole, not even a choice
/// between two constants: the choice belongs outside the string, between two whole texts.
/// </para>
/// <para>
/// An interpolated string and a <c>+</c> concatenation compile to the same text, so the operands of a concatenation
/// follow the rule of a hole, except that an operand may itself be an interpolated string, a concatenation, a
/// conditional or a <c>??</c> of valid parts. Without this, <c>"FROM " + table</c> would be the bypass of
/// <c>$"FROM {table}"</c>.
/// </para>
/// <para>
/// The text is followed through a conditional, through <c>??</c>, through a local with one initializer and through a
/// read-only field with an initializer, two steps at most. A diagnostic found behind a local or a field is reported
/// at the use, because two commands may use one local. A text that arrives any other way (a parameter, a property, a
/// method result, a reassigned local) is not followed; the rule reads what is written at the command, and the typed
/// identifier is what keeps the rest honest.
/// </para>
/// </remarks>
internal sealed class CanonicalPostgresPlumbingCommandText
{
    private const int MaxSteps = 2;
    private const int MaxTextLength = 48;

    private readonly HashSet<string> identifierTypes;
    private readonly ConcurrentDictionary<IFieldSymbol, ImmutableArray<string>> fields = new(SymbolEqualityComparer.Default);
    private readonly ConcurrentDictionary<IFieldSymbol, ImmutableArray<string>> operands = new(SymbolEqualityComparer.Default);

    /// <summary>Initializes a new instance of the <see cref="CanonicalPostgresPlumbingCommandText"/> class.</summary>
    /// <param name="identifierTypes">The fully qualified metadata names of the types that a hole may have.</param>
    public CanonicalPostgresPlumbingCommandText(HashSet<string> identifierTypes)
    {
        this.identifierTypes = identifierTypes;
    }

    /// <summary>Collects the invalid parts of a value that becomes a command text.</summary>
    /// <param name="value">The assigned value or the argument value.</param>
    /// <param name="appended">Whether the value is appended to an existing text, as with <c>+=</c>.</param>
    /// <param name="compilation">The compilation, for a field that another file declares.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The invalid parts, or <see langword="null"/> when the text is valid; nothing is allocated for a valid text.</returns>
    public List<Part>? InvalidParts(IOperation value, bool appended, Compilation compilation, CancellationToken cancellationToken)
    {
        var walk = new Walk(this, compilation, cancellationToken);
        walk.Visit(value, operand: appended, use: null, steps: 0);
        return walk.Found;
    }

    private static string Describe(string kind, IOperation part)
    {
        var text = part.Syntax.ToString();
        if (text.Length > MaxTextLength)
        {
            text = text.Substring(0, MaxTextLength - 3) + "...";
        }

        var type = part.Type?.ToDisplayString(SymbolDisplayFormat.MinimallyQualifiedFormat) ?? "an unknown type";
        return kind == "hole" ? "command text hole {" + text + "} of type " + type : "command text operand " + text + " of type " + type;
    }

    private static bool IsComposed(ExpressionSyntax? initializer)
    {
        var expression = RoslynUnwrap.Parens(initializer);
        return expression is InterpolatedStringExpressionSyntax or ConditionalExpressionSyntax
            || (expression is BinaryExpressionSyntax binary && (binary.IsKind(SyntaxKind.AddExpression) || binary.IsKind(SyntaxKind.CoalesceExpression)));
    }

    private bool IsIdentifier(ITypeSymbol? type) =>
        type is INamedTypeSymbol named && this.identifierTypes.Count != 0 && this.identifierTypes.Contains(TypeNames.FullName(named));

    /// <summary>
    /// Reads the initializer of a read-only field once per use mode for the compilation. The result is the default array when the
    /// field has no composed initializer, so the rule does not follow it; otherwise it holds the invalid parts.
    /// </summary>
    private ImmutableArray<string> InvalidPartsOf(IFieldSymbol field, bool operand, Compilation compilation, CancellationToken cancellationToken)
    {
        var cache = operand ? this.operands : this.fields;
        if (cache.TryGetValue(field, out var known))
        {
            return known;
        }

        if (!RoslynSymbols.TryGetFirstSyntax<VariableDeclaratorSyntax>(field, cancellationToken, out var declarator)
            || declarator.Initializer?.Value is not { } initializer
            || !IsComposed(initializer))
        {
            return cache.GetOrAdd(field, default(ImmutableArray<string>));
        }

        var walk = new Walk(this, compilation, cancellationToken);
        walk.Visit(compilation.GetSemanticModel(declarator.SyntaxTree).GetOperation(initializer, cancellationToken), operand, use: null, steps: MaxSteps);
        if (walk.Found is null)
        {
            return cache.GetOrAdd(field, ImmutableArray<string>.Empty);
        }

        var texts = ImmutableArray.CreateBuilder<string>(walk.Found.Count);
        foreach (var part in walk.Found)
        {
            texts.Add(part.Text + " in " + field.Name);
        }

        return cache.GetOrAdd(field, texts.ToImmutable());
    }

    /// <summary>One invalid part of a command text.</summary>
    internal readonly struct Part
    {
        /// <summary>Initializes a new instance of the <see cref="Part"/> struct.</summary>
        /// <param name="syntax">The node to report: the part, or the use of the local or field behind which it is.</param>
        /// <param name="text">The description of the part.</param>
        public Part(SyntaxNode syntax, string text)
        {
            this.Syntax = syntax;
            this.Text = text;
        }

        /// <summary>Gets the node to report.</summary>
        public SyntaxNode Syntax { get; }

        /// <summary>Gets the description of the part.</summary>
        public string Text { get; }
    }

    /// <summary>One read of one command text. It holds the list of findings, which stays unallocated for a valid text.</summary>
    private struct Walk
    {
        private readonly CanonicalPostgresPlumbingCommandText owner;
        private readonly Compilation compilation;
        private readonly CancellationToken cancellationToken;

        public Walk(CanonicalPostgresPlumbingCommandText owner, Compilation compilation, CancellationToken cancellationToken)
        {
            this.owner = owner;
            this.compilation = compilation;
            this.cancellationToken = cancellationToken;
            this.Found = null;
        }

        public List<Part>? Found { get; private set; }

        public void Visit(IOperation? wrapped, bool operand, SyntaxNode? use, int steps)
        {
            var value = RoslynUnwrap.ImplicitConversions(wrapped);
            if (value is IConversionOperation { OperatorMethod: null })
            {
                value = RoslynUnwrap.AllConversions(value);
            }

            if (value is null || value.ConstantValue.HasValue)
            {
                return;
            }

            switch (value)
            {
                case IInterpolatedStringOperation text:
                    this.VisitHoles(text, use);
                    return;
                case IBinaryOperation { OperatorKind: BinaryOperatorKind.Add, Type.SpecialType: SpecialType.System_String } concatenation:
                    this.Visit(concatenation.LeftOperand, operand: true, use, steps);
                    this.Visit(concatenation.RightOperand, operand: true, use, steps);
                    return;
                case IConditionalOperation choice:
                    this.Visit(choice.WhenTrue, operand, use, steps);
                    this.Visit(choice.WhenFalse, operand, use, steps);
                    return;
                case ICoalesceOperation fallback:
                    this.Visit(fallback.Value, operand, use, steps);
                    this.Visit(fallback.WhenNull, operand, use, steps);
                    return;
                case ILocalReferenceOperation local when steps < MaxSteps && this.VisitLocal(local, operand, use, steps):
                    return;
                case IFieldReferenceOperation field when steps < MaxSteps && this.VisitField(field, operand, use):
                    return;
            }

            if (operand && !this.owner.IsIdentifier(value.Type))
            {
                this.Add(use ?? value.Syntax, Describe("operand", value));
            }
        }

        private void VisitHoles(IInterpolatedStringOperation text, SyntaxNode? use)
        {
            foreach (var content in text.Parts)
            {
                var hole = RoslynUnwrap.ImplicitConversions(HoleOf(content));
                if (hole is null || hole.ConstantValue.HasValue || this.owner.IsIdentifier(hole.Type))
                {
                    continue;
                }

                this.Add(use ?? content.Syntax, Describe("hole", hole));
            }
        }

        private static IOperation? HoleOf(IInterpolatedStringContentOperation content) => content switch
        {
            IInterpolationOperation interpolation => interpolation.Expression,
            IInterpolatedStringAppendOperation { Kind: OperationKind.InterpolatedStringAppendFormatted, AppendCall: IInvocationOperation { Arguments.Length: > 0 } call } =>
                call.Arguments[0].Value,
            _ => null,
        };

        private bool VisitLocal(ILocalReferenceOperation local, bool operand, SyntaxNode? use, int steps)
        {
            if (!RoslynSymbols.TryGetFirstSyntax<VariableDeclaratorSyntax>(local.Local, this.cancellationToken, out var declarator)
                || declarator.Initializer?.Value is not { } initializer
                || !IsComposed(initializer)
                || declarator.SyntaxTree != local.Syntax.SyntaxTree
                || local.SemanticModel is not { } model
                || LocalValues.IsReassigned(local))
            {
                return false;
            }

            this.Visit(model.GetOperation(initializer, this.cancellationToken), operand, use ?? local.Syntax, steps + 1);
            return true;
        }

        private bool VisitField(IFieldReferenceOperation field, bool operand, SyntaxNode? use)
        {
            if (!field.Field.IsReadOnly || field.Field.Type.SpecialType != SpecialType.System_String)
            {
                return false;
            }

            var texts = this.owner.InvalidPartsOf(field.Field, operand, this.compilation, this.cancellationToken);
            if (texts.IsDefault)
            {
                return false;
            }

            foreach (var text in texts)
            {
                this.Add(use ?? field.Syntax, text);
            }

            return true;
        }

        private void Add(SyntaxNode syntax, string text)
        {
            this.Found ??= new List<Part>();
            this.Found.Add(new Part(syntax, text));
        }
    }
}
