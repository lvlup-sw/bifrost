// =============================================================================
// <copyright file="InlineEmissionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Architecture.Tests;

/// <summary>Keep the declaration interpreter as the sole authority over inline workflow expressions.</summary>
public sealed class InlineEmissionTests
{
    [Test]
    public async Task InlineEmissionRequiresCheckedExpressions()
    {
        const string root = "src/Bifrost.Generators/Services/";
        var emitter = File.ReadAllText(RepoTree.RequireFile(root + "ServiceDeclarationPipeline.InlineBindings.cs"));
        await Assert.That(emitter).Contains("EmitInlineBinding(DeclarationInterpreter.CheckedInlineExpression");
        foreach (var forbidden in new[] { "IMethodSymbol", "SemanticModel", "GetSyntax(", "DeclaringSyntaxReferences", "IOperation" })
        {
            await Assert.That(emitter.Contains(forbidden, StringComparison.Ordinal)).IsFalse().Because(forbidden);
        }

        var binding = File.ReadAllText(RepoTree.RequireFile(root + "CheckedInlineExpression.cs"));
        await Assert.That(binding).Contains("private CheckedInlineExpression(");
        await Assert.That(binding).Contains("MethodKind: MethodKind.Ordinary");
        foreach (var path in Directory.EnumerateFiles(RepoTree.RequireDirectory(root), "ServiceDeclarationPipeline*.cs"))
        {
            var text = File.ReadAllText(path);
            foreach (var forbidden in new[] { "LambdaExpressionSyntax", "IAnonymousFunctionOperation", "MethodKind.AnonymousFunction" })
            {
                await Assert.That(text.Contains(forbidden, StringComparison.Ordinal)).IsFalse().Because(path + " " + forbidden);
            }
        }
    }
}
