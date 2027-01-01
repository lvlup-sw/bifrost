// -----------------------------------------------------------------------
// <copyright file="SyntaxHelperTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Bifrost.Generators.Helpers;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Bifrost.Generators.Tests.Helpers;

/// <summary>
/// Unit tests for <see cref="SyntaxHelper"/>.
/// </summary>
[Property("Category", "Unit")]
public sealed class SyntaxHelperTests
{
    [Test]
    public async Task StripTransparent_ParenthesizedInvocation_ReturnsInnerInvocation()
    {
        var parsed = SyntaxFactory.ParseExpression("((obj.Then()))");
        var stripped = SyntaxHelper.StripTransparent(parsed);
        await Assert.That(stripped).IsTypeOf<InvocationExpressionSyntax>();
    }
}
