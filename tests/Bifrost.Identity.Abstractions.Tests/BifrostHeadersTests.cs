// -----------------------------------------------------------------------
// <copyright file="BifrostHeadersTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Reflection;

namespace Bifrost.Identity.Abstractions.Tests;

/// <summary>
/// Verifies the <see cref="BifrostHeaders"/> constant values.
/// </summary>
/// <remarks>
/// Anchors DR-4. Constant values are part of the wire protocol — drift would
/// silently break basileus-side header propagation.
/// </remarks>
[Property("Category", "Unit")]
public class BifrostHeadersTests
{
    /// <summary>
    /// The workflow identity header constant is part of the wire protocol.
    /// </summary>
    [Test]
    public async Task BifrostHeaders_WorkflowIdentity_EqualsExpectedConstantValue()
    {
        await Assert.That(BifrostHeaders.WorkflowIdentity).IsEqualTo("x-bifrost-workflow-identity");
    }

    /// <summary>
    /// The agent identity header constant is part of the wire protocol.
    /// </summary>
    [Test]
    public async Task BifrostHeaders_AgentIdentity_EqualsExpectedConstantValue()
    {
        await Assert.That(BifrostHeaders.AgentIdentity).IsEqualTo("x-bifrost-agent-identity");
    }

    /// <summary>
    /// All public string constants must follow the <c>x-bifrost-</c> prefix convention.
    /// </summary>
    [Test]
    public async Task BifrostHeaders_AllKeys_FollowXBifrostPrefix()
    {
        var fields = typeof(BifrostHeaders)
            .GetFields(BindingFlags.Public | BindingFlags.Static)
            .Where(f => f.IsLiteral && !f.IsInitOnly && f.FieldType == typeof(string))
            .ToList();

        await Assert.That(fields.Count).IsGreaterThan(0);

        foreach (var f in fields)
        {
            var v = (string?)f.GetRawConstantValue();
            await Assert.That(v).IsNotNull();
            await Assert.That(v!.StartsWith("x-bifrost-", StringComparison.Ordinal)).IsTrue();
        }
    }

    /// <summary>
    /// All public string constants must be ASCII lower kebab-case so they survive
    /// case-insensitive HTTP header normalization and every transport's serializer.
    /// </summary>
    [Test]
    public async Task BifrostHeaders_AllKeys_AreAsciiLowerKebabCase()
    {
        var fields = typeof(BifrostHeaders)
            .GetFields(BindingFlags.Public | BindingFlags.Static)
            .Where(f => f.IsLiteral && !f.IsInitOnly && f.FieldType == typeof(string))
            .ToList();

        foreach (var f in fields)
        {
            var v = (string?)f.GetRawConstantValue();
            await Assert.That(v).IsNotNull();

            foreach (var c in v!)
            {
                var isLowerOrDigit = (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-';
                await Assert.That(isLowerOrDigit).IsTrue();
            }
        }
    }
}
