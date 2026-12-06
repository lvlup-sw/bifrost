// =============================================================================
// <copyright file="DeclarationInterpreter.Locations.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Generators.ServiceModel.Compilation;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Operations;

namespace Strategos.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private readonly Dictionary<string, Location> locations = new(StringComparer.Ordinal);
    private Location? lastInvocation;

    internal Location? LastInvocation => this.lastInvocation;

    internal Location? Locate(string logicalPath)
    {
        var parent = logicalPath;
        while (parent.Length > 0)
        {
            if (this.locations.TryGetValue(parent, out var location))
            {
                return location;
            }

            var separator = parent.LastIndexOf('/');
            parent = separator < 0 ? string.Empty : parent.Substring(0, separator);
        }

        return null;
    }

    internal static DeclarationSourceLocation Source(Location location)
    {
        var span = location.GetLineSpan();
        var name = Path.GetFileName(span.Path.Replace('\\', '/'));
        return new(string.IsNullOrEmpty(name) ? null : name, span.StartLinePosition.Line + 1,
            span.StartLinePosition.Character + 1, null);
    }

    private static Location InvocationLocation(IOperation operation) => operation.Syntax switch
    {
        InvocationExpressionSyntax { Expression: MemberAccessExpressionSyntax member } => member.Name.GetLocation(),
        _ => operation.Syntax.GetLocation(),
    };
}
