// =============================================================================
// <copyright file="SeverityGuard.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Threading;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// Finds build settings that change the severity of a BFI id. <c>NoWarn</c>,
/// <c>WarningsNotAsErrors</c>, a rule set, a <c>.globalconfig</c> or <c>.editorconfig</c> entry
/// <c>dotnet_diagnostic.BFInnn.severity</c>, and a category or all-analyzer severity key reach the
/// compiler as effective options of the compilation. The guard reads those effective options, so a
/// setting from the project file, a shared props file, a configuration file or the command line is
/// found the same way. Each setting other than <c>error</c> is reported as <c>BFI000</c>, for every
/// product compilation and for every BFI id, also before a rule is active. The only way to turn a
/// rule off is a recorded exception in <c>eng/conventions/exceptions.json</c>.
/// </summary>
internal static class SeverityGuard
{
    private const string AllAnalyzersKey = "dotnet_analyzer_diagnostic.severity";

    private const string CategoryKey = "dotnet_analyzer_diagnostic.category-" + BfiCatalog.Category + ".severity";

    /// <summary>Lists each setting of the compilation that changes the severity of a BFI id.</summary>
    /// <param name="compilation">The compilation.</param>
    /// <param name="options">The analyzer options of the compilation.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>One description per setting.</returns>
    public static IReadOnlyList<string> Find(Compilation compilation, AnalyzerOptions options, CancellationToken cancellationToken)
    {
        var found = new List<string>();
        var specific = compilation.Options.SpecificDiagnosticOptions;
        var trees = compilation.Options.SyntaxTreeOptionsProvider;
        foreach (var rule in BfiCatalog.All)
        {
            if (specific.TryGetValue(rule.Id, out var value) && Lowers(value))
            {
                found.Add("the project sets " + rule.Id + " to " + value + " with NoWarn, WarningsNotAsErrors or a rule set");
            }

            if (trees is null)
            {
                continue;
            }

            if (trees.TryGetGlobalDiagnosticValue(rule.Id, cancellationToken, out value) && Lowers(value))
            {
                found.Add("a global analyzer configuration sets dotnet_diagnostic." + rule.Id + ".severity to " + value);
            }

            foreach (var tree in compilation.SyntaxTrees)
            {
                if (!trees.TryGetDiagnosticValue(tree, rule.Id, cancellationToken, out value) || !Lowers(value))
                {
                    continue;
                }

                found.Add("an .editorconfig sets dotnet_diagnostic." + rule.Id + ".severity to " + value + " for " + tree.FilePath);
                break;
            }
        }

        foreach (var key in new[] { CategoryKey, AllAnalyzersKey })
        {
            if (options.AnalyzerConfigOptionsProvider.GlobalOptions.TryGetValue(key, out var text) && !IsError(text))
            {
                found.Add("a global analyzer configuration sets " + key + " to " + text);
                continue;
            }

            foreach (var tree in compilation.SyntaxTrees)
            {
                if (!options.AnalyzerConfigOptionsProvider.GetOptions(tree).TryGetValue(key, out text) || IsError(text))
                {
                    continue;
                }

                found.Add("an .editorconfig sets " + key + " to " + text + " for " + tree.FilePath);
                break;
            }
        }

        return found;
    }

    private static bool Lowers(ReportDiagnostic value) => value is not (ReportDiagnostic.Error or ReportDiagnostic.Default);

    private static bool IsError(string text) => string.Equals(text.Trim(), "error", StringComparison.OrdinalIgnoreCase);
}
