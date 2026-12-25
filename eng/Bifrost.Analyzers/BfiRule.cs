// =============================================================================
// <copyright file="BfiRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.CodeAnalysis;

namespace Bifrost.Analyzers;

/// <summary>One entry of <see cref="BfiCatalog"/>: a stable id with its text and invariant.</summary>
internal sealed class BfiRule
{
    /// <summary>Initializes a new instance of the <see cref="BfiRule"/> class.</summary>
    /// <param name="id">The stable diagnostic id.</param>
    /// <param name="invariant">The invariant that the rule enforces, such as <c>U-10</c>.</param>
    /// <param name="title">The diagnostic title.</param>
    /// <param name="message">The message format, with the forbidden symbol, the place and the entry point as arguments.</param>
    /// <param name="entryPoint">The permitted alternative when the scope file names none.</param>
    /// <param name="implemented">Whether the analyzer implements the rule in this release.</param>
    public BfiRule(string id, string invariant, string title, string message, string entryPoint, bool implemented)
    {
        this.Id = id;
        this.Invariant = invariant;
        this.Title = title;
        this.MessageFormat = message + " (" + invariant + ")";
        this.EntryPoint = entryPoint;
        this.Implemented = implemented;
        this.Descriptor = new DiagnosticDescriptor(
            id,
            title,
            this.MessageFormat,
            BfiCatalog.Category,
            DiagnosticSeverity.Error,
            isEnabledByDefault: true,
            description: title + ". Enforces " + invariant + ".",
            customTags: id == BfiCatalog.Bfi000
                ? new[] { WellKnownDiagnosticTags.CompilationEnd, WellKnownDiagnosticTags.NotConfigurable }
                : new[] { WellKnownDiagnosticTags.NotConfigurable });
    }

    /// <summary>Gets the stable diagnostic id.</summary>
    public string Id { get; }

    /// <summary>Gets the invariant that the rule enforces.</summary>
    public string Invariant { get; }

    /// <summary>Gets the diagnostic title.</summary>
    public string Title { get; }

    /// <summary>Gets the message format, which ends with the invariant.</summary>
    public string MessageFormat { get; }

    /// <summary>Gets the default permitted alternative.</summary>
    public string EntryPoint { get; }

    /// <summary>Gets a value indicating whether the analyzer implements the rule.</summary>
    public bool Implemented { get; }

    /// <summary>Gets the descriptor that the analyzer reports.</summary>
    public DiagnosticDescriptor Descriptor { get; }
}
