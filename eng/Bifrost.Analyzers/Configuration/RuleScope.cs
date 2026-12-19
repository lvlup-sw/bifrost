// =============================================================================
// <copyright file="RuleScope.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;

namespace Bifrost.Analyzers.Configuration;

/// <summary>The scope of one rule in <c>scopes.json</c>.</summary>
internal sealed class RuleScope
{
    /// <summary>Initializes a new instance of the <see cref="RuleScope"/> class.</summary>
    /// <param name="id">The rule id.</param>
    /// <param name="entryPoint">The permitted alternative that diagnostics of the rule name.</param>
    /// <param name="projects">The projects (assembly names) in which the rule is active.</param>
    /// <param name="restrictions">For BFI001: the restricted symbols and their owners.</param>
    /// <param name="boundaries">For BFI004: the types whose members are the protected boundary.</param>
    /// <param name="identityTypes">For BFI004: the typed identities that may not be defaulted.</param>
    /// <param name="deterministic">For BFI005: the designated deterministic types.</param>
    /// <param name="symbols">For BFI005: the ambient time and entropy symbols.</param>
    /// <param name="catalogs">For BFI007: the position catalogs that must carry their declaration.</param>
    /// <param name="closedOutcomes">For BFI009: the closed outcome types.</param>
    public RuleScope(
        string id,
        string entryPoint,
        ImmutableArray<string> projects,
        ImmutableArray<Restriction> restrictions,
        ImmutableArray<string> boundaries,
        ImmutableArray<string> identityTypes,
        ImmutableArray<string> deterministic,
        ImmutableArray<string> symbols,
        ImmutableArray<string> catalogs,
        ImmutableArray<string> closedOutcomes)
    {
        this.Id = id;
        this.EntryPoint = entryPoint;
        this.Projects = projects;
        this.Restrictions = restrictions;
        this.Boundaries = boundaries;
        this.IdentityTypes = identityTypes;
        this.Deterministic = deterministic;
        this.Symbols = symbols;
        this.Catalogs = catalogs;
        this.ClosedOutcomes = closedOutcomes;
    }

    /// <summary>Gets the rule id.</summary>
    public string Id { get; }

    /// <summary>Gets the permitted alternative that diagnostics of the rule name.</summary>
    public string EntryPoint { get; }

    /// <summary>Gets the projects in which the rule is active.</summary>
    public ImmutableArray<string> Projects { get; }

    /// <summary>Gets the restricted symbols and their owners (BFI001).</summary>
    public ImmutableArray<Restriction> Restrictions { get; }

    /// <summary>Gets the protected boundary types (BFI004).</summary>
    public ImmutableArray<string> Boundaries { get; }

    /// <summary>Gets the typed identities (BFI004).</summary>
    public ImmutableArray<string> IdentityTypes { get; }

    /// <summary>Gets the deterministic types (BFI005).</summary>
    public ImmutableArray<string> Deterministic { get; }

    /// <summary>Gets the ambient time and entropy symbols (BFI005).</summary>
    public ImmutableArray<string> Symbols { get; }

    /// <summary>Gets the position catalogs (BFI007).</summary>
    public ImmutableArray<string> Catalogs { get; }

    /// <summary>Gets the closed outcome types (BFI009).</summary>
    public ImmutableArray<string> ClosedOutcomes { get; }
}

/// <summary>One BFI001 restriction: symbols that only the named owners may use.</summary>
internal sealed class Restriction
{
    /// <summary>Initializes a new instance of the <see cref="Restriction"/> class.</summary>
    /// <param name="symbols">The restricted symbols, each a type or a type member.</param>
    /// <param name="owners">The fully qualified metadata names of the owner types.</param>
    /// <param name="entryPoint">The permitted alternative for callers outside the owners.</param>
    public Restriction(ImmutableArray<string> symbols, ImmutableArray<string> owners, string entryPoint)
    {
        this.Symbols = symbols;
        this.Owners = owners;
        this.EntryPoint = entryPoint;
    }

    /// <summary>Gets the restricted symbols.</summary>
    public ImmutableArray<string> Symbols { get; }

    /// <summary>Gets the owner type names.</summary>
    public ImmutableArray<string> Owners { get; }

    /// <summary>Gets the permitted alternative.</summary>
    public string EntryPoint { get; }
}
