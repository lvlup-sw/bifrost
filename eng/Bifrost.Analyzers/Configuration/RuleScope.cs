// =============================================================================
// <copyright file="RuleScope.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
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
    /// <param name="boundaries">For BFI004/BFI016: the types whose members are the protected boundary.</param>
    /// <param name="identityTypes">For BFI004: the typed identities that may not be defaulted.</param>
    /// <param name="deterministic">For BFI005: the designated deterministic types.</param>
    /// <param name="symbols">For BFI002/BFI003/BFI005/BFI006: restricted or ambient symbols.</param>
    /// <param name="catalogs">For BFI007: the position catalogs that must carry their declaration.</param>
    /// <param name="closedOutcomes">For BFI009/BFI015: the closed outcome types.</param>
    /// <param name="owners">Authorized owner types exempt from a rule (BFI002/006/008/012/017/018).</param>
    /// <param name="participants">Enlisted participant types (BFI002).</param>
    /// <param name="stagingTypes">Staging path types (BFI003).</param>
    /// <param name="receipts">Required post-commit or admission receipt types (BFI003/006).</param>
    /// <param name="scopedResources">Must-scope resource types (BFI011).</param>
    /// <param name="checkDurationNarrowing">For BFI004: whether to reject lossy 32-bit int millisecond narrowing on TimeSpan values.</param>
    /// <param name="lists">For BFI019 to BFI026: the named string lists that the rule declares, each empty when the file does not carry it.</param>
    /// <param name="settings">For BFI019 to BFI026: the named values that the rule declares, each <see langword="null"/> when the file does not carry it.</param>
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
        ImmutableArray<string> closedOutcomes,
        ImmutableArray<string> owners = default,
        ImmutableArray<string> participants = default,
        ImmutableArray<string> stagingTypes = default,
        ImmutableArray<string> receipts = default,
        ImmutableArray<string> scopedResources = default,
        bool checkDurationNarrowing = false,
        ImmutableDictionary<string, ImmutableArray<string>>? lists = null,
        ImmutableDictionary<string, string?>? settings = null)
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
        this.Owners = owners.IsDefault ? ImmutableArray<string>.Empty : owners;
        this.Participants = participants.IsDefault ? ImmutableArray<string>.Empty : participants;
        this.StagingTypes = stagingTypes.IsDefault ? ImmutableArray<string>.Empty : stagingTypes;
        this.Receipts = receipts.IsDefault ? ImmutableArray<string>.Empty : receipts;
        this.ScopedResources = scopedResources.IsDefault ? ImmutableArray<string>.Empty : scopedResources;
        this.CheckDurationNarrowing = checkDurationNarrowing;
        this.Lists = lists ?? ImmutableDictionary.Create<string, ImmutableArray<string>>(StringComparer.Ordinal);
        this.Settings = settings ?? ImmutableDictionary.Create<string, string?>(StringComparer.Ordinal);
    }

    /// <summary>Gets the rule id.</summary>
    public string Id { get; }

    /// <summary>Gets the permitted alternative that diagnostics of the rule name.</summary>
    public string EntryPoint { get; }

    /// <summary>Gets the projects in which the rule is active.</summary>
    public ImmutableArray<string> Projects { get; }

    /// <summary>Gets the restricted symbols and their owners (BFI001).</summary>
    public ImmutableArray<Restriction> Restrictions { get; }

    /// <summary>Gets the protected boundary types (BFI004, BFI016).</summary>
    public ImmutableArray<string> Boundaries { get; }

    /// <summary>Gets the typed identities (BFI004).</summary>
    public ImmutableArray<string> IdentityTypes { get; }

    /// <summary>Gets the deterministic types (BFI005).</summary>
    public ImmutableArray<string> Deterministic { get; }

    /// <summary>Gets the restricted or ambient symbols (BFI002, BFI003, BFI005, BFI006).</summary>
    public ImmutableArray<string> Symbols { get; }

    /// <summary>Gets the position catalogs (BFI007).</summary>
    public ImmutableArray<string> Catalogs { get; }

    /// <summary>Gets the closed outcome types (BFI009, BFI015).</summary>
    public ImmutableArray<string> ClosedOutcomes { get; }

    /// <summary>Gets the authorized owner types exempt from a rule.</summary>
    public ImmutableArray<string> Owners { get; }

    /// <summary>Gets the enlisted participant types (BFI002).</summary>
    public ImmutableArray<string> Participants { get; }

    /// <summary>Gets the staging path types (BFI003).</summary>
    public ImmutableArray<string> StagingTypes { get; }

    /// <summary>Gets the required post-commit or admission receipt types (BFI003, BFI006).</summary>
    public ImmutableArray<string> Receipts { get; }

    /// <summary>Gets the must-scope resource types (BFI011).</summary>
    public ImmutableArray<string> ScopedResources { get; }

    /// <summary>Gets a value indicating whether BFI004 checks 32-bit int millisecond narrowing on TimeSpan values.</summary>
    public bool CheckDurationNarrowing { get; }

    /// <summary>
    /// Gets the named string lists of the <c>lists</c> object (BFI019 to BFI026). It holds one entry for each name that
    /// the rule declares, so a declared list that the file omits is empty. Read one list with <see cref="List"/>.
    /// </summary>
    public ImmutableDictionary<string, ImmutableArray<string>> Lists { get; }

    /// <summary>
    /// Gets the named values of the <c>settings</c> object (BFI019 to BFI026). It holds one entry for each name that
    /// the rule declares, so a declared value that the file omits is <see langword="null"/>. Read one value with
    /// <see cref="Setting"/>.
    /// </summary>
    public ImmutableDictionary<string, string?> Settings { get; }

    /// <summary>Gets one named string list of the <c>lists</c> object.</summary>
    /// <param name="name">A name that the rule declares in its <c>ListNames</c>.</param>
    /// <returns>The entries, empty when the scope file does not carry the list.</returns>
    /// <exception cref="KeyNotFoundException">
    /// The rule does not declare the name. The scope file cannot carry an undeclared name, so a read of one is an
    /// error of the rule and must not look like an empty list.
    /// </exception>
    public ImmutableArray<string> List(string name) =>
        this.Lists.TryGetValue(name, out var entries)
            ? entries
            : throw new KeyNotFoundException("Rule '" + this.Id + "' reads list '" + name + "', which its ListNames do not declare.");

    /// <summary>Gets one named value of the <c>settings</c> object.</summary>
    /// <param name="name">A name that the rule declares in its <c>SettingNames</c>.</param>
    /// <returns>The value, or <see langword="null"/> when the scope file does not carry it.</returns>
    /// <exception cref="KeyNotFoundException">The rule does not declare the name.</exception>
    public string? Setting(string name) =>
        this.Settings.TryGetValue(name, out var value)
            ? value
            : throw new KeyNotFoundException("Rule '" + this.Id + "' reads setting '" + name + "', which its SettingNames do not declare.");
}

/// <summary>One restriction: symbols that only the named owners or callers passing a required receipt may use.</summary>
internal sealed class Restriction
{
    /// <summary>Initializes a new instance of the <see cref="Restriction"/> class.</summary>
    /// <param name="symbols">The restricted symbols, each a type or a type member.</param>
    /// <param name="owners">The fully qualified metadata names of the owner types.</param>
    /// <param name="entryPoint">The permitted alternative for callers outside the owners.</param>
    /// <param name="receipts">Optional required receipt/token parameter types for BFI006.</param>
    public Restriction(
        ImmutableArray<string> symbols,
        ImmutableArray<string> owners,
        string entryPoint,
        ImmutableArray<string> receipts = default)
    {
        this.Symbols = symbols;
        this.Owners = owners;
        this.EntryPoint = entryPoint;
        this.Receipts = receipts.IsDefault ? ImmutableArray<string>.Empty : receipts;
    }

    /// <summary>Gets the restricted symbols.</summary>
    public ImmutableArray<string> Symbols { get; }

    /// <summary>Gets the owner type names.</summary>
    public ImmutableArray<string> Owners { get; }

    /// <summary>Gets the permitted alternative.</summary>
    public string EntryPoint { get; }

    /// <summary>Gets the optional required receipt or token types for this restriction.</summary>
    public ImmutableArray<string> Receipts { get; }
}
