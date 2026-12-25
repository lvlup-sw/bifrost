// =============================================================================
// <copyright file="BfiCatalog.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using Microsoft.CodeAnalysis;

namespace Bifrost.Analyzers;

/// <summary>
/// The single source of every <c>BFI</c> diagnostic id, title, message, permitted
/// alternative and enforced invariant (U-5). No other code file quotes an id: rules,
/// tests and the duplicate-id check all read the entries below.
/// </summary>
/// <remarks>
/// Every message takes three arguments: <c>{0}</c> is the forbidden symbol, <c>{1}</c>
/// the place or owner it concerns and <c>{2}</c> the correct entry point. The entry
/// appends the invariant, so every diagnostic names all three as the design's
/// diagnostic contract requires.
/// </remarks>
internal static class BfiCatalog
{
    /// <summary>The id of the configuration diagnostic for an invalid scope file or exception list.</summary>
    public const string Bfi000 = "BFI000";

    /// <summary>The id of the rule against a raw persistence executor outside its declared owner.</summary>
    public const string Bfi001 = "BFI001";

    /// <summary>The id of the rule against an enlisted participant that commits or extracts its transaction.</summary>
    public const string Bfi002 = "BFI002";

    /// <summary>The id of the rule against dispatch or publication from a staging path.</summary>
    public const string Bfi003 = "BFI003";

    /// <summary>The id of the rule against an untyped or default identity at a protected boundary.</summary>
    public const string Bfi004 = "BFI004";

    /// <summary>The id of the rule against ambient time or entropy in deterministic code.</summary>
    public const string Bfi005 = "BFI005";

    /// <summary>The id of the rule against a bypass of a bounded writer.</summary>
    public const string Bfi006 = "BFI006";

    /// <summary>The id of the rule against a durable position without its bindings.</summary>
    public const string Bfi007 = "BFI007";

    /// <summary>The id of the rule against a timer or detached launch outside its lifecycle owner.</summary>
    public const string Bfi008 = "BFI008";

    /// <summary>The id of the rule against fallback consumption of a closed outcome.</summary>
    public const string Bfi009 = "BFI009";

    /// <summary>The id of the rule against a provider with a missing capability or test binding.</summary>
    public const string Bfi010 = "BFI010";

    /// <summary>The diagnostic category of every BFI rule.</summary>
    public const string Category = "Bifrost.Conventions";

    /// <summary>Gets the configuration entry, which reports an invalid scope file or exception list.</summary>
    public static BfiRule Configuration { get; } = new(
        Bfi000,
        "U-10",
        "The convention configuration is invalid",
        "Convention configuration '{0}' is invalid: {1}; correct it to {2}",
        "a scope file and an exception list that name only implemented catalog rules",
        implemented: true);

    /// <summary>Gets BFI001, the rule for U-10 and U-17.</summary>
    public static BfiRule RawPersistence { get; } = new(
        Bfi001,
        "U-10",
        "Raw persistence executor or protected mutation outside its declared owner",
        "'{0}' is a raw persistence executor or protected mutation that only {1} may use; call {2} instead",
        "the typed conditional store command of the declared owner",
        implemented: true);

    /// <summary>Gets BFI002, the rule for U-11.</summary>
    public static BfiRule EnlistedCommit { get; } = new(
        Bfi002,
        "U-11",
        "Commit, rollback, transaction extraction or ownership conversion by an enlisted participant",
        "'{0}' commits, rolls back or extracts the transaction of an enlisted participant in {1}; use {2} instead",
        "a stage through the enlisted view that returns to its owner",
        implemented: false);

    /// <summary>Gets BFI003, the rule for U-11.</summary>
    public static BfiRule StagedPublication { get; } = new(
        Bfi003,
        "U-11",
        "Direct dispatch, acknowledgement or publication from a staging path",
        "'{0}' dispatches, acknowledges or publishes from the staging path {1}; use {2} instead",
        "a durable intent or a receipt-consuming publisher",
        implemented: false);

    /// <summary>Gets BFI004, the rule for U-13 and U-17.</summary>
    public static BfiRule UntypedIdentity { get; } = new(
        Bfi004,
        "U-13",
        "Untyped or default identity at a protected boundary",
        "'{0}' is an untyped or default identity at the protected boundary {1}; use {2} instead",
        "a domain identity created by its approved codec",
        implemented: true);

    /// <summary>Gets BFI005, the rule for U-16.</summary>
    public static BfiRule AmbientTime { get; } = new(
        Bfi005,
        "U-16",
        "Ambient time or entropy in deterministic code",
        "'{0}' reads ambient time or entropy in the deterministic code {1}; use {2} instead",
        "recorded inputs or the approved clock for this domain",
        implemented: true);

    /// <summary>Gets BFI006, the rule for U-14.</summary>
    public static BfiRule BoundedWriter { get; } = new(
        Bfi006,
        "U-14",
        "Direct execution or bypass of a bounded writer in a capacity-managed component",
        "'{0}' executes outside the admission boundary of {1}; use {2} instead",
        "the reservation-taking executor or an owner-run operation",
        implemented: false);

    /// <summary>Gets BFI007, the rule for U-12.</summary>
    public static BfiRule DurablePosition { get; } = new(
        Bfi007,
        "U-12",
        "Durable position without evidence, discovery or recovery binding",
        "Durable position '{0}' lacks {1}; {2}",
        "complete the position registration with [DurablePosition] that names its evidence type and the discovery and recovery methods of the catalog's binding type",
        implemented: true);

    /// <summary>Gets BFI008, the rule for U-18.</summary>
    public static BfiRule DetachedLaunch { get; } = new(
        Bfi008,
        "U-18",
        "Direct timer or detached launch outside the lifecycle owner",
        "'{0}' starts background work outside the lifecycle owner {1}; use {2} instead",
        "a tracked loop or the owned scheduler",
        implemented: false);

    /// <summary>Gets BFI009, the rule for U-19.</summary>
    public static BfiRule ClosedOutcome { get; } = new(
        Bfi009,
        "U-19",
        "Fallback consumption of a closed outcome",
        "'{0}' consumes the closed outcome {1} through a fallback arm that would hide an added case; use {2} instead",
        "the required Match of the outcome, or a total match with one arm for each case and at most a throwing fallback",
        implemented: true);

    /// <summary>Gets BFI010, the rule for U-15.</summary>
    public static BfiRule ProviderCapability { get; } = new(
        Bfi010,
        "U-15",
        "Static provider with a missing capability implementation, duplicate mapping or missing test binding",
        "'{0}' declares capability {1} without its implementation, a unique mapping or a test binding; use {2} instead",
        "declared capabilities with each required member and test adapter",
        implemented: false);

    /// <summary>Gets every entry, in id order.</summary>
    public static ImmutableArray<BfiRule> All { get; } = ImmutableArray.Create(
        Configuration,
        RawPersistence,
        EnlistedCommit,
        StagedPublication,
        UntypedIdentity,
        AmbientTime,
        BoundedWriter,
        DurablePosition,
        DetachedLaunch,
        ClosedOutcome,
        ProviderCapability);

    /// <summary>Gets the descriptors of every implemented entry.</summary>
    public static ImmutableArray<DiagnosticDescriptor> Supported { get; } =
        All.Where(rule => rule.Implemented).Select(rule => rule.Descriptor).ToImmutableArray();

    /// <summary>Finds an entry by id.</summary>
    /// <param name="id">The diagnostic id.</param>
    /// <returns>The entry, or <see langword="null"/> when the catalog has no such id.</returns>
    public static BfiRule? Find(string id) => All.FirstOrDefault(rule => rule.Id == id);

    /// <summary>Gets the ids of the rules that a scope file may activate.</summary>
    /// <returns>The ids of the implemented rules, without the configuration entry.</returns>
    public static IEnumerable<string> ScopableIds() =>
        All.Where(rule => rule.Implemented && rule.Id != Bfi000).Select(rule => rule.Id);
}
