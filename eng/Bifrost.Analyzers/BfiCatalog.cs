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

    /// <summary>The id of the rule against an untyped/default identity or lossy duration narrowing at a protected boundary.</summary>
    public const string Bfi004 = "BFI004";

    /// <summary>The id of the rule against ambient time or entropy in deterministic code.</summary>
    public const string Bfi005 = "BFI005";

    /// <summary>The id of the rule against a bypass of a bounded writer.</summary>
    public const string Bfi006 = "BFI006";

    /// <summary>The id of the rule against a durable position without its bindings.</summary>
    public const string Bfi007 = "BFI007";

    /// <summary>The id of the rule against a timer, detached launch, discard catch, or sync-over-async wait outside its lifecycle owner.</summary>
    public const string Bfi008 = "BFI008";

    /// <summary>The id of the rule against fallback consumption of a closed outcome.</summary>
    public const string Bfi009 = "BFI009";

    /// <summary>The id of the rule against a provider with a missing capability or test binding.</summary>
    public const string Bfi010 = "BFI010";

    /// <summary>The id of the rule against un-scoped reservations or nested pooled connection opens.</summary>
    public const string Bfi011 = "BFI011";

    /// <summary>The id of the rule against raw HTTP ingress or egress outside BoundedIngress and Http2RelayClient.</summary>
    public const string Bfi012 = "BFI012";

    /// <summary>The id of the rule against test non-determinism, sync-over-async blocking, raw Zip, or raw fixture teardown.</summary>
    public const string Bfi013 = "BFI013";

    /// <summary>The id of the rule against an unexplained postfix null-forgiving operator.</summary>
    public const string Bfi014 = "BFI014";

    /// <summary>The id of the rule against un-annotated closed outcomes or optional init properties on canonical transitions.</summary>
    public const string Bfi015 = "BFI015";

    /// <summary>The id of the rule against bare replay keys or truncated replay receipts.</summary>
    public const string Bfi016 = "BFI016";

    /// <summary>The id of the rule against raw ASP.NET endpoint mapping outside typed authenticated route builders.</summary>
    public const string Bfi017 = "BFI017";

    /// <summary>The id of the rule against split concurrent map removal, cross-thread volatile bool wake flags, or unordered hash tie-breaking.</summary>
    public const string Bfi018 = "BFI018";

    /// <summary>The id of the rule against control flow deeper than two levels, else after a jump, staircase if or tail-wrapping if.</summary>
    public const string Bfi019 = "BFI019";

    /// <summary>The id of the rule against raw Npgsql retry, commit, data source, parameter, reader or interpolated SQL plumbing.</summary>
    public const string Bfi020 = "BFI020";

    /// <summary>The id of the rule against raw ArrayPool rentals, buffer writer clones, unbounded framing loops and UTF-8 digest conversions.</summary>
    public const string Bfi021 = "BFI021";

    /// <summary>The id of the rule against thread-static or direct JSON writers, ad-hoc canonical JSON and cloned document roots.</summary>
    public const string Bfi022 = "BFI022";

    /// <summary>The id of the rule against linked or timed cancellation sources and untranslated deadline cancellation.</summary>
    public const string Bfi023 = "BFI023";

    /// <summary>The id of the rule against open-coded bitset word loops and ad-hoc graph walks over model types.</summary>
    public const string Bfi024 = "BFI024";

    /// <summary>The id of the rule against raw Roslyn location, nullable, wrapper and attribute-argument plumbing.</summary>
    public const string Bfi025 = "BFI025";

    /// <summary>The id of the rule against unscoped disposables, inline try/finally teardown and inline loop-and-catch retries.</summary>
    public const string Bfi026 = "BFI026";

    /// <summary>The id of the rule against invoking workflow code outside its canonical gateway.</summary>
    public const string Bfi027 = "BFI027";

    /// <summary>The id of the rule against unbatched single-row persistence inside hot execution paths.</summary>
    public const string Bfi028 = "BFI028";

    /// <summary>The id of the rule against ad-hoc identifier loops, ImmutableDictionary compilation tables, and enum-dictionary cloning in record With* transitions.</summary>
    public const string Bfi029 = "BFI029";

    /// <summary>The id of the rule against unguarded yields, private async Task&lt;T&gt; helpers on hot types, and unguarded Activity.SetTag value-type boxing.</summary>
    public const string Bfi030 = "BFI030";

    /// <summary>The id of the rule against string-comparing computed digest hex strings and re-validating members of validated identity types.</summary>
    public const string Bfi031 = "BFI031";

    /// <summary>The id of the rule against [Obsolete] attributes, unowned Legacy/Backcompat/Deprecated declarations, coexisting V1/V2 sibling types, and internal out-discarding forwarding shims.</summary>
    public const string Bfi032 = "BFI032";

    /// <summary>The id of the rule enforcing live production wiring and read-only [TestSeam] discipline across Ring 1 assemblies.</summary>
    public const string Bfi033 = "BFI033";

    /// <summary>The id of the rule enforcing optimal-by-default options, bounded cache capacities, and group-commit batching across Ring 1 assemblies.</summary>
    public const string Bfi034 = "BFI034";

    /// <summary>The id of the rule enforcing bounded verification cost: shared Roslyn hosts and no unowned nested dotnet build/test/pack subprocesses across Rings 2–3.</summary>
    public const string Bfi035 = "BFI035";

    /// <summary>The id of the rule enforcing sealed [ImmutableObject(true)] HybridCache payloads and L1-populating read-only L2 probes across Ring 1 assemblies.</summary>
    public const string Bfi036 = "BFI036";

    /// <summary>The diagnostic category of every BFI rule.</summary>
    public const string Category = "Bifrost.Conventions";

    /// <summary>
    /// The invariant of BFI019 to BFI026: U-21, <c>canonical-substrate-and-zero-arrow</c>. Plumbing goes through one
    /// canonical owner, and control flow stays on the left margin.
    /// </summary>
    public const string SubstrateInvariant = "U-21";

    /// <summary>
    /// The invariant of BFI029 to BFI031 and BFI036: U-22, <c>representation-conservation-and-amortized-execution</c>.
    /// </summary>
    public const string ConservationInvariant = "U-22";

    /// <summary>
    /// The invariant of BFI032 to BFI034: U-23, <c>single-path-cutover-live-wiring-and-optimal-defaults</c>.
    /// </summary>
    public const string CutoverInvariant = "U-23";

    /// <summary>
    /// The invariant of BFI035: U-24, <c>bounded-verification-cost</c>.
    /// </summary>
    public const string VerificationCostInvariant = "U-24";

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
        implemented: true);

    /// <summary>Gets BFI003, the rule for U-11.</summary>
    public static BfiRule StagedPublication { get; } = new(
        Bfi003,
        "U-11",
        "Direct dispatch, acknowledgement or publication from a staging path",
        "'{0}' dispatches, acknowledges or publishes from the staging path {1}; use {2} instead",
        "a durable intent or a receipt-consuming publisher",
        implemented: true);

    /// <summary>Gets BFI004, the rule for U-13 and U-17.</summary>
    public static BfiRule UntypedIdentity { get; } = new(
        Bfi004,
        "U-13",
        "Untyped/default identity or lossy 32-bit duration narrowing at a protected boundary",
        "'{0}' is an untyped/default identity or lossy duration narrowing at {1}; use {2} instead",
        "a domain identity created by its approved codec or an unclamped TimeSpan / 64-bit LogicalDuration",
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
        implemented: true);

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
        "Direct timer, detached launch, discard catch or sync-over-async blocking outside the lifecycle owner",
        "'{0}' violates lifecycle or async ownership in {1}; use {2} instead",
        "TrackedLoopOwner, BatchDrainRunner.ForEachIsolatedAsync, or async/await",
        implemented: true);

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
        implemented: true);

    /// <summary>Gets BFI011, the rule for U-14 and U-18.</summary>
    public static BfiRule ReservationAndConnectionScope { get; } = new(
        Bfi011,
        "U-14",
        "Unscoped disposable or reservation, or nested pooled connection checkout",
        "'{0}' leaks a resource or nests a pooled connection in {1}; use {2} instead",
        "using var, await using var, transfer to a disposable owner, or a single WorkflowConnectionScope",
        implemented: true);

    /// <summary>Gets BFI012, the rule for U-15 and U-19.</summary>
    public static BfiRule RawHttpBoundary { get; } = new(
        Bfi012,
        "U-15",
        "Raw HTTP ingress deserialization or outbound HttpClient/HttpRequestMessage outside chokepoints",
        "'{0}' bypasses the HTTP/2 boundary in {1}; use {2} instead",
        "BoundedIngress.ReadAsync<T> and Http2RelayClient",
        implemented: true);

    /// <summary>Gets BFI013, the rule for U-16 and test determinism.</summary>
    public static BfiRule TestDeterminism { get; } = new(
        Bfi013,
        "U-16",
        "Non-deterministic test delay, sync-over-async blocking, raw Zip or raw fixture resource management",
        "'{0}' introduces test non-determinism or resource leak risk in {1}; use {2} instead",
        "DeterministicLatch, async/await, StrictSequenceAssert, and AsyncResourceStack",
        implemented: true);

    /// <summary>Gets BFI014, the rule for U-9 postfix null-forgiving discipline.</summary>
    public static BfiRule JustifiedNullForgiving { get; } = new(
        Bfi014,
        "U-9",
        "Unexplained postfix null-forgiving operator",
        "'{0}' suppresses nullable analysis without an adjacent rationale comment in {1}; use {2} instead",
        "a null guard/pattern match or an adjacent rationale comment explaining the invariant",
        implemented: true);

    /// <summary>Gets BFI015, the rule for U-19 outcome and canonical transition shape hygiene.</summary>
    public static BfiRule OutcomeAndTransitionShape { get; } = new(
        Bfi015,
        "U-19",
        "Un-annotated multi-case outcome or optional init/defaulted member on a canonical transition",
        "'{0}' violates closed-outcome or canonical-transition shape in {1}; use {2} instead",
        "[ClosedOutcome] (or [OpenProtocolValue]) and required primary-constructor parameters on [CanonicalTransition]",
        implemented: true);

    /// <summary>Gets BFI016, the rule for U-17 content-checked replay envelopes.</summary>
    public static BfiRule ContentCheckedReplay { get; } = new(
        Bfi016,
        "U-17",
        "Bare idempotency key at a replayable store boundary",
        "'{0}' accepts a bare replay key on {1}; use {2} instead",
        "ContentCheckedOperation<TDecision> with unified TDecision receipt storage",
        implemented: true);

    /// <summary>Gets BFI017, the rule for U-10 and U-15 authenticated endpoint registration.</summary>
    public static BfiRule RawEndpointMapping { get; } = new(
        Bfi017,
        "U-10",
        "Raw ASP.NET Core endpoint mapping outside typed authenticated route builders",
        "'{0}' maps an HTTP endpoint without mandatory authentication/tenant builders in {1}; use {2} instead",
        "MapPeerAuthenticatedPost, MapWorkerAuthenticatedPost, MapOperatorRoute, or MapExplicitlyPublicHealth",
        implemented: true);

    /// <summary>Gets BFI018, the rule for U-10 and U-16 lock-free CAS and deterministic map selection.</summary>
    public static BfiRule ConcurrentMutationAndOrdering { get; } = new(
        Bfi018,
        "U-10",
        "Split concurrent map remove, volatile bool wake flag or unordered hash tie-breaking",
        "'{0}' introduces a concurrency race or non-deterministic hash ordering in {1}; use {2} instead",
        "value-comparing TryRemove(KeyValuePair.Create(k, expected)), MonotonicWakeSignal, EpochStampedCache, or explicit MaxBy/MinBy/OrderBy",
        implemented: true);

    /// <summary>Gets BFI019, the zero-arrow control flow rule for U-21.</summary>
    public static BfiRule ZeroArrowControlFlow { get; } = new(
        Bfi019,
        SubstrateInvariant,
        "Control flow deeper than two levels, else after a terminal jump, staircase if or tail-wrapping if",
        "'{0}' breaks the zero-arrow line of sight in {1}; use {2} instead",
        "guard clauses, one condition joined with && or a recursive pattern, and a static helper for the inner loop",
        implemented: true);

    /// <summary>Gets BFI020, the canonical Postgres plumbing rule for U-21.</summary>
    public static BfiRule CanonicalPostgresPlumbing { get; } = new(
        Bfi020,
        SubstrateInvariant,
        "Raw Npgsql retry loop, commit, data source, parameter, reader or interpolated SQL outside the canonical Postgres owners",
        "'{0}' is raw Postgres plumbing in {1}; use {2} instead",
        "PostgresTransientRetry with FencedCommit, BifrostNpgsqlDataSourceDefaults, PgParamBuilder with PooledUnnestColumn<T>, PgRowReader, or PgIdentifier",
        implemented: true);

    /// <summary>Gets BFI021, the bounded buffer and array pool rule for U-21.</summary>
    public static BfiRule BoundedBufferAndArrayPool { get; } = new(
        Bfi021,
        SubstrateInvariant,
        "Raw ArrayPool rental, buffer writer clone, unbounded stream or pipe framing loop, UTF-8 SHA-256 conversion, cosine wrapper or cache construction outside the shared buffer owners",
        "'{0}' is raw buffer plumbing in {1}; use {2} instead",
        "PooledArrayLease<T>, ValueByteBuffer, PooledByteBufferWriter, BoundedStreamReader, NdjsonPipeReader, Utf8Sha256, VectorMath, or BoundedCache",
        implemented: true);

    /// <summary>Gets BFI022, the canonical JSON buffer rule for U-21.</summary>
    public static BfiRule CanonicalJsonBuffer { get; } = new(
        Bfi022,
        SubstrateInvariant,
        "Thread-static or direct Utf8JsonWriter, sorted JSON object properties or a cloned document root outside the canonical JSON owners",
        "'{0}' is raw JSON buffer plumbing in {1}; use {2} instead",
        "PooledJsonWriterScope.Rent, CanonicalJsonDigest, or DetachedJson.Parse",
        implemented: true);

    /// <summary>Gets BFI023, the cancellation and deadline scope rule for U-21.</summary>
    public static BfiRule CancellationAndDeadlineScope { get; } = new(
        Bfi023,
        SubstrateInvariant,
        "Linked or timed CancellationTokenSource, untranslated deadline token or unfiltered OperationCanceledException rethrow outside DeadlineScope",
        "'{0}' is raw cancellation or deadline plumbing in {1}; use {2} instead",
        "DeadlineScope.Start with deadline.Translate(exception), or DeadlineScope.ExecuteAsync",
        implemented: true);

    /// <summary>Gets BFI024, the bitset and graph walk rule for U-21.</summary>
    public static BfiRule BitsetAndGraphWalk { get; } = new(
        Bfi024,
        SubstrateInvariant,
        "Open-coded bitset word loop or ad-hoc graph walk over a model type outside the shared collection owners",
        "'{0}' is an open-coded bitset loop or graph walk in {1}; use {2} instead",
        "BitMask64.SetBits, BoundedGraphWalk, WorkflowGraphWalk, or DirectedCycleDetector",
        implemented: true);

    /// <summary>Gets BFI025, the Roslyn helper hygiene rule for U-21.</summary>
    public static BfiRule RoslynHelperHygiene { get; } = new(
        Bfi025,
        SubstrateInvariant,
        "Raw symbol location index, inline Nullable<T> unwrapping, wrapper-stripping loop or unchecked attribute argument index outside the shared Roslyn helpers",
        "'{0}' is raw Roslyn plumbing in {1}; use {2} instead",
        "RoslynUnwrap or RoslynSymbols",
        implemented: true);

    /// <summary>Gets BFI026, the universal lifecycle and retry ceremony rule for U-21.</summary>
    public static BfiRule UniversalLifecycleAndRetryCeremony { get; } = new(
        Bfi026,
        SubstrateInvariant,
        "Unscoped disposable, inline try/finally teardown or inline loop-and-catch retry outside a resource primitive or retry policy",
        "'{0}' is ad-hoc lifecycle or retry ceremony in {1}; use {2} instead",
        "using var, a [ResourcePrimitive] readonly struct scope, or a [RetryPolicy] driver",
        implemented: true);

    /// <summary>Gets BFI027, the workflow-code gateway rule for U-12.</summary>
    public static BfiRule WorkflowCodeGateway { get; } = new(
        Bfi027,
        "U-12",
        "Workflow code invoked outside its canonical gateway",
        "'{0}' invokes workflow code outside {1}; use {2} instead",
        "WorkflowCodeGateway, WorkflowPlanner.Try*, ContinuationPlanner.Try*, ChildSelectionRules.Try*, or DurableWorkflowCodeGateway",
        implemented: true);

    /// <summary>Gets BFI028, the unbatched hot-path persistence rule for U-21.</summary>
    public static BfiRule UnbatchedHotPathPersistence { get; } = new(
        Bfi028,
        SubstrateInvariant,
        "Single-row store persistence invoked directly inside a [HotExecutionPath] callable outside GroupCommitLane",
        "'{0}' issues an unbatched single-row persistence call in {1}; route it through {2} instead",
        "GroupCommitLane<TIn, TOut>",
        implemented: true);

    /// <summary>Gets BFI029, the lookup and identifier substrate rule for U-22.</summary>
    public static BfiRule LookupAndIdentifierSubstrate { get; } = new(
        Bfi029,
        ConservationInvariant,
        "Ad-hoc identifier validation loop, ImmutableDictionary compilation lookup, or enum-dictionary clone in record With* transition",
        "'{0}' violates lookup or identifier substrate conservation in {1}; use {2} instead",
        "PortableIdentity, FrozenDictionary<TKey, TValue>, or EnumMap<TEnum, TValue>",
        implemented: true);

    /// <summary>Gets BFI030, the hot-path async and telemetry rule for U-22.</summary>
    public static BfiRule HotPathAsyncAndTelemetry { get; } = new(
        Bfi030,
        ConservationInvariant,
        "Unconditional scheduler yield, private async Task<T> helper in a hot runner/kernel type, or unguarded value-type boxing in Activity.SetTag",
        "'{0}' adds avoidable async or telemetry overhead in {1}; use {2} instead",
        "ValueTask<T>, a private static sync helper, or an IsAllDataRequested guard",
        implemented: true);

    /// <summary>Gets BFI031, the digest match and validated identity rule for U-22.</summary>
    public static BfiRule DigestMatchAndValidatedIdentity { get; } = new(
        Bfi031,
        ConservationInvariant,
        "String equality over computed digest hex strings or redundant re-validation of already-validated identity members",
        "'{0}' duplicates digest or identity work in {1}; use {2} instead",
        "CanonicalJsonDigest.MatchesHex, Manifest.HasContractScopedDigest, or the validated identity member directly",
        implemented: true);

    /// <summary>Gets BFI032, the clean-break and single-version cutover rule for U-23.</summary>
    public static BfiRule CleanBreak { get; } = new(
        Bfi032,
        CutoverInvariant,
        "[Obsolete] symbol, unowned Legacy/Backcompat/Deprecated declaration, coexisting V1/V2 sibling types, or internal out-discarding forwarding shim",
        "'{0}' retains a compatibility shim or legacy surface in {1}; use {2} instead",
        "a single clean-break declaration without [Obsolete], Legacy* naming, coexisting V1/V2 types, or out-discarding forwarding shims",
        implemented: true);

    /// <summary>Gets BFI033, the live production wiring and test-seam discipline rule for U-23.</summary>
    public static BfiRule LiveProductionWiring { get; } = new(
        Bfi033,
        CutoverInvariant,
        "Unwired Ring 1 callable or invalid [TestSeam] on a store command, persistence wrapper, or GroupCommitLane",
        "'{0}' is unwired or misuses [TestSeam] in {1}; use {2} instead",
        "a live production caller, deletion of dead code, or a read-only [TestSeam(Reason = \"...\")] inspection probe",
        implemented: true);

    /// <summary>Gets BFI034, the optimal defaults and bounded configuration rule for U-23.</summary>
    public static BfiRule OptimalDefaults { get; } = new(
        Bfi034,
        CutoverInvariant,
        "Fast-path disable boolean, unbounded or non-positive cache capacity, or degenerate GroupCommitLane batching configuration",
        "'{0}' degrades out-of-the-box defaults in {1}; use {2} instead",
        "unconditional optimal defaults, positive non-nullable cache limits, and batched GroupCommitLane settings",
        implemented: true);

    /// <summary>Gets BFI035, the bounded verification cost rule for U-24.</summary>
    public static BfiRule VerificationCost { get; } = new(
        Bfi035,
        VerificationCostInvariant,
        "Raw CSharpCompilation.Create or unowned nested dotnet build/msbuild/pack/publish/run/test subprocess in verification code",
        "'{0}' adds avoidable verification cost in {1}; use {2} instead",
        "InMemoryCompilationHost or a declared verification owner with AsyncResourceStack.RunProcessAsync",
        implemented: true);

    /// <summary>Gets BFI036, the HybridCache representation and L1 conservation rule for U-22.</summary>
    public static BfiRule HybridCacheConservation { get; } = new(
        Bfi036,
        ConservationInvariant,
        "Mutable or unsealed reference type cached in HybridCache, or unowned DisableUnderlyingData | DisableLocalCacheWrite flags",
        "'{0}' violates HybridCache representation or L1 conservation in {1}; use {2} instead",
        "a sealed [ImmutableObject(true)] class/record or L1-populating probe options without DisableLocalCacheWrite",
        implemented: true);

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
        ProviderCapability,
        ReservationAndConnectionScope,
        RawHttpBoundary,
        TestDeterminism,
        JustifiedNullForgiving,
        OutcomeAndTransitionShape,
        ContentCheckedReplay,
        RawEndpointMapping,
        ConcurrentMutationAndOrdering,
        ZeroArrowControlFlow,
        CanonicalPostgresPlumbing,
        BoundedBufferAndArrayPool,
        CanonicalJsonBuffer,
        CancellationAndDeadlineScope,
        BitsetAndGraphWalk,
        RoslynHelperHygiene,
        UniversalLifecycleAndRetryCeremony,
        WorkflowCodeGateway,
        UnbatchedHotPathPersistence,
        LookupAndIdentifierSubstrate,
        HotPathAsyncAndTelemetry,
        DigestMatchAndValidatedIdentity,
        CleanBreak,
        LiveProductionWiring,
        OptimalDefaults,
        VerificationCost,
        HybridCacheConservation);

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
