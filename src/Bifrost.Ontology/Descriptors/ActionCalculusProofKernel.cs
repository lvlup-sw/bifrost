using System.Collections.Immutable;
using System.Globalization;
using System.Numerics;
using System.Runtime.CompilerServices;
using Bifrost.Buffers;
using Bifrost.Collections;
using Bifrost.Ontology.ActionLogic;

namespace Bifrost.Ontology.Descriptors;

/// <summary>
/// Bounded action-calculus proof kernel using domain-kind discriminated constant tables
/// (<c>integerConstants</c>, <c>decimalConstants</c>, <c>discreteConstants</c>, <c>constCellIndex</c>)
/// and pre-populated domain/overflow buffers that are non-null in their governing branch.
/// </summary>
internal static partial class ActionCalculusProofKernel
{
    internal const int FalseId = 0;
    internal const int TrueId = 1;

    private const long MaxProjectionCost = 1L << 20;
    private const long MaxSearchCost = 1L << 22;
    private const int SearchKeyOverhead = 32;
    private const int MaxLocalSimplificationAssignments = 64;

    private const string ProjectionBudgetExceededReason =
        "Projecting the written resources out of the predicate exceeds the solver's expansion budget; "
        + "narrow the frame or split the predicate so each written resource constrains fewer clauses.";

    private const string SearchBudgetExceededReason =
        "The predicate exceeds the solver's search budget and cannot be decided at build time; "
        + "simplify the predicate or split the action.";

    internal enum KernelProofKind
    {
        Closed,
        Opaque,
        Invalid,
    }

#if NET11_0_OR_GREATER
    internal readonly record struct ClosedKernelProof(
        ActionDescriptor Action,
        ActionPredicate? Requirement,
        ActionPredicate? EffectiveGuarantee,
        int RequirementId,
        int DeclaredGuaranteeId,
        int EffectiveGuaranteeId,
        bool HasNontrivialEffectiveGuarantee);

    internal readonly record struct OpaqueKernelProof(
        ActionDescriptor Action,
        ActionPredicate? Requirement,
        ImmutableArray<string> OpaqueKeys,
        ImmutableArray<KeyValuePair<string, string>> Witness,
        string? Reason);

    internal readonly record struct InvalidKernelProof(
        ActionDescriptor Action,
        ActionPredicate? Requirement,
        string? Reason,
        ImmutableArray<KeyValuePair<string, string>> Witness);

    [Union]
#endif
    internal readonly struct KernelActionProof
    {
#if NET11_0_OR_GREATER
        public KernelActionProof(ClosedKernelProof value)
            : this(
                value.Action,
                KernelProofKind.Closed,
                value.Requirement,
                value.EffectiveGuarantee,
                value.RequirementId,
                value.DeclaredGuaranteeId,
                value.EffectiveGuaranteeId,
                hasNontrivialEffectiveGuarantee: value.HasNontrivialEffectiveGuarantee)
        {
        }

        public KernelActionProof(OpaqueKernelProof value)
            : this(
                value.Action,
                KernelProofKind.Opaque,
                value.Requirement,
                null,
                TrueId,
                TrueId,
                TrueId,
                value.OpaqueKeys,
                value.Reason,
                value.Witness)
        {
        }

        public KernelActionProof(InvalidKernelProof value)
            : this(
                value.Action,
                KernelProofKind.Invalid,
                value.Requirement,
                null,
                TrueId,
                TrueId,
                TrueId,
                reason: value.Reason,
                witness: value.Witness)
        {
        }
#endif

        internal KernelActionProof(
            ActionDescriptor action,
            KernelProofKind kind,
            ActionPredicate? requirement,
            ActionPredicate? effectiveGuarantee,
            int requirementId,
            int declaredGuaranteeId,
            int effectiveGuaranteeId,
            ImmutableArray<string> opaqueKeys = default,
            string? reason = null,
            ImmutableArray<KeyValuePair<string, string>> witness = default,
            bool hasNontrivialEffectiveGuarantee = false)
        {
            Action = action;
            Kind = kind;
            Requirement = requirement;
            EffectiveGuarantee = effectiveGuarantee;
            RequirementId = requirementId;
            DeclaredGuaranteeId = declaredGuaranteeId;
            EffectiveGuaranteeId = effectiveGuaranteeId;
            OpaqueKeys = opaqueKeys.IsDefault ? ImmutableArray<string>.Empty : opaqueKeys;
            Reason = reason;
            Witness = witness.IsDefault ? ImmutableArray<KeyValuePair<string, string>>.Empty : witness;
            HasNontrivialEffectiveGuarantee = hasNontrivialEffectiveGuarantee;
        }

#if NET11_0_OR_GREATER
        public object Value => Kind switch
        {
            KernelProofKind.Closed => new ClosedKernelProof(
                Action,
                Requirement,
                EffectiveGuarantee,
                RequirementId,
                DeclaredGuaranteeId,
                EffectiveGuaranteeId,
                HasNontrivialEffectiveGuarantee),
            KernelProofKind.Opaque => new OpaqueKernelProof(Action, Requirement, OpaqueKeys, Witness, Reason),
            _ => new InvalidKernelProof(Action, Requirement, Reason, Witness),
        };

        public bool HasValue => true;
#endif

        internal ActionDescriptor Action { get; }

        internal KernelProofKind Kind { get; }

        internal ActionPredicate? Requirement { get; }

        internal ActionPredicate? EffectiveGuarantee { get; }

        internal int RequirementId { get; }

        internal int DeclaredGuaranteeId { get; }

        internal int EffectiveGuaranteeId { get; }

        internal ImmutableArray<string> OpaqueKeys { get; }

        internal string? Reason { get; }

        internal ImmutableArray<KeyValuePair<string, string>> Witness { get; }

        internal bool HasNontrivialEffectiveGuarantee { get; }

#if NET11_0_OR_GREATER
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGetValue(out ClosedKernelProof value)
        {
            if (Kind == KernelProofKind.Closed)
            {
                value = new ClosedKernelProof(
                    Action,
                    Requirement,
                    EffectiveGuarantee,
                    RequirementId,
                    DeclaredGuaranteeId,
                    EffectiveGuaranteeId,
                    HasNontrivialEffectiveGuarantee);
                return true;
            }

            value = default;
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGetValue(out OpaqueKernelProof value)
        {
            if (Kind == KernelProofKind.Opaque)
            {
                value = new OpaqueKernelProof(Action, Requirement, OpaqueKeys, Witness, Reason);
                return true;
            }

            value = default;
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGetValue(out InvalidKernelProof value)
        {
            if (Kind == KernelProofKind.Invalid)
            {
                value = new InvalidKernelProof(Action, Requirement, Reason, Witness);
                return true;
            }

            value = default;
            return false;
        }
#endif
    }

#if NET11_0_OR_GREATER
    internal readonly record struct SatisfiableDecision(ImmutableArray<KeyValuePair<string, string>> Witness);

    internal readonly record struct UnsatisfiableDecision;

    internal readonly record struct OpaqueDecision(string? Reason, ImmutableArray<KeyValuePair<string, string>> Witness);

    internal readonly record struct InvalidDecision(string? Reason, ImmutableArray<KeyValuePair<string, string>> Witness);

    [Union]
#endif
    internal readonly struct KernelDecision
    {
#if NET11_0_OR_GREATER
        public KernelDecision(SatisfiableDecision value)
            : this(LogicDecisionKind.Satisfiable, value.Witness)
        {
        }

        public KernelDecision(UnsatisfiableDecision value)
            : this(LogicDecisionKind.Unsatisfiable)
        {
        }

        public KernelDecision(OpaqueDecision value)
            : this(LogicDecisionKind.Opaque, value.Witness, value.Reason)
        {
        }

        public KernelDecision(InvalidDecision value)
            : this(LogicDecisionKind.Invalid, value.Witness, value.Reason)
        {
        }
#endif

        internal KernelDecision(
            LogicDecisionKind kind,
            ImmutableArray<KeyValuePair<string, string>> witness = default,
            string? reason = null)
        {
            Kind = kind;
            Witness = witness.IsDefault ? ImmutableArray<KeyValuePair<string, string>>.Empty : witness;
            Reason = reason;
        }

#if NET11_0_OR_GREATER
        public object Value => Kind switch
        {
            LogicDecisionKind.Satisfiable => new SatisfiableDecision(Witness),
            LogicDecisionKind.Unsatisfiable => default(UnsatisfiableDecision),
            LogicDecisionKind.Opaque => new OpaqueDecision(Reason, Witness),
            _ => new InvalidDecision(Reason, Witness),
        };

        public bool HasValue => true;
#endif

        internal LogicDecisionKind Kind { get; }

        internal ImmutableArray<KeyValuePair<string, string>> Witness { get; }

        internal string? Reason { get; }

#if NET11_0_OR_GREATER
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGetValue(out SatisfiableDecision value)
        {
            if (Kind == LogicDecisionKind.Satisfiable)
            {
                value = new SatisfiableDecision(Witness);
                return true;
            }

            value = default;
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGetValue(out UnsatisfiableDecision value)
        {
            value = default;
            return Kind == LogicDecisionKind.Unsatisfiable;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGetValue(out OpaqueDecision value)
        {
            if (Kind == LogicDecisionKind.Opaque)
            {
                value = new OpaqueDecision(Reason, Witness);
                return true;
            }

            value = default;
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGetValue(out InvalidDecision value)
        {
            if (Kind == LogicDecisionKind.Invalid)
            {
                value = new InvalidDecision(Reason, Witness);
                return true;
            }

            value = default;
            return false;
        }
#endif
    }

    internal sealed class ProofSession
    {
        private readonly List<ResourceEntry> resources = new(8);
        private readonly Dictionary<ResourceSignatureKey, int> resourceIndexBySignature = new();
        private readonly Dictionary<string, int> firstResourceByKey = new(StringComparer.Ordinal);
        private readonly Dictionary<string, List<int>> propertyResourceIds = new(StringComparer.Ordinal);
        private readonly Dictionary<string, List<int>> linkResourceIds = new(StringComparer.Ordinal);
        private readonly Dictionary<string, string> propertyKeyByName = new(StringComparer.Ordinal);
        private readonly Dictionary<string, string> linkKeyByName = new(StringComparer.Ordinal);
        private readonly Dictionary<string, string> relationKeyByToken = new(StringComparer.Ordinal);
        private readonly List<PredicateLiteral> literals = new(32);
        private readonly Dictionary<PredicateLiteral, int> literalIndexByValue = new();
        private readonly List<FormulaNode> nodes = new(64);
        private readonly List<int> operandPool = new(128);
        private readonly Dictionary<AtomKey, int> atomIntern = new();
        private readonly Dictionary<int, int> notIntern = new();
        private readonly Dictionary<JunctionKey, int> junctionIntern = new();
        private readonly Dictionary<DomainCacheKey, CompiledDomain> domainCache = new();
        private readonly List<int> domainLiteralPool = new(64);
        private readonly ResourceKeyOrderComparer resourceKeyComparer;
        private int[] visitStamps = new int[64];
        private int currentVisitStamp;
        private int[] evalCache = new int[64];
        private int currentEvalStamp;
        private bool hasAnyMetadataConflict;

        internal ProofSession()
        {
            resourceKeyComparer = new ResourceKeyOrderComparer(resources);
            nodes.Add(new FormulaNode(NodeKind.False));
            nodes.Add(new FormulaNode(NodeKind.True));
        }

        internal KernelActionProof AnalyzeAction(
            ActionDescriptor action,
            bool materializeRequirement,
            bool materializeEffectiveGuarantee,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (!TryValidateContractShape(action, cancellationToken, out var shapeFailure))
            {
                return new KernelActionProof(
                    action,
                    KernelProofKind.Invalid,
                    ActionPredicate.True,
                    ActionPredicate.True,
                    TrueId,
                    TrueId,
                    TrueId,
                    reason: shapeFailure);
            }

            if (ContainsCustomInContract(action))
            {
                var fallback = ActionContractProofEngine.Analyze(action, cancellationToken);
                return new KernelActionProof(
                    action,
                    fallback.Kind switch
                    {
                        ActionContractProofKind.Closed => KernelProofKind.Closed,
                        ActionContractProofKind.Opaque => KernelProofKind.Opaque,
                        _ => KernelProofKind.Invalid,
                    },
                    fallback.Requirement,
                    fallback.EffectiveGuarantee,
                    fallback.Kind == ActionContractProofKind.Closed ? ImportPredicate(fallback.Requirement, cancellationToken) : TrueId,
                    fallback.Kind == ActionContractProofKind.Closed ? ImportPredicate(fallback.DeclaredGuarantee, cancellationToken) : TrueId,
                    fallback.Kind == ActionContractProofKind.Closed ? ImportPredicate(fallback.EffectiveGuarantee, cancellationToken) : TrueId,
                    fallback.OpaqueKeys,
                    fallback.Reason,
                    fallback.Witness,
                    fallback.HasNontrivialEffectiveGuarantee);
            }

            var requirementId = BuildRequirementFormula(
                action.Preconditions,
                materializeRequirement,
                out var requirementPredicate,
                cancellationToken);
            if (!TryBuildGuaranteeFormula(
                    action,
                    out var declaredGuaranteeId,
                    out var linkFailure,
                    cancellationToken))
            {
                return new KernelActionProof(
                    action,
                    KernelProofKind.Invalid,
                    requirementPredicate,
                    ActionPredicate.True,
                    requirementId,
                    TrueId,
                    TrueId,
                    reason: linkFailure);
            }

            if (HasResourceMetadataConflict(requirementId, declaredGuaranteeId, out var domainFailure))
            {
                return new KernelActionProof(
                    action,
                    KernelProofKind.Invalid,
                    requirementPredicate,
                    null,
                    requirementId,
                    declaredGuaranteeId,
                    TrueId,
                    reason: domainFailure ?? "The action uses inconsistent predicate resource domains.");
            }

            var reqSat = IsSatisfiable(requirementId, minimizeWitness: false, cancellationToken);
            if (reqSat.Kind != LogicDecisionKind.Satisfiable)
            {
                return new KernelActionProof(
                    action,
                    KernelProofKind.Invalid,
                    requirementPredicate,
                    null,
                    requirementId,
                    declaredGuaranteeId,
                    TrueId,
                    reason: reqSat.Reason ?? (reqSat.Kind == LogicDecisionKind.Unsatisfiable
                        ? "The hard requirements are contradictory."
                        : "The hard requirements are invalid."),
                    witness: reqSat.Witness);
            }

            var guarSat = IsSatisfiable(declaredGuaranteeId, minimizeWitness: false, cancellationToken);
            if (guarSat.Kind != LogicDecisionKind.Satisfiable)
            {
                return new KernelActionProof(
                    action,
                    KernelProofKind.Invalid,
                    requirementPredicate,
                    null,
                    requirementId,
                    declaredGuaranteeId,
                    TrueId,
                    reason: guarSat.Reason ?? (guarSat.Kind == LogicDecisionKind.Unsatisfiable
                        ? "The declared guarantees are contradictory."
                        : "The declared guarantees are invalid."),
                    witness: guarSat.Witness);
            }

            ComputeWrittenMask(action.TouchedResources, out var writtenMask64, out var writtenOverflow);

            if (declaredGuaranteeId != TrueId
                && !AreAllResourcesWritten(declaredGuaranteeId, writtenMask64, writtenOverflow))
            {
                if (!TryForget(
                        declaredGuaranteeId,
                        writtenMask64,
                        writtenOverflow,
                        out var realizableGuaranteeId,
                        out var projectionFailure,
                        cancellationToken))
                {
                    return new KernelActionProof(
                        action,
                        KernelProofKind.Invalid,
                        requirementPredicate,
                        null,
                        requirementId,
                        declaredGuaranteeId,
                        TrueId,
                        reason: projectionFailure ?? "The guarantee frame could not be projected.");
                }

                var frameDecision = Implies(requirementId, realizableGuaranteeId, cancellationToken);
                if (frameDecision.Kind != LogicDecisionKind.Unsatisfiable)
                {
                    var reason = frameDecision.Kind == LogicDecisionKind.Satisfiable
                        ? "The guarantee constrains untouched state beyond what the requirements establish."
                        : frameDecision.Reason ?? "The action frame is not realizable.";
                    return new KernelActionProof(
                        action,
                        KernelProofKind.Invalid,
                        requirementPredicate,
                        null,
                        requirementId,
                        declaredGuaranteeId,
                        TrueId,
                        reason: reason,
                        witness: frameDecision.Witness);
                }
            }

            int preservedRequirementId;
            if (requirementId == TrueId
                || AreNoResourcesWritten(requirementId, writtenMask64, writtenOverflow))
            {
                preservedRequirementId = requirementId;
            }
            else if (!TryForget(
                requirementId,
                writtenMask64,
                writtenOverflow,
                out preservedRequirementId,
                out var reqProjectionFailure,
                cancellationToken))
            {
                return new KernelActionProof(
                    action,
                    KernelProofKind.Invalid,
                    requirementPredicate,
                    null,
                    requirementId,
                    declaredGuaranteeId,
                    TrueId,
                    reason: reqProjectionFailure ?? "The requirement frame could not be projected.");
            }

            var effectiveGuaranteeId = MakeAll(declaredGuaranteeId, preservedRequirementId);
            var negatedEffective = IsSatisfiable(MakeNot(effectiveGuaranteeId), minimizeWitness: false, cancellationToken);
            if (negatedEffective.Kind is not LogicDecisionKind.Satisfiable and not LogicDecisionKind.Unsatisfiable)
            {
                return new KernelActionProof(
                    action,
                    KernelProofKind.Invalid,
                    requirementPredicate,
                    null,
                    requirementId,
                    declaredGuaranteeId,
                    TrueId,
                    reason: negatedEffective.Reason ?? "The effective guarantee could not be classified for composability coverage.",
                    witness: negatedEffective.Witness);
            }

            var effectivePredicate = materializeEffectiveGuarantee
                ? ToPredicate(effectiveGuaranteeId)
                : null;

            return new KernelActionProof(
                action,
                KernelProofKind.Closed,
                requirementPredicate,
                effectivePredicate,
                requirementId,
                declaredGuaranteeId,
                effectiveGuaranteeId,
                hasNontrivialEffectiveGuarantee: negatedEffective.Kind == LogicDecisionKind.Satisfiable);
        }

        internal bool ValidateDerivedInverseContract(
            in KernelActionProof forwardProof,
            ImmutableArray<ActionResource> frameResources,
            CancellationToken cancellationToken,
            out string? failureReason)
        {
            var derivedRequirementId = forwardProof.EffectiveGuaranteeId;
            var derivedGuaranteeId = forwardProof.RequirementId;

            var reqSat = IsSatisfiable(derivedRequirementId, minimizeWitness: false, cancellationToken);
            if (reqSat.Kind != LogicDecisionKind.Satisfiable)
            {
                failureReason = reqSat.Reason ?? (reqSat.Kind == LogicDecisionKind.Unsatisfiable
                    ? "The hard requirements are contradictory."
                    : "The hard requirements are invalid.");
                return false;
            }

            ComputeWrittenMask(frameResources, out var writtenMask64, out var writtenOverflow);

            if (derivedGuaranteeId != TrueId
                && !AreAllResourcesWritten(derivedGuaranteeId, writtenMask64, writtenOverflow))
            {
                if (!TryForget(
                        derivedGuaranteeId,
                        writtenMask64,
                        writtenOverflow,
                        out var realizableGuaranteeId,
                        out var guarProjFailure,
                        cancellationToken))
                {
                    failureReason = guarProjFailure ?? "The guarantee frame could not be projected.";
                    return false;
                }

                var frameDecision = Implies(derivedRequirementId, realizableGuaranteeId, cancellationToken);
                if (frameDecision.Kind != LogicDecisionKind.Unsatisfiable)
                {
                    failureReason = frameDecision.Kind == LogicDecisionKind.Satisfiable
                        ? "The guarantee constrains untouched state beyond what the requirements establish."
                        : frameDecision.Reason ?? "The action frame is not realizable.";
                    return false;
                }
            }

            int preservedDerivedReqId;
            if (derivedRequirementId == TrueId
                || AreNoResourcesWritten(derivedRequirementId, writtenMask64, writtenOverflow))
            {
                preservedDerivedReqId = derivedRequirementId;
            }
            else if (!TryForget(
                derivedRequirementId,
                writtenMask64,
                writtenOverflow,
                out preservedDerivedReqId,
                out var reqProjFailure,
                cancellationToken))
            {
                failureReason = reqProjFailure ?? "The requirement frame could not be projected.";
                return false;
            }

            var derivedEffectiveId = MakeAll(derivedGuaranteeId, preservedDerivedReqId);
            var negatedDerivedEffective = IsSatisfiable(MakeNot(derivedEffectiveId), minimizeWitness: false, cancellationToken);
            if (negatedDerivedEffective.Kind is not LogicDecisionKind.Satisfiable and not LogicDecisionKind.Unsatisfiable)
            {
                failureReason = negatedDerivedEffective.Reason
                    ?? "The effective guarantee could not be classified for composability coverage.";
                return false;
            }

            failureReason = null;
            return true;
        }

        internal int ImportPredicate(ActionPredicate predicate, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return predicate switch
            {
                ConstantActionPredicate constant => constant.Value ? TrueId : FalseId,
                PropertyComparisonPredicate comparison => InternComparison(comparison),
                LinkExistsPredicate link => InternLinkAtom(link),
                RelationHoldsPredicate relation => InternRelationAtom(relation),
                NotPredicate not => MakeNot(ImportPredicate(not.Operand, cancellationToken)),
                AllPredicate all => ImportJunction(all.Operands, isAll: true, cancellationToken),
                AnyPredicate any => ImportJunction(any.Operands, isAll: false, cancellationToken),
                _ => throw new InvalidOperationException($"Unsupported closed predicate '{predicate.GetType().FullName}'."),
            };
        }

        internal ActionPredicate ToPredicate(int formulaId)
        {
            var node = nodes[formulaId];
            return node.Kind switch
            {
                NodeKind.False => ActionPredicate.False,
                NodeKind.True => ActionPredicate.True,
                NodeKind.Comparison or NodeKind.BooleanAtom => node.SourcePredicate!,
                NodeKind.Not => ActionPredicate.Not(ToPredicate(node.SingleOperand)),
                NodeKind.All => RebuildJunctionPredicate(node, isAll: true),
                NodeKind.Any => RebuildJunctionPredicate(node, isAll: false),
                _ => throw new InvalidOperationException($"Unsupported kernel node kind '{node.Kind}'."),
            };
        }

        internal KernelDecision Implies(
            int antecedentId,
            int consequentId,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (HasResourceMetadataConflict(antecedentId, consequentId, out var conflictReason))
            {
                return new KernelDecision(LogicDecisionKind.Invalid, reason: conflictReason);
            }

            if (consequentId == TrueId || antecedentId == FalseId || antecedentId == consequentId)
            {
                return new KernelDecision(LogicDecisionKind.Unsatisfiable);
            }

            var negatedConsequent = MakeNot(consequentId);
            var counterexampleFormula = MakeAll(antecedentId, negatedConsequent);
            return IsSatisfiable(counterexampleFormula, minimizeWitness: true, cancellationToken);
        }

        internal KernelDecision IsSatisfiable(
            int formulaId,
            bool minimizeWitness,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (HasResourceMetadataConflict(formulaId, formulaId, out var conflictReason))
            {
                return new KernelDecision(LogicDecisionKind.Invalid, reason: conflictReason);
            }

            if (formulaId == FalseId)
            {
                return new KernelDecision(LogicDecisionKind.Unsatisfiable);
            }

            if (formulaId == TrueId)
            {
                return new KernelDecision(LogicDecisionKind.Satisfiable, ImmutableArray<KeyValuePair<string, string>>.Empty);
            }

            var budget = new SolverBudget(MaxSearchCost);
            using var slotByResourceLease = PooledArrayLease<int>.Rent(Math.Max(1, resources.Count));
            var slotByResource = slotByResourceLease.RawArray;
            var domains = CollectDomainsForFormula(formulaId, slotByResource, cancellationToken);
            try
            {
                if (domains.Length == 0)
                {
                    var constVal = EvaluateArenaKleene(formulaId, domains, slotByResource, ReadOnlySpan<int>.Empty, ref budget, cancellationToken);
                    return constVal == LogicTruthValue.True
                        ? new KernelDecision(LogicDecisionKind.Satisfiable, ImmutableArray<KeyValuePair<string, string>>.Empty)
                        : new KernelDecision(LogicDecisionKind.Unsatisfiable);
                }

                if (domains.Length == 1)
                {
                    return SolveSingleDomain(formulaId, domains, slotByResource, minimizeWitness, ref budget, cancellationToken);
                }

                if (IsSeparableConjunction(formulaId))
                {
                    return SolveSeparableConjunction(formulaId, domains, slotByResource, minimizeWitness, ref budget, cancellationToken);
                }

                var solver = new CdclSolver(
                    nodes,
                    operandPool,
                    literals,
                    domains,
                    slotByResource,
                    formulaId,
                    ref budget,
                    cancellationToken);
                if (!solver.Solve(ref budget, cancellationToken, out var witnessCells))
                {
                    return new KernelDecision(LogicDecisionKind.Unsatisfiable);
                }

                if (!minimizeWitness)
                {
                    return new KernelDecision(LogicDecisionKind.Satisfiable);
                }

                var cells = witnessCells ?? throw new InvalidOperationException("Witness minimization requires allocated witness cells.");
                MinimizeWitnessArena(formulaId, domains, slotByResource, cells, ref budget, cancellationToken);
                return new KernelDecision(LogicDecisionKind.Satisfiable, BuildWitnessArray(domains, cells));
            }
            catch (SolverBudgetExceededException)
            {
                return new KernelDecision(LogicDecisionKind.Invalid, reason: SearchBudgetExceededReason);
            }
        }

        private static bool ContainsCustomInContract(ActionDescriptor action)
        {
            var preconditions = action.Preconditions;
            for (var i = 0; i < preconditions.Count; i++)
            {
                var pre = preconditions[i];
                if (pre.Strength == ConstraintStrength.Hard && pre.Predicate.ContainsCustom)
                {
                    return true;
                }
            }

            var ensures = action.Ensures;
            for (var i = 0; i < ensures.Count; i++)
            {
                if (ensures[i].Predicate.ContainsCustom)
                {
                    return true;
                }
            }

            return false;
        }

        private static bool TryValidateContractShape(
            ActionDescriptor action,
            CancellationToken cancellationToken,
            out string? failureReason)
        {
            var preconditions = action.Preconditions;
            for (var i = 0; i < preconditions.Count; i++)
            {
                if (preconditions[i] is not null)
                {
                    continue;
                }

                failureReason = "The precondition collection contains a null entry.";
                return false;
            }

            var ensures = action.Ensures;
            for (var i = 0; i < ensures.Count; i++)
            {
                if (ensures[i] is not null)
                {
                    continue;
                }

                failureReason = "The guarantee collection contains a null entry.";
                return false;
            }

            var postconditions = action.FramePostconditions;
            for (var i = 0; i < postconditions.Length; i++)
            {
                if (postconditions[i] is not null)
                {
                    continue;
                }

                failureReason = "The postcondition collection contains a null entry.";
                return false;
            }

            var touched = action.FrameResources;
            for (var i = 0; i < touched.Length; i++)
            {
                if (touched[i] is not null)
                {
                    continue;
                }

                failureReason = "The action frame contains a null resource.";
                return false;
            }

            for (var i = 0; i < preconditions.Count; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var strength = preconditions[i].Strength;
                if (Enum.IsDefined(strength))
                {
                    continue;
                }

                failureReason = $"Precondition '{preconditions[i].Expression}' has unknown constraint strength "
                    + $"'{(int)strength}'.";
                return false;
            }

            if (action.RequiredAuthority is not null && string.IsNullOrWhiteSpace(action.RequiredAuthority))
            {
                failureReason = "The required authority name cannot be empty.";
                return false;
            }

            if (action.CompensatingActionName is not null && string.IsNullOrWhiteSpace(action.CompensatingActionName))
            {
                failureReason = "The compensating action name cannot be empty.";
                return false;
            }

            for (var i = 0; i < touched.Length; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var resource = touched[i];
                if (!Enum.IsDefined(resource.Kind))
                {
                    failureReason = $"The action frame contains unknown resource kind '{(int)resource.Kind}'.";
                    return false;
                }

                if (!string.IsNullOrWhiteSpace(resource.Name))
                {
                    continue;
                }

                failureReason = $"The declared {resource.Kind} resource name is empty.";
                return false;
            }

            if (postconditions.Length > 0
                && !ValidatePostconditionsInFrame(postconditions, touched, cancellationToken, out failureReason))
            {
                return false;
            }

            failureReason = null;
            return true;
        }

        private static bool ValidatePostconditionsInFrame(
            ImmutableArray<ActionPostcondition> postconditions,
            ImmutableArray<ActionResource> touched,
            CancellationToken cancellationToken,
            out string? failureReason)
        {
            HashSet<ActionResource>? largeFrame = touched.Length > 8 ? new HashSet<ActionResource>(touched) : null;
            for (var i = 0; i < postconditions.Length; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var postcondition = postconditions[i];
                if (!Enum.IsDefined(postcondition.Kind))
                {
                    failureReason = $"The action declares unknown postcondition kind '{(int)postcondition.Kind}'.";
                    return false;
                }

                var mutated = postcondition.Kind switch
                {
                    PostconditionKind.ModifiesProperty when !string.IsNullOrWhiteSpace(postcondition.PropertyName) =>
                        ActionResource.Property(postcondition.PropertyName),
                    PostconditionKind.CreatesLink when !string.IsNullOrWhiteSpace(postcondition.LinkName) =>
                        ActionResource.Link(postcondition.LinkName),
                    PostconditionKind.EmitsEvent when !string.IsNullOrWhiteSpace(postcondition.EventTypeName) =>
                        ActionResource.Event(postcondition.EventTypeName),
                    _ => null,
                };
                if (mutated is null)
                {
                    failureReason = postcondition.Kind switch
                    {
                        PostconditionKind.ModifiesProperty => "A ModifiesProperty postcondition must name the property.",
                        PostconditionKind.CreatesLink => "A CreatesLink postcondition must name the created link.",
                        PostconditionKind.EmitsEvent => "An EmitsEvent postcondition must name the event type.",
                        _ => "The postcondition is invalid.",
                    };
                    return false;
                }

                var inFrame = largeFrame is not null
                    ? largeFrame.Contains(mutated)
                    : ContainsResourceLinear(touched, mutated);
                if (inFrame)
                {
                    continue;
                }

                failureReason = $"Postcondition mutates '{mutated.Kind}:{mutated.Name}' outside the declared frame.";
                return false;
            }

            failureReason = null;
            return true;
        }

        private static bool ContainsResourceLinear(ImmutableArray<ActionResource> resources, ActionResource target)
        {
            for (var i = 0; i < resources.Length; i++)
            {
                if (resources[i].Equals(target))
                {
                    return true;
                }
            }

            return false;
        }

        private static ImmutableArray<KeyValuePair<string, string>> BuildWitnessArray(
            CompiledDomain[] domains,
            ReadOnlySpan<int> witnessCells)
        {
            var count = 0;
            for (var d = 0; d < domains.Length; d++)
            {
                if (witnessCells[d] >= 0)
                {
                    count++;
                }
            }

            if (count == 0)
            {
                return ImmutableArray<KeyValuePair<string, string>>.Empty;
            }

            var witnessBuilder = ImmutableArray.CreateBuilder<KeyValuePair<string, string>>(count);
            for (var d = 0; d < domains.Length; d++)
            {
                var cellIndex = witnessCells[d];
                if (cellIndex < 0)
                {
                    continue;
                }

                var domain = domains[d];
                witnessBuilder.Add(new KeyValuePair<string, string>(
                    domain.ResourceKey,
                    domain.FormatCellDisplay(cellIndex)));
            }

            return witnessBuilder.MoveToImmutable();
        }

        private KernelDecision SolveSingleDomain(
            int formulaId,
            CompiledDomain[] domains,
            int[] slotByResource,
            bool minimizeWitness,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            var domain = domains[0];
            var cellCount = domain.CellCount;
            Span<int> singleCell = stackalloc int[1];
            var firstSatCell = -1;
            var sawFalse = false;

            for (var c = 0; c < cellCount; c++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                budget.Charge(domain.GetCellKeyWeight(c) + SearchKeyOverhead);
                singleCell[0] = c;
                var val = EvaluateArenaKleene(formulaId, domains, slotByResource, singleCell, ref budget, cancellationToken);
                if (val != LogicTruthValue.True)
                {
                    sawFalse = true;
                    if (firstSatCell >= 0)
                    {
                        break;
                    }

                    continue;
                }

                if (!minimizeWitness)
                {
                    return new KernelDecision(LogicDecisionKind.Satisfiable);
                }

                if (firstSatCell < 0)
                {
                    firstSatCell = c;
                }

                if (sawFalse)
                {
                    break;
                }
            }

            if (firstSatCell < 0)
            {
                return new KernelDecision(LogicDecisionKind.Unsatisfiable);
            }

            if (!sawFalse)
            {
                return new KernelDecision(LogicDecisionKind.Satisfiable, ImmutableArray<KeyValuePair<string, string>>.Empty);
            }

            return new KernelDecision(
                LogicDecisionKind.Satisfiable,
                ImmutableArray.Create(new KeyValuePair<string, string>(
                    domain.ResourceKey,
                    domain.FormatCellDisplay(firstSatCell))));
        }

        private bool IsSeparableConjunction(int formulaId)
        {
            var root = nodes[formulaId];
            if (root.Kind != NodeKind.All)
            {
                return false;
            }

            var start = root.OperandStart;
            var count = root.OperandCount;
            for (var i = 0; i < count; i++)
            {
                var child = nodes[operandPool[start + i]];
                var resCount = BitOperations.PopCount(child.ResourceMask64) + (child.OverflowResources?.Length ?? 0);
                if (resCount > 1)
                {
                    return false;
                }
            }

            return true;
        }

        private KernelDecision SolveSeparableConjunction(
            int formulaId,
            CompiledDomain[] domains,
            int[] slotByResource,
            bool minimizeWitness,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            var root = nodes[formulaId];
            var opCount = root.OperandCount;
            var opStart = root.OperandStart;
            var domainCount = domains.Length;

            using var rentedBufLease = PooledArrayLease<int>.Rent((domainCount * 2) + opCount);
            var rentedBuf = rentedBufLease.Span;
            var heads = rentedBuf.Slice(0, domainCount);
            var witnessCells = rentedBuf.Slice(domainCount, domainCount);
            var nexts = rentedBuf.Slice(domainCount * 2, opCount);
            heads.Fill(-1);
            witnessCells.Fill(-1);

            for (var i = opCount - 1; i >= 0; i--)
            {
                var childId = operandPool[opStart + i];
                if (childId == FalseId)
                {
                    return new KernelDecision(LogicDecisionKind.Unsatisfiable);
                }

                if (childId == TrueId)
                {
                    continue;
                }

                var child = nodes[childId];
                var resId = child.ResourceMask64 != 0
                    ? BitOperations.TrailingZeroCount(child.ResourceMask64)
                    : child.OverflowResources![0];
                var slot = slotByResource[resId];
                nexts[i] = heads[slot];
                heads[slot] = i;
            }

            using var assignmentLease = PooledArrayLease<int>.Rent(domainCount);
            var assignment = assignmentLease.Span;
            assignment.Fill(-1);
            for (var d = 0; d < domainCount; d++)
            {
                if (!EvaluateSeparableDomain(
                        d,
                        opStart,
                        domains[d],
                        domains,
                        slotByResource,
                        heads[d],
                        nexts,
                        assignment,
                        minimizeWitness,
                        ref budget,
                        cancellationToken,
                        out var selectedCell))
                {
                    return new KernelDecision(LogicDecisionKind.Unsatisfiable);
                }

                witnessCells[d] = selectedCell;
            }

            return minimizeWitness
                ? new KernelDecision(LogicDecisionKind.Satisfiable, BuildWitnessArray(domains, witnessCells))
                : new KernelDecision(LogicDecisionKind.Satisfiable);
        }

        private bool EvaluateSeparableDomain(
            int d,
            int opStart,
            CompiledDomain domain,
            CompiledDomain[] domains,
            int[] slotByResource,
            int headEdge,
            ReadOnlySpan<int> nexts,
            Span<int> assignment,
            bool minimizeWitness,
            ref SolverBudget budget,
            CancellationToken cancellationToken,
            out int selectedWitnessCell)
        {
            var cellCount = domain.CellCount;
            var firstSat = -1;
            var sawFalse = false;

            for (var c = 0; c < cellCount; c++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                budget.Charge(domain.GetCellKeyWeight(c) + SearchKeyOverhead);
                assignment[d] = c;
                var allTrue = AreAllSeparableConjunctsTrue(
                    headEdge,
                    opStart,
                    domains,
                    slotByResource,
                    nexts,
                    assignment,
                    ref budget,
                    cancellationToken);
                if (!allTrue)
                {
                    sawFalse = true;
                    if (firstSat >= 0)
                    {
                        break;
                    }

                    continue;
                }

                if (!minimizeWitness)
                {
                    firstSat = c;
                    break;
                }

                if (firstSat < 0)
                {
                    firstSat = c;
                }

                if (sawFalse)
                {
                    break;
                }
            }

            assignment[d] = -1;
            if (firstSat < 0)
            {
                selectedWitnessCell = -1;
                return false;
            }

            selectedWitnessCell = (!minimizeWitness || sawFalse) ? firstSat : -1;
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool AreAllSeparableConjunctsTrue(
            int headEdge,
            int opStart,
            CompiledDomain[] domains,
            int[] slotByResource,
            ReadOnlySpan<int> nexts,
            ReadOnlySpan<int> assignment,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            for (var edge = headEdge; edge >= 0; edge = nexts[edge])
            {
                var conjunctId = operandPool[opStart + edge];
                var truth = EvaluateArenaKleene(
                    conjunctId,
                    domains,
                    slotByResource,
                    assignment,
                    ref budget,
                    cancellationToken);
                if (truth != LogicTruthValue.True)
                {
                    return false;
                }
            }

            return true;
        }

        private void MinimizeWitnessArena(
            int formulaId,
            CompiledDomain[] domains,
            int[] slotByResource,
            int[] witnessCells,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            CdclSolver? negSolver = null;
            for (var d = domains.Length - 1; d >= 0; d--)
            {
                if (witnessCells[d] < 0)
                {
                    continue;
                }

                cancellationToken.ThrowIfCancellationRequested();
                var saved = witnessCells[d];
                witnessCells[d] = -1;
                bool removable;
                try
                {
                    removable = IsArenaDomainAssignmentRemovable(
                        formulaId,
                        domains,
                        slotByResource,
                        witnessCells,
                        d,
                        saved,
                        ref negSolver,
                        ref budget,
                        cancellationToken);
                }
                catch (SolverBudgetExceededException)
                {
                    witnessCells[d] = saved;
                    return;
                }

                if (!removable)
                {
                    witnessCells[d] = saved;
                }
            }
        }

        private bool IsArenaDomainAssignmentRemovable(
            int formulaId,
            CompiledDomain[] domains,
            int[] slotByResource,
            int[] witnessCells,
            int d,
            int saved,
            ref CdclSolver? negSolver,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            var kleene = EvaluateArenaKleene(
                formulaId,
                domains,
                slotByResource,
                witnessCells,
                ref budget,
                cancellationToken);
            if (kleene == LogicTruthValue.True)
            {
                return true;
            }

            if (kleene == LogicTruthValue.False)
            {
                return false;
            }

            var domainCellCount = domains[d].CellCount;
            if (saved != 0 && IsArenaBoundaryCellRefuted(formulaId, domains, slotByResource, witnessCells, d, 0, ref budget, cancellationToken))
            {
                witnessCells[d] = -1;
                return false;
            }

            if (domainCellCount > 1
                && saved != domainCellCount - 1
                && IsArenaBoundaryCellRefuted(formulaId, domains, slotByResource, witnessCells, d, domainCellCount - 1, ref budget, cancellationToken))
            {
                witnessCells[d] = -1;
                return false;
            }

            witnessCells[d] = -1;
            negSolver ??= new CdclSolver(
                nodes,
                operandPool,
                literals,
                domains,
                slotByResource,
                MakeNot(formulaId),
                ref budget,
                cancellationToken);
            return !negSolver.SolveWithDomainAssumptions(witnessCells, ref budget, cancellationToken);
        }

        private bool IsArenaBoundaryCellRefuted(
            int formulaId,
            CompiledDomain[] domains,
            int[] slotByResource,
            int[] witnessCells,
            int d,
            int candidateCell,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            witnessCells[d] = candidateCell;
            return EvaluateArenaKleene(formulaId, domains, slotByResource, witnessCells, ref budget, cancellationToken) == LogicTruthValue.False;
        }

        private LogicTruthValue EvaluateArenaKleene(
            int rootId,
            CompiledDomain[] domains,
            int[] slotByResource,
            ReadOnlySpan<int> assignment,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            if (evalCache.Length < nodes.Count)
            {
                Array.Resize(ref evalCache, Math.Max(nodes.Count, evalCache.Length * 2));
            }

            if (++currentEvalStamp == (1 << 28))
            {
                Array.Clear(evalCache, 0, evalCache.Length);
                currentEvalStamp = 1;
            }

            return EvaluateArenaNode(rootId, domains, slotByResource, assignment, ref budget, cancellationToken);
        }

        private LogicTruthValue EvaluateArenaNode(
            int nodeId,
            CompiledDomain[] domains,
            int[] slotByResource,
            ReadOnlySpan<int> assignment,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            var stampEntry = evalCache[nodeId];
            if ((stampEntry >> 2) == currentEvalStamp)
            {
                return (LogicTruthValue)(stampEntry & 3);
            }

            var node = nodes[nodeId];
            switch (node.Kind)
            {
                case NodeKind.False:
                    return LogicTruthValue.False;
                case NodeKind.True:
                    return LogicTruthValue.True;
                case NodeKind.BooleanAtom:
                {
                    var slot = slotByResource[node.ResourceId];
                    var cell = assignment[slot];
                    if (cell < 0)
                    {
                        return LogicTruthValue.Unknown;
                    }

                    return cell == domains[slot].BooleanTrueCellIndex
                        ? LogicTruthValue.True
                        : LogicTruthValue.False;
                }

                case NodeKind.Comparison:
                {
                    var slot = slotByResource[node.ResourceId];
                    var cell = assignment[slot];
                    if (cell < 0)
                    {
                        return LogicTruthValue.Unknown;
                    }

                    var domain = domains[slot];
                    var targetCell = domain.GetLiteralCellIndex(literals[node.LiteralIndex]);
                    return EvaluateCellComparison(cell, domain.NullCellIndex, node.ComparisonOp, targetCell)
                        ? LogicTruthValue.True
                        : LogicTruthValue.False;
                }

                case NodeKind.Not:
                {
                    var inner = EvaluateArenaNode(node.SingleOperand, domains, slotByResource, assignment, ref budget, cancellationToken);
                    var negated = inner switch
                    {
                        LogicTruthValue.True => LogicTruthValue.False,
                        LogicTruthValue.False => LogicTruthValue.True,
                        _ => LogicTruthValue.Unknown,
                    };
                    evalCache[nodeId] = (currentEvalStamp << 2) | (int)negated;
                    return negated;
                }
            }

            cancellationToken.ThrowIfCancellationRequested();
            budget.Charge(SearchKeyOverhead + (node.OperandCount * 4L));

            var result = node.Kind == NodeKind.All
                ? EvaluateArenaAll(node, domains, slotByResource, assignment, ref budget, cancellationToken)
                : EvaluateArenaAny(node, domains, slotByResource, assignment, ref budget, cancellationToken);

            evalCache[nodeId] = (currentEvalStamp << 2) | (int)result;
            return result;
        }

        private LogicTruthValue EvaluateArenaAll(
            FormulaNode node,
            CompiledDomain[] domains,
            int[] slotByResource,
            ReadOnlySpan<int> assignment,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            var sawUnknown = false;
            for (var i = 0; i < node.OperandCount; i++)
            {
                var v = EvaluateArenaNode(operandPool[node.OperandStart + i], domains, slotByResource, assignment, ref budget, cancellationToken);
                if (v == LogicTruthValue.False)
                {
                    return LogicTruthValue.False;
                }

                sawUnknown |= v == LogicTruthValue.Unknown;
            }

            return sawUnknown ? LogicTruthValue.Unknown : LogicTruthValue.True;
        }

        private LogicTruthValue EvaluateArenaAny(
            FormulaNode node,
            CompiledDomain[] domains,
            int[] slotByResource,
            ReadOnlySpan<int> assignment,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            var sawUnknown = false;
            for (var i = 0; i < node.OperandCount; i++)
            {
                var v = EvaluateArenaNode(operandPool[node.OperandStart + i], domains, slotByResource, assignment, ref budget, cancellationToken);
                if (v == LogicTruthValue.True)
                {
                    return LogicTruthValue.True;
                }

                sawUnknown |= v == LogicTruthValue.Unknown;
            }

            return sawUnknown ? LogicTruthValue.Unknown : LogicTruthValue.False;
        }

        private int BuildRequirementFormula(
            IReadOnlyList<ActionPrecondition> preconditions,
            bool materializePredicate,
            out ActionPredicate? requirementPredicate,
            CancellationToken cancellationToken)
        {
            var count = preconditions.Count;
            if (count == 0)
            {
                requirementPredicate = materializePredicate ? ActionPredicate.True : null;
                return TrueId;
            }

            ActionPredicate? singleHard = null;
            List<ActionPredicate>? multipleHard = null;
            var hardCount = 0;
            for (var i = 0; i < count; i++)
            {
                var pre = preconditions[i];
                if (pre.Strength != ConstraintStrength.Hard)
                {
                    continue;
                }

                hardCount++;
                if (hardCount == 1)
                {
                    singleHard = pre.Predicate;
                }
                else
                {
                    multipleHard ??= [singleHard!];
                    multipleHard.Add(pre.Predicate);
                }
            }

            if (hardCount == 0)
            {
                requirementPredicate = materializePredicate ? ActionPredicate.True : null;
                return TrueId;
            }

            if (hardCount == 1)
            {
                requirementPredicate = materializePredicate ? singleHard : null;
                return ImportPredicate(singleHard!, cancellationToken);
            }

            requirementPredicate = materializePredicate ? ActionPredicate.All(multipleHard!) : null;
            using var idsLease = PooledArrayLease<int>.Rent(multipleHard!.Count);
            var ids = idsLease.Span;
            for (var i = 0; i < multipleHard.Count; i++)
            {
                ids[i] = ImportPredicate(multipleHard[i], cancellationToken);
            }

            return MakeJunctionFromSpan(NodeKind.All, ids);
        }

        private bool TryBuildGuaranteeFormula(
            ActionDescriptor action,
            out int declaredGuaranteeId,
            out string? failureReason,
            CancellationToken cancellationToken)
        {
            failureReason = null;
            var ensures = action.Ensures;
            var postconditions = action.Postconditions;

            var createdLinkCount = 0;
            for (var i = 0; i < postconditions.Count; i++)
            {
                if (postconditions[i].Kind != PostconditionKind.CreatesLink)
                {
                    continue;
                }

                if (string.IsNullOrWhiteSpace(postconditions[i].LinkName))
                {
                    declaredGuaranteeId = TrueId;
                    failureReason = "A CreatesLink postcondition must name the created link.";
                    return false;
                }

                createdLinkCount++;
            }

            var totalTerms = ensures.Count + createdLinkCount;
            if (totalTerms == 0)
            {
                declaredGuaranteeId = TrueId;
                return true;
            }

            if (totalTerms == 1 && ensures.Count == 1)
            {
                declaredGuaranteeId = ImportPredicate(ensures[0].Predicate, cancellationToken);
                return true;
            }

            using var idsLease = PooledArrayLease<int>.Rent(totalTerms);
            var ids = idsLease.Span;
            var pos = 0;
            for (var i = 0; i < ensures.Count; i++)
            {
                ids[pos++] = ImportPredicate(ensures[i].Predicate, cancellationToken);
            }

            for (var i = 0; i < postconditions.Count; i++)
            {
                if (postconditions[i].Kind != PostconditionKind.CreatesLink)
                {
                    continue;
                }

                var linkPred = ActionPredicate.LinkExists(postconditions[i].LinkName!);
                ids[pos++] = InternLinkAtom((LinkExistsPredicate)linkPred);
            }

            declaredGuaranteeId = MakeJunctionFromSpan(NodeKind.All, ids.Slice(0, pos));
            return true;
        }

        private ActionPredicate RebuildJunctionPredicate(FormulaNode node, bool isAll)
        {
            var array = new ActionPredicate[node.OperandCount];
            for (var i = 0; i < node.OperandCount; i++)
            {
                array[i] = ToPredicate(operandPool[node.OperandStart + i]);
            }

            return isAll ? ActionPredicate.All(array) : ActionPredicate.Any(array);
        }

        private int ImportJunction(ImmutableArray<ActionPredicate> operands, bool isAll, CancellationToken cancellationToken)
        {
            if (operands.IsEmpty)
            {
                return isAll ? TrueId : FalseId;
            }

            using var idsLease = PooledArrayLease<int>.Rent(operands.Length);
            var ids = idsLease.Span;
            for (var i = 0; i < operands.Length; i++)
            {
                var childId = ImportPredicate(operands[i], cancellationToken);
                if (isAll && childId == FalseId)
                {
                    return FalseId;
                }

                if (!isAll && childId == TrueId)
                {
                    return TrueId;
                }

                ids[i] = childId;
            }

            return MakeJunctionFromSpan(isAll ? NodeKind.All : NodeKind.Any, ids);
        }

        private int InternComparison(PropertyComparisonPredicate predicate)
        {
            var prop = predicate.PropertyReference;
            if (!propertyKeyByName.TryGetValue(prop.Name, out var resourceKey))
            {
                resourceKey = "property|" + prop.Name;
                propertyKeyByName.Add(prop.Name, resourceKey);
            }

            var resourceId = InternResource(
                resourceKey,
                prop.ScalarKind,
                prop.IsNullable,
                prop.EnumTypeName,
                propertyName: prop.Name,
                writableLinkName: null);
            var literalIndex = InternLiteral(predicate.Value);
            var atomKey = new AtomKey(NodeKind.Comparison, resourceId, predicate.Operator, literalIndex);
            if (atomIntern.TryGetValue(atomKey, out var existing))
            {
                return existing;
            }

            var atomWeight = 34L
                + resourceKey.Length
                + (prop.EnumTypeName?.Length ?? 0)
                + (predicate.Value.TypeName?.Length ?? 0)
                + predicate.Value.CanonicalValue.Length;
            var node = FormulaNode.CreateAtom(
                NodeKind.Comparison,
                resourceId,
                predicate.Operator,
                literalIndex,
                predicate,
                atomWeight);
            var id = nodes.Count;
            nodes.Add(node);
            atomIntern.Add(atomKey, id);
            return id;
        }

        private int InternLinkAtom(LinkExistsPredicate predicate)
        {
            if (!linkKeyByName.TryGetValue(predicate.LinkName, out var resourceKey))
            {
                resourceKey = "link|" + predicate.LinkName;
                linkKeyByName.Add(predicate.LinkName, resourceKey);
            }

            var resourceId = InternResource(
                resourceKey,
                PredicateScalarKind.Boolean,
                isNullable: false,
                enumTypeName: null,
                propertyName: null,
                writableLinkName: predicate.LinkName);
            var atomKey = new AtomKey(NodeKind.BooleanAtom, resourceId, PredicateComparisonOperator.Equal, -1);
            if (atomIntern.TryGetValue(atomKey, out var existing))
            {
                return existing;
            }

            var node = FormulaNode.CreateAtom(
                NodeKind.BooleanAtom,
                resourceId,
                PredicateComparisonOperator.Equal,
                -1,
                predicate,
                22L + resourceKey.Length);
            var id = nodes.Count;
            nodes.Add(node);
            atomIntern.Add(atomKey, id);
            return id;
        }

        private int InternRelationAtom(RelationHoldsPredicate predicate)
        {
            if (!relationKeyByToken.TryGetValue(predicate.CanonicalToken, out var resourceKey))
            {
                resourceKey = "relation|" + predicate.CanonicalToken;
                relationKeyByToken.Add(predicate.CanonicalToken, resourceKey);
            }

            var firstHop = predicate.LinkPath.IsEmpty ? predicate.RelationName : predicate.LinkPath[0];
            var resourceId = InternResource(
                resourceKey,
                PredicateScalarKind.Boolean,
                isNullable: false,
                enumTypeName: null,
                propertyName: null,
                writableLinkName: firstHop);
            var atomKey = new AtomKey(NodeKind.BooleanAtom, resourceId, PredicateComparisonOperator.Equal, -1);
            if (atomIntern.TryGetValue(atomKey, out var existing))
            {
                return existing;
            }

            var node = FormulaNode.CreateAtom(
                NodeKind.BooleanAtom,
                resourceId,
                PredicateComparisonOperator.Equal,
                -1,
                predicate,
                22L + resourceKey.Length);
            var id = nodes.Count;
            nodes.Add(node);
            atomIntern.Add(atomKey, id);
            return id;
        }

        private int InternResource(
            string key,
            PredicateScalarKind scalarKind,
            bool isNullable,
            string? enumTypeName,
            string? propertyName,
            string? writableLinkName)
        {
            var sig = new ResourceSignatureKey(key, scalarKind, isNullable, enumTypeName);
            if (resourceIndexBySignature.TryGetValue(sig, out var existing))
            {
                return existing;
            }

            var id = resources.Count;
            if (firstResourceByKey.TryGetValue(key, out _))
            {
                hasAnyMetadataConflict = true;
            }
            else
            {
                firstResourceByKey.Add(key, id);
            }

            resources.Add(new ResourceEntry(key, scalarKind, isNullable, enumTypeName, propertyName, writableLinkName));
            resourceIndexBySignature.Add(sig, id);
            if (propertyName is not null)
            {
                if (!propertyResourceIds.TryGetValue(propertyName, out var propList))
                {
                    propList = new List<int>(1);
                    propertyResourceIds.Add(propertyName, propList);
                }

                propList.Add(id);
            }

            if (writableLinkName is not null)
            {
                if (!linkResourceIds.TryGetValue(writableLinkName, out var linkList))
                {
                    linkList = new List<int>(1);
                    linkResourceIds.Add(writableLinkName, linkList);
                }

                linkList.Add(id);
            }

            return id;
        }

        private int InternLiteral(PredicateLiteral literal)
        {
            if (literalIndexByValue.TryGetValue(literal, out var existing))
            {
                return existing;
            }

            var index = literals.Count;
            literals.Add(literal);
            literalIndexByValue.Add(literal, index);
            return index;
        }

        private int MakeNot(int operandId)
        {
            if (operandId == FalseId)
            {
                return TrueId;
            }

            if (operandId == TrueId)
            {
                return FalseId;
            }

            var child = nodes[operandId];
            if (child.Kind == NodeKind.Not)
            {
                return child.SingleOperand;
            }

            if (notIntern.TryGetValue(operandId, out var existing))
            {
                return existing;
            }

            var node = FormulaNode.CreateNot(operandId, child.ResourceMask64, child.OverflowResources, child.Weight + 8);
            var id = nodes.Count;
            nodes.Add(node);
            notIntern.Add(operandId, id);
            return id;
        }

        private int MakeAll(int leftId, int rightId)
        {
            if (leftId == FalseId || rightId == FalseId)
            {
                return FalseId;
            }

            if (leftId == TrueId)
            {
                return rightId;
            }

            if (rightId == TrueId || leftId == rightId)
            {
                return leftId;
            }

            Span<int> pair = [leftId, rightId];
            return MakeJunctionFromSpan(NodeKind.All, pair);
        }

        private int MakeJunctionFromSpan(NodeKind kind, ReadOnlySpan<int> rawOperands)
        {
            var isAll = kind == NodeKind.All;
            var shortCircuit = isAll ? FalseId : TrueId;
            var identity = isAll ? TrueId : FalseId;

            var flatCapacity = 0;
            for (var i = 0; i < rawOperands.Length; i++)
            {
                var id = rawOperands[i];
                if (id == shortCircuit)
                {
                    return shortCircuit;
                }

                if (id == identity)
                {
                    continue;
                }

                var child = nodes[id];
                flatCapacity += child.Kind == kind ? child.OperandCount : 1;
            }

            if (flatCapacity == 0)
            {
                return identity;
            }

            using var rentedLease = PooledArrayLease<int>.Rent(flatCapacity);
            var rented = rentedLease.Span;
            var count = 0;
            for (var i = 0; i < rawOperands.Length; i++)
            {
                var id = rawOperands[i];
                if (id == identity)
                {
                    continue;
                }

                AppendJunctionOperand(kind, id, rented, ref count);
            }

            var span = rented.Slice(0, count);
            span.Sort();
            var write = 1;
            for (var read = 1; read < span.Length; read++)
            {
                if (span[read] != span[write - 1])
                {
                    span[write++] = span[read];
                }
            }

            if (write == 1)
            {
                return span[0];
            }

            var hash = ComputeOperandHash(kind, span.Slice(0, write));
            var start = operandPool.Count;
            for (var i = 0; i < write; i++)
            {
                operandPool.Add(span[i]);
            }

            var key = new JunctionKey(kind, operandPool, start, write, hash);
            if (junctionIntern.TryGetValue(key, out var existingId))
            {
                operandPool.RemoveRange(start, write);
                return existingId;
            }

            ulong mask64 = 0;
            HashSet<int>? overflowSet = null;
            var weight = 8L;
            for (var i = 0; i < write; i++)
            {
                var child = nodes[span[i]];
                mask64 |= child.ResourceMask64;
                weight += child.Weight + 4L;
                if (child.OverflowResources is not { } overflow)
                {
                    continue;
                }

                overflowSet ??= new HashSet<int>();
                AddOverflowToSet(overflowSet, overflow);
            }

            int[]? overflowArray = null;
            if (overflowSet is { Count: > 0 })
            {
                overflowArray = new int[overflowSet.Count];
                overflowSet.CopyTo(overflowArray);
                Array.Sort(overflowArray);
            }

            var newNode = FormulaNode.CreateJunction(kind, start, write, mask64, overflowArray, weight);
            var newId = nodes.Count;
            nodes.Add(newNode);
            junctionIntern.Add(key, newId);
            return newId;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void AppendJunctionOperand(NodeKind kind, int id, Span<int> destination, ref int count)
        {
            var child = nodes[id];
            if (child.Kind == kind)
            {
                for (var j = 0; j < child.OperandCount; j++)
                {
                    destination[count++] = operandPool[child.OperandStart + j];
                }
            }
            else
            {
                destination[count++] = id;
            }
        }

        private static void AddOverflowToSet(HashSet<int> overflowSet, int[] overflow)
        {
            foreach (var r in overflow)
            {
                overflowSet.Add(r);
            }
        }

        private static int ComputeOperandHash(NodeKind kind, ReadOnlySpan<int> operands)
        {
            unchecked
            {
                var hash = ((int)kind * 397) ^ operands.Length;
                for (var i = 0; i < operands.Length; i++)
                {
                    hash = (hash * 31) + operands[i];
                }

                return hash;
            }
        }

        private bool HasResourceMetadataConflict(int formulaA, int formulaB, out string? failureReason)
        {
            if (!hasAnyMetadataConflict)
            {
                failureReason = null;
                return false;
            }

            var nodeA = nodes[formulaA];
            var nodeB = nodes[formulaB];
            var mask64 = nodeA.ResourceMask64 | nodeB.ResourceMask64;
            var seenByKey = new Dictionary<string, int>(StringComparer.Ordinal);

            var limit64 = Math.Min(resources.Count, 64);
            for (var r = 0; r < limit64; r++)
            {
                if ((mask64 & (1UL << r)) == 0)
                {
                    continue;
                }

                var key = resources[r].Key;
                if (seenByKey.TryGetValue(key, out var prev) && prev != r)
                {
                    failureReason = $"Resource '{key}' is used with inconsistent scalar metadata.";
                    return true;
                }

                seenByKey[key] = r;
            }

            if (CheckOverflowConflict(nodeA.OverflowResources, seenByKey, out failureReason)
                || CheckOverflowConflict(nodeB.OverflowResources, seenByKey, out failureReason))
            {
                return true;
            }

            failureReason = null;
            return false;
        }

        private bool CheckOverflowConflict(int[]? overflow, Dictionary<string, int> seenByKey, out string? failureReason)
        {
            if (overflow is null)
            {
                failureReason = null;
                return false;
            }

            for (var i = 0; i < overflow.Length; i++)
            {
                var r = overflow[i];
                var key = resources[r].Key;
                if (seenByKey.TryGetValue(key, out var prev) && prev != r)
                {
                    failureReason = $"Resource '{key}' is used with inconsistent scalar metadata.";
                    return true;
                }

                seenByKey[key] = r;
            }

            failureReason = null;
            return false;
        }

        private void ComputeWrittenMask(
            IReadOnlyList<ActionResource> touchedResources,
            out ulong writtenMask64,
            out HashSet<int>? writtenOverflow)
        {
            writtenMask64 = 0;
            writtenOverflow = null;
            if (touchedResources.Count == 0 || resources.Count == 0)
            {
                return;
            }

            for (var t = 0; t < touchedResources.Count; t++)
            {
                var touched = touchedResources[t];
                List<int>? matching = touched.Kind switch
                {
                    ActionResourceKind.Property when propertyResourceIds.TryGetValue(touched.Name, out var list) => list,
                    ActionResourceKind.Link when linkResourceIds.TryGetValue(touched.Name, out var list) => list,
                    _ => null,
                };

                if (matching is null)
                {
                    continue;
                }

                MarkMatchingWrittenResources(matching, ref writtenMask64, ref writtenOverflow);
            }
        }

        private static void MarkMatchingWrittenResources(
            List<int> matching,
            ref ulong writtenMask64,
            ref HashSet<int>? writtenOverflow)
        {
            for (var m = 0; m < matching.Count; m++)
            {
                var r = matching[m];
                if (r < 64)
                {
                    writtenMask64 |= 1UL << r;
                }
                else
                {
                    writtenOverflow ??= new HashSet<int>();
                    writtenOverflow.Add(r);
                }
            }
        }

        private bool AreAllResourcesWritten(int formulaId, ulong writtenMask64, HashSet<int>? writtenOverflow)
        {
            var node = nodes[formulaId];
            if ((node.ResourceMask64 & ~writtenMask64) != 0)
            {
                return false;
            }

            if (node.OverflowResources is not { } overflow)
            {
                return true;
            }

            if (writtenOverflow is null)
            {
                return false;
            }

            for (var i = 0; i < overflow.Length; i++)
            {
                if (!writtenOverflow.Contains(overflow[i]))
                {
                    return false;
                }
            }

            return true;
        }

        private bool AreNoResourcesWritten(int formulaId, ulong writtenMask64, HashSet<int>? writtenOverflow)
        {
            var node = nodes[formulaId];
            if ((node.ResourceMask64 & writtenMask64) != 0)
            {
                return false;
            }

            if (node.OverflowResources is null || writtenOverflow is null)
            {
                return true;
            }

            for (var i = 0; i < node.OverflowResources.Length; i++)
            {
                if (writtenOverflow.Contains(node.OverflowResources[i]))
                {
                    return false;
                }
            }

            return true;
        }

        private bool TryForget(
            int formulaId,
            ulong writtenMask64,
            HashSet<int>? writtenOverflow,
            out int projectedId,
            out string? failureReason,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            failureReason = null;

            var orderedWritten = CollectReferencedWrittenResources(formulaId, writtenMask64, writtenOverflow);
            if (orderedWritten.Length == 0)
            {
                projectedId = formulaId;
                return true;
            }

            var pendingMask64 = 0UL;
            HashSet<int>? pendingOverflow = null;
            for (var i = 0; i < orderedWritten.Length; i++)
            {
                var r = orderedWritten[i];
                if (r < 64)
                {
                    pendingMask64 |= 1UL << r;
                }
                else
                {
                    pendingOverflow ??= new HashSet<int>();
                    pendingOverflow.Add(r);
                }
            }

            var conjuncts = new List<int>(8);
            var conjunctsByResource = new Dictionary<int, List<int>>(orderedWritten.Length);
            AddProjectionConjuncts(formulaId, conjuncts, conjunctsByResource, pendingMask64, pendingOverflow, cancellationToken);

            var budget = new SolverBudget(MaxProjectionCost);
            var dependentBuffer = new List<int>(4);
            var altBuffer = new List<int>(16);

            for (var w = 0; w < orderedWritten.Length; w++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var resourceId = orderedWritten[w];
                if (resourceId < 64)
                {
                    pendingMask64 &= ~(1UL << resourceId);
                }
                else
                {
                    pendingOverflow?.Remove(resourceId);
                }

                if (!conjunctsByResource.TryGetValue(resourceId, out var indexes))
                {
                    continue;
                }

                conjunctsByResource.Remove(resourceId);
                CollectDependentConjuncts(conjuncts, indexes, dependentBuffer);
                if (dependentBuffer.Count == 0)
                {
                    continue;
                }

                var scopeId = dependentBuffer.Count == 1
                    ? dependentBuffer[0]
                    : MakeJunctionFromList(NodeKind.All, dependentBuffer);
                if (!DependsOnResource(scopeId, resourceId))
                {
                    AddProjectionConjuncts(scopeId, conjuncts, conjunctsByResource, pendingMask64, pendingOverflow, cancellationToken);
                    continue;
                }

                var domain = BuildSingleDomain(scopeId, resourceId, cancellationToken);
                if (!TryProjectSingleResourceScope(scopeId, resourceId, domain, altBuffer, ref budget, cancellationToken, out var projectedScopeId))
                {
                    projectedId = formulaId;
                    failureReason = ProjectionBudgetExceededReason;
                    return false;
                }

                AddProjectionConjuncts(projectedScopeId, conjuncts, conjunctsByResource, pendingMask64, pendingOverflow, cancellationToken);
            }

            dependentBuffer.Clear();
            for (var i = 0; i < conjuncts.Count; i++)
            {
                if (conjuncts[i] >= 0)
                {
                    dependentBuffer.Add(conjuncts[i]);
                }
            }

            projectedId = dependentBuffer.Count == 0
                ? TrueId
                : MakeJunctionFromList(NodeKind.All, dependentBuffer);
            return true;
        }

        private static void CollectDependentConjuncts(
            List<int> conjuncts,
            List<int> indexes,
            List<int> dependentBuffer)
        {
            dependentBuffer.Clear();
            for (var i = 0; i < indexes.Count; i++)
            {
                var idx = indexes[i];
                var c = conjuncts[idx];
                if (c < 0)
                {
                    continue;
                }

                dependentBuffer.Add(c);
                conjuncts[idx] = -1;
            }
        }

        private bool TryProjectSingleResourceScope(
            int scopeId,
            int resourceId,
            CompiledDomain domain,
            List<int> altBuffer,
            ref SolverBudget budget,
            CancellationToken cancellationToken,
            out int projectedScopeId)
        {
            altBuffer.Clear();
            for (var cellIndex = 0; cellIndex < domain.CellCount; cellIndex++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var altId = SubstituteSingleResource(scopeId, resourceId, domain, cellIndex, ref budget, cancellationToken);
                if (altId < 0)
                {
                    projectedScopeId = -1;
                    return false;
                }

                if (altId == TrueId)
                {
                    projectedScopeId = TrueId;
                    return true;
                }

                if (altId != FalseId)
                {
                    altBuffer.Add(altId);
                }
            }

            projectedScopeId = altBuffer.Count == 0
                ? FalseId
                : SimplifyLocally(MakeJunctionFromList(NodeKind.Any, altBuffer), ref budget, cancellationToken);
            return true;
        }

        private int MakeJunctionFromList(NodeKind kind, List<int> items)
        {
            using var rentedLease = PooledArrayLease<int>.Rent(items.Count);
            items.CopyTo(rentedLease.RawArray);
            return MakeJunctionFromSpan(kind, rentedLease.Span);
        }

        private int SimplifyLocally(
            int formulaId,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            if (formulaId is FalseId or TrueId)
            {
                return formulaId;
            }

            using var slotByResourceLease = PooledArrayLease<int>.Rent(Math.Max(1, resources.Count));
            var slotByResource = slotByResourceLease.RawArray;
            var domains = CollectDomainsForFormula(formulaId, slotByResource, cancellationToken);

            long totalAssignments = 1;
            for (var d = 0; d < domains.Length; d++)
            {
                totalAssignments *= domains[d].CellCount;
                if (totalAssignments > MaxLocalSimplificationAssignments)
                {
                    return formulaId;
                }
            }

            if (!budget.TryCharge(totalAssignments * Math.Max(1, domains.Length) * nodes[formulaId].Weight))
            {
                return formulaId;
            }

            using var cellIndexesLease = PooledArrayLease<int>.RentCleared(domains.Length);
            var span = cellIndexesLease.Span;
            var sawTrue = false;
            var sawFalse = false;
            var evalBudget = new SolverBudget(long.MaxValue);
            for (var a = 0L; a < totalAssignments; a++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var truth = EvaluateArenaKleene(formulaId, domains, slotByResource, span, ref evalBudget, cancellationToken);
                if (truth == LogicTruthValue.Unknown)
                {
                    return formulaId;
                }

                sawTrue |= truth == LogicTruthValue.True;
                sawFalse |= truth == LogicTruthValue.False;
                if (sawTrue && sawFalse)
                {
                    return formulaId;
                }

                AdvanceDomainCellTuple(span, domains);
            }

            return sawTrue ? TrueId : FalseId;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void AdvanceDomainCellTuple(Span<int> cellIndexes, CompiledDomain[] domains)
        {
            for (var i = domains.Length - 1; i >= 0; i--)
            {
                if (++cellIndexes[i] < domains[i].CellCount)
                {
                    return;
                }

                cellIndexes[i] = 0;
            }
        }

        private int SubstituteSingleResource(
            int formulaId,
            int resourceId,
            CompiledDomain domain,
            int cellIndex,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var node = nodes[formulaId];
            if (!budget.TryCharge(node.Weight))
            {
                return -1;
            }

            if (!DependsOnResource(formulaId, resourceId))
            {
                return formulaId;
            }

            switch (node.Kind)
            {
                case NodeKind.BooleanAtom:
                    return cellIndex == domain.BooleanTrueCellIndex ? TrueId : FalseId;
                case NodeKind.Comparison:
                {
                    var targetCell = domain.GetLiteralCellIndex(literals[node.LiteralIndex]);
                    return EvaluateCellComparison(cellIndex, domain.NullCellIndex, node.ComparisonOp, targetCell)
                        ? TrueId
                        : FalseId;
                }

                case NodeKind.Not:
                {
                    var childSub = SubstituteSingleResource(node.SingleOperand, resourceId, domain, cellIndex, ref budget, cancellationToken);
                    return childSub < 0 ? -1 : MakeNot(childSub);
                }

                case NodeKind.All:
                case NodeKind.Any:
                    return SubstituteJunctionSingleResource(node, resourceId, domain, cellIndex, ref budget, cancellationToken);

                default:
                    return formulaId;
            }
        }

        private int SubstituteJunctionSingleResource(
            FormulaNode node,
            int resourceId,
            CompiledDomain domain,
            int cellIndex,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            var isAll = node.Kind == NodeKind.All;
            var count = node.OperandCount;
            var start = node.OperandStart;
            using var bufferLease = PooledArrayLease<int>.Rent(count);
            var buffer = bufferLease.Span;
            for (var i = 0; i < count; i++)
            {
                var childId = operandPool[start + i];
                var sub = SubstituteSingleResource(childId, resourceId, domain, cellIndex, ref budget, cancellationToken);
                if (sub < 0)
                {
                    return -1;
                }

                if (isAll && sub == FalseId)
                {
                    return FalseId;
                }

                if (!isAll && sub == TrueId)
                {
                    return TrueId;
                }

                buffer[i] = sub;
            }

            return MakeJunctionFromSpan(node.Kind, buffer);
        }

        private bool DependsOnResource(int formulaId, int resourceId)
        {
            var node = nodes[formulaId];
            if (resourceId < 64)
            {
                return (node.ResourceMask64 & (1UL << resourceId)) != 0;
            }

            return node.OverflowResources is not null && Array.BinarySearch(node.OverflowResources, resourceId) >= 0;
        }

        private void AddProjectionConjuncts(
            int formulaId,
            List<int> conjuncts,
            Dictionary<int, List<int>> conjunctsByResource,
            ulong pendingMask64,
            HashSet<int>? pendingOverflow,
            CancellationToken cancellationToken)
        {
            var root = nodes[formulaId];
            if (root.Kind == NodeKind.All)
            {
                for (var i = 0; i < root.OperandCount; i++)
                {
                    AddSingleConjunct(operandPool[root.OperandStart + i], conjuncts, conjunctsByResource, pendingMask64, pendingOverflow, cancellationToken);
                }
            }
            else
            {
                AddSingleConjunct(formulaId, conjuncts, conjunctsByResource, pendingMask64, pendingOverflow, cancellationToken);
            }
        }

        private void AddSingleConjunct(
            int conjunctId,
            List<int> conjuncts,
            Dictionary<int, List<int>> conjunctsByResource,
            ulong pendingMask64,
            HashSet<int>? pendingOverflow,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (conjunctId == TrueId)
            {
                return;
            }

            var index = conjuncts.Count;
            conjuncts.Add(conjunctId);
            var node = nodes[conjunctId];
            var active64 = node.ResourceMask64 & pendingMask64;
            foreach (var bit in BitMask64.SetBits(active64))
            {
                RegisterResourceConjunct(conjunctsByResource, bit, index);
            }

            if (node.OverflowResources is not { } overflow || pendingOverflow is null)
            {
                return;
            }

            for (var i = 0; i < overflow.Length; i++)
            {
                var r = overflow[i];
                if (pendingOverflow.Contains(r))
                {
                    RegisterResourceConjunct(conjunctsByResource, r, index);
                }
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void RegisterResourceConjunct(
            Dictionary<int, List<int>> conjunctsByResource,
            int resourceId,
            int conjunctIndex)
        {
            if (!conjunctsByResource.TryGetValue(resourceId, out var list))
            {
                list = new List<int>(2);
                conjunctsByResource.Add(resourceId, list);
            }

            list.Add(conjunctIndex);
        }

        private int[] CollectReferencedWrittenResources(
            int formulaId,
            ulong writtenMask64,
            HashSet<int>? writtenOverflow)
        {
            var node = nodes[formulaId];
            var active64 = node.ResourceMask64 & writtenMask64;
            var count = BitOperations.PopCount(active64) + CountWrittenOverflow(node.OverflowResources, writtenOverflow);
            if (count == 0)
            {
                return [];
            }

            var result = new int[count];
            var pos = 0;
            foreach (var bit in BitMask64.SetBits(active64))
            {
                result[pos++] = bit;
            }

            AppendWrittenOverflow(node.OverflowResources, writtenOverflow, result, ref pos);
            Array.Sort(result, resourceKeyComparer);
            return result;
        }

        private static int CountWrittenOverflow(int[]? overflow, HashSet<int>? writtenOverflow)
        {
            if (overflow is null || writtenOverflow is null)
            {
                return 0;
            }

            var count = 0;
            for (var i = 0; i < overflow.Length; i++)
            {
                if (writtenOverflow.Contains(overflow[i]))
                {
                    count++;
                }
            }

            return count;
        }

        private static void AppendWrittenOverflow(
            int[]? overflow,
            HashSet<int>? writtenOverflow,
            int[] destination,
            ref int pos)
        {
            if (overflow is null || writtenOverflow is null)
            {
                return;
            }

            for (var i = 0; i < overflow.Length; i++)
            {
                var r = overflow[i];
                if (writtenOverflow.Contains(r))
                {
                    destination[pos++] = r;
                }
            }
        }

        private CompiledDomain BuildSingleDomain(int formulaId, int resourceId, CancellationToken cancellationToken)
        {
            var stamp = NextVisitStamp();
            IntList rawLiteralIndices = default;
            CollectLiteralIndicesForResource(formulaId, resourceId, ref rawLiteralIndices, stamp, cancellationToken);
            var span = rawLiteralIndices.Count == 0
                ? Span<int>.Empty
                : rawLiteralIndices.Items!.AsSpan(0, rawLiteralIndices.Count);
            return GetOrBuildDomain(resourceId, span);
        }

        private void CollectLiteralIndicesForResource(
            int formulaId,
            int resourceId,
            ref IntList destination,
            int stamp,
            CancellationToken cancellationToken)
        {
            if (!DependsOnResource(formulaId, resourceId) || visitStamps[formulaId] == stamp)
            {
                return;
            }

            visitStamps[formulaId] = stamp;
            cancellationToken.ThrowIfCancellationRequested();
            var node = nodes[formulaId];
            switch (node.Kind)
            {
                case NodeKind.Comparison when node.ResourceId == resourceId:
                    destination.Add(node.LiteralIndex);
                    break;
                case NodeKind.Not:
                    CollectLiteralIndicesForResource(node.SingleOperand, resourceId, ref destination, stamp, cancellationToken);
                    break;
                case NodeKind.All:
                case NodeKind.Any:
                    for (var i = 0; i < node.OperandCount; i++)
                    {
                        CollectLiteralIndicesForResource(operandPool[node.OperandStart + i], resourceId, ref destination, stamp, cancellationToken);
                    }

                    break;
            }
        }

        private CompiledDomain[] CollectDomainsForFormula(
            int rootFormulaId,
            int[] slotByResource,
            CancellationToken cancellationToken)
        {
            var rootNode = nodes[rootFormulaId];
            var active64 = rootNode.ResourceMask64;
            var domainCount = BitOperations.PopCount(active64) + (rootNode.OverflowResources?.Length ?? 0);
            if (domainCount == 0)
            {
                return [];
            }

            using var domainResourceIdsLease = PooledArrayLease<int>.Rent(domainCount);
            var domainResourceIds = domainResourceIdsLease.RawArray;
            var pos = 0;
            foreach (var bit in BitMask64.SetBits(active64))
            {
                domainResourceIds[pos++] = bit;
            }

            if (rootNode.OverflowResources is { } overflow)
            {
                for (var i = 0; i < overflow.Length; i++)
                {
                    domainResourceIds[pos++] = overflow[i];
                }
            }

            if (domainCount > 1)
            {
                Array.Sort(domainResourceIds, 0, domainCount, resourceKeyComparer);
            }

            for (var d = 0; d < domainCount; d++)
            {
                slotByResource[domainResourceIds[d]] = d;
            }

            using var slotLiteralsLease = PooledArrayLease<IntList>.RentCleared(domainCount);
            var slotLiterals = slotLiteralsLease.RawArray;
            var stamp = NextVisitStamp();
            GatherFormulaLiteralIndices(rootFormulaId, slotByResource, slotLiterals, stamp, cancellationToken);

            var compiledDomains = new CompiledDomain[domainCount];
            for (var d = 0; d < domainCount; d++)
            {
                var count = slotLiterals[d].Count;
                var span = count == 0 ? Span<int>.Empty : slotLiterals[d].Items!.AsSpan(0, count);
                compiledDomains[d] = GetOrBuildDomain(domainResourceIds[d], span);
            }

            return compiledDomains;
        }

        private void GatherFormulaLiteralIndices(
            int arenaId,
            int[] slotByResource,
            IntList[] slotLiterals,
            int stamp,
            CancellationToken cancellationToken)
        {
            if (visitStamps[arenaId] == stamp)
            {
                return;
            }

            visitStamps[arenaId] = stamp;
            cancellationToken.ThrowIfCancellationRequested();
            var node = nodes[arenaId];
            switch (node.Kind)
            {
                case NodeKind.Comparison:
                    slotLiterals[slotByResource[node.ResourceId]].Add(node.LiteralIndex);
                    break;
                case NodeKind.Not:
                    GatherFormulaLiteralIndices(node.SingleOperand, slotByResource, slotLiterals, stamp, cancellationToken);
                    break;
                case NodeKind.All:
                case NodeKind.Any:
                    for (var i = 0; i < node.OperandCount; i++)
                    {
                        GatherFormulaLiteralIndices(operandPool[node.OperandStart + i], slotByResource, slotLiterals, stamp, cancellationToken);
                    }

                    break;
            }
        }

        private CompiledDomain GetOrBuildDomain(int resourceId, Span<int> rawLiteralIndices)
        {
            var uniqueCount = DeduplicateSortedLiterals(rawLiteralIndices);

            var poolStart = domainLiteralPool.Count;
            var hash = unchecked((resourceId * 397) ^ uniqueCount);
            for (var i = 0; i < uniqueCount; i++)
            {
                var litIdx = rawLiteralIndices[i];
                domainLiteralPool.Add(litIdx);
                hash = unchecked((hash * 31) + litIdx);
            }

            var key = new DomainCacheKey(resourceId, domainLiteralPool, poolStart, uniqueCount, hash);
            if (domainCache.TryGetValue(key, out var cached))
            {
                domainLiteralPool.RemoveRange(poolStart, uniqueCount);
                return cached;
            }

            List<PredicateLiteral>? rawList = null;
            if (uniqueCount > 0)
            {
                rawList = new List<PredicateLiteral>(uniqueCount);
                for (var i = 0; i < uniqueCount; i++)
                {
                    rawList.Add(literals[rawLiteralIndices[i]]);
                }
            }

            var built = CompiledDomain.Build(resources[resourceId], rawList);
            domainCache.Add(key, built);
            return built;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int DeduplicateSortedLiterals(Span<int> rawLiteralIndices)
        {
            var count = rawLiteralIndices.Length;
            if (count <= 1)
            {
                return count;
            }

            rawLiteralIndices.Sort();
            var write = 1;
            for (var i = 1; i < count; i++)
            {
                if (rawLiteralIndices[i] != rawLiteralIndices[write - 1])
                {
                    rawLiteralIndices[write++] = rawLiteralIndices[i];
                }
            }

            return write;
        }

        private int NextVisitStamp()
        {
            if (visitStamps.Length < nodes.Count)
            {
                Array.Resize(ref visitStamps, Math.Max(nodes.Count, visitStamps.Length * 2));
            }

            if (++currentVisitStamp == int.MaxValue)
            {
                Array.Clear(visitStamps, 0, visitStamps.Length);
                currentVisitStamp = 1;
            }

            return currentVisitStamp;
        }
    }

    private static bool EvaluateCellComparison(
        int cellIndex,
        int nullCellIndex,
        PredicateComparisonOperator op,
        int targetCellIndex)
    {
        if (cellIndex == nullCellIndex || targetCellIndex == nullCellIndex)
        {
            var bothNull = cellIndex == nullCellIndex && targetCellIndex == nullCellIndex;
            return op switch
            {
                PredicateComparisonOperator.Equal => bothNull,
                PredicateComparisonOperator.NotEqual => !bothNull,
                _ => false,
            };
        }

        return op switch
        {
            PredicateComparisonOperator.Equal => cellIndex == targetCellIndex,
            PredicateComparisonOperator.NotEqual => cellIndex != targetCellIndex,
            PredicateComparisonOperator.LessThan => cellIndex < targetCellIndex,
            PredicateComparisonOperator.LessThanOrEqual => cellIndex <= targetCellIndex,
            PredicateComparisonOperator.GreaterThan => cellIndex > targetCellIndex,
            PredicateComparisonOperator.GreaterThanOrEqual => cellIndex >= targetCellIndex,
            _ => false,
        };
    }

    private enum NodeKind : byte
    {
        False,
        True,
        BooleanAtom,
        Comparison,
        Not,
        All,
        Any,
    }

    private enum CellDisplayKind : byte
    {
        Null,
        BooleanFalse,
        BooleanTrue,
        Zero,
        BelowMin,
        ExactConstant,
        BetweenConstants,
        AboveMax,
        DiscreteConstant,
        DiscreteOther,
    }

    private readonly struct ResourceSignatureKey : IEquatable<ResourceSignatureKey>
    {
        internal ResourceSignatureKey(string key, PredicateScalarKind scalarKind, bool isNullable, string? enumTypeName)
        {
            Key = key;
            ScalarKind = scalarKind;
            IsNullable = isNullable;
            EnumTypeName = enumTypeName;
        }

        internal string Key { get; }

        internal PredicateScalarKind ScalarKind { get; }

        internal bool IsNullable { get; }

        internal string? EnumTypeName { get; }

        public bool Equals(ResourceSignatureKey other) =>
            ScalarKind == other.ScalarKind
            && IsNullable == other.IsNullable
            && string.Equals(Key, other.Key, StringComparison.Ordinal)
            && string.Equals(EnumTypeName, other.EnumTypeName, StringComparison.Ordinal);

        public override bool Equals(object? obj) => obj is ResourceSignatureKey other && Equals(other);

        public override int GetHashCode() =>
            HashCode.Combine(StringComparer.Ordinal.GetHashCode(Key), ScalarKind, IsNullable, EnumTypeName is null ? 0 : StringComparer.Ordinal.GetHashCode(EnumTypeName));
    }

    private readonly struct ResourceEntry
    {
        internal ResourceEntry(
            string key,
            PredicateScalarKind scalarKind,
            bool isNullable,
            string? enumTypeName,
            string? propertyName,
            string? writableLinkName)
        {
            Key = key;
            ScalarKind = scalarKind;
            IsNullable = isNullable;
            EnumTypeName = enumTypeName;
            PropertyName = propertyName;
            WritableLinkName = writableLinkName;
        }

        internal string Key { get; }

        internal PredicateScalarKind ScalarKind { get; }

        internal bool IsNullable { get; }

        internal string? EnumTypeName { get; }

        internal string? PropertyName { get; }

        internal string? WritableLinkName { get; }
    }

    private readonly struct AtomKey : IEquatable<AtomKey>
    {
        internal AtomKey(NodeKind kind, int resourceId, PredicateComparisonOperator op, int literalIndex)
        {
            Kind = kind;
            ResourceId = resourceId;
            Op = op;
            LiteralIndex = literalIndex;
        }

        internal NodeKind Kind { get; }

        internal int ResourceId { get; }

        internal PredicateComparisonOperator Op { get; }

        internal int LiteralIndex { get; }

        public bool Equals(AtomKey other) =>
            Kind == other.Kind && ResourceId == other.ResourceId && Op == other.Op && LiteralIndex == other.LiteralIndex;

        public override bool Equals(object? obj) => obj is AtomKey other && Equals(other);

        public override int GetHashCode() => HashCode.Combine(Kind, ResourceId, Op, LiteralIndex);
    }

    private readonly struct JunctionKey : IEquatable<JunctionKey>
    {
        private readonly List<int> pool;

        internal JunctionKey(NodeKind kind, List<int> pool, int start, int count, int hash)
        {
            Kind = kind;
            this.pool = pool;
            Start = start;
            Count = count;
            Hash = hash;
        }

        internal NodeKind Kind { get; }

        internal int Start { get; }

        internal int Count { get; }

        internal int Hash { get; }

        internal bool Matches(ReadOnlySpan<int> other)
        {
            for (var i = 0; i < Count; i++)
            {
                if (pool[Start + i] != other[i])
                {
                    return false;
                }
            }

            return true;
        }

        public bool Equals(JunctionKey other)
        {
            if (Hash != other.Hash || Kind != other.Kind || Count != other.Count)
            {
                return false;
            }

            for (var i = 0; i < Count; i++)
            {
                if (pool[Start + i] != other.pool[other.Start + i])
                {
                    return false;
                }
            }

            return true;
        }

        public override bool Equals(object? obj) => obj is JunctionKey other && Equals(other);

        public override int GetHashCode() => Hash;
    }

    private readonly struct FormulaNode
    {
        internal FormulaNode(NodeKind kind)
        {
            Kind = kind;
            ResourceId = -1;
            ComparisonOp = PredicateComparisonOperator.Equal;
            LiteralIndex = -1;
            SingleOperand = -1;
            OperandStart = 0;
            OperandCount = 0;
            ResourceMask64 = 0;
            OverflowResources = null;
            SourcePredicate = null;
            Weight = 5;
        }

        private FormulaNode(
            NodeKind kind,
            int resourceId,
            PredicateComparisonOperator comparisonOp,
            int literalIndex,
            int singleOperand,
            int operandStart,
            int operandCount,
            ulong resourceMask64,
            int[]? overflowResources,
            ActionPredicate? sourcePredicate,
            long weight)
        {
            Kind = kind;
            ResourceId = resourceId;
            ComparisonOp = comparisonOp;
            LiteralIndex = literalIndex;
            SingleOperand = singleOperand;
            OperandStart = operandStart;
            OperandCount = operandCount;
            ResourceMask64 = resourceMask64;
            OverflowResources = overflowResources;
            SourcePredicate = sourcePredicate;
            Weight = weight;
        }

        internal NodeKind Kind { get; }

        internal int ResourceId { get; }

        internal PredicateComparisonOperator ComparisonOp { get; }

        internal int LiteralIndex { get; }

        internal int SingleOperand { get; }

        internal int OperandStart { get; }

        internal int OperandCount { get; }

        internal ulong ResourceMask64 { get; }

        internal int[]? OverflowResources { get; }

        internal ActionPredicate? SourcePredicate { get; }

        internal long Weight { get; }

        internal static FormulaNode CreateAtom(
            NodeKind kind,
            int resourceId,
            PredicateComparisonOperator op,
            int literalIndex,
            ActionPredicate sourcePredicate,
            long weight) => new(
                kind,
                resourceId,
                op,
                literalIndex,
                -1,
                0,
                0,
                resourceId < 64 ? 1UL << resourceId : 0UL,
                resourceId >= 64 ? [resourceId] : null,
                sourcePredicate,
                weight);

        internal static FormulaNode CreateNot(
            int operandId,
            ulong mask64,
            int[]? overflow,
            long weight) => new(
                NodeKind.Not,
                -1,
                PredicateComparisonOperator.Equal,
                -1,
                operandId,
                0,
                0,
                mask64,
                overflow,
                null,
                weight);

        internal static FormulaNode CreateJunction(
            NodeKind kind,
            int start,
            int count,
            ulong mask64,
            int[]? overflow,
            long weight) => new(
                kind,
                -1,
                PredicateComparisonOperator.Equal,
                -1,
                -1,
                start,
                count,
                mask64,
                overflow,
                null,
                weight);
    }

    private readonly struct CellDescriptor
    {
        internal CellDescriptor(CellDisplayKind kind, int constIndex)
        {
            Kind = kind;
            ConstIndex = constIndex;
        }

        internal CellDisplayKind Kind { get; }

        internal int ConstIndex { get; }
    }

    private sealed class CompiledDomain
    {
        private readonly ResourceEntry resource;
        private readonly CellDescriptor[] cells;
        private readonly int[] cellKeyWeights;
        private readonly BigInteger[]? integerConstants;
        private readonly PredicateDecimal[]? decimalConstants;
        private readonly string[]? discreteConstants;
        private readonly int[]? constCellIndex;

        private CompiledDomain(
            ResourceEntry resource,
            CellDescriptor[] cells,
            int nullCellIndex,
            int booleanTrueCellIndex,
            BigInteger[]? integerConstants = null,
            PredicateDecimal[]? decimalConstants = null,
            string[]? discreteConstants = null,
            int[]? constCellIndex = null)
        {
            this.resource = resource;
            this.cells = cells;
            NullCellIndex = nullCellIndex;
            BooleanTrueCellIndex = booleanTrueCellIndex;
            this.integerConstants = integerConstants;
            this.decimalConstants = decimalConstants;
            this.discreteConstants = discreteConstants;
            this.constCellIndex = constCellIndex;
            cellKeyWeights = BuildCellKeyWeights(resource, cells, integerConstants, decimalConstants, discreteConstants);
        }

        internal string ResourceKey => resource.Key;

        internal int CellCount => cells.Length;

        internal int NullCellIndex { get; }

        internal int BooleanTrueCellIndex { get; }

        internal int GetCellKeyWeight(int cellIndex) => cellKeyWeights[cellIndex];

        internal static CompiledDomain Build(ResourceEntry resource, List<PredicateLiteral>? rawLiterals)
        {
            var nullOffset = resource.IsNullable ? 1 : 0;
            var nullCellIndex = resource.IsNullable ? 0 : -1;

            switch (resource.ScalarKind)
            {
                case PredicateScalarKind.Boolean:
                {
                    var arr = new CellDescriptor[nullOffset + 2];
                    if (resource.IsNullable)
                    {
                        arr[0] = new CellDescriptor(CellDisplayKind.Null, -1);
                    }

                    arr[nullOffset] = new CellDescriptor(CellDisplayKind.BooleanFalse, -1);
                    arr[nullOffset + 1] = new CellDescriptor(CellDisplayKind.BooleanTrue, -1);
                    return new CompiledDomain(resource, arr, nullCellIndex, nullOffset + 1);
                }

                case PredicateScalarKind.Integer:
                    return BuildIntegerDomain(resource, rawLiterals, nullOffset, nullCellIndex);
                case PredicateScalarKind.Decimal:
                    return BuildDecimalDomain(resource, rawLiterals, nullOffset, nullCellIndex);
                case PredicateScalarKind.String:
                case PredicateScalarKind.Enum:
                case PredicateScalarKind.Symbol:
                    return BuildDiscreteDomain(resource, rawLiterals, nullOffset, nullCellIndex);
                default:
                    throw new InvalidOperationException($"Unknown scalar kind '{resource.ScalarKind}'.");
            }
        }

        internal int GetLiteralCellIndex(PredicateLiteral literal)
        {
            if (literal.Kind == PredicateLiteralKind.Null)
            {
                return NullCellIndex;
            }

            switch (resource.ScalarKind)
            {
                case PredicateScalarKind.Boolean:
                    return literal.BooleanValue ? BooleanTrueCellIndex : BooleanTrueCellIndex - 1;
                case PredicateScalarKind.Integer:
                {
                    var idx = Array.BinarySearch(integerConstants!, literal.IntegerValue);
                    return constCellIndex![idx];
                }

                case PredicateScalarKind.Decimal:
                {
                    var idx = Array.BinarySearch(decimalConstants!, literal.DecimalValue);
                    return constCellIndex![idx];
                }

                default:
                {
                    var idx = Array.BinarySearch(discreteConstants!, literal.CanonicalValue, StringComparer.Ordinal);
                    return (resource.IsNullable ? 1 : 0) + idx;
                }
            }
        }

        internal string FormatCellDisplay(int cellIndex)
        {
            var desc = cells[cellIndex];
            return desc.Kind switch
            {
                CellDisplayKind.Null => "null",
                CellDisplayKind.BooleanFalse => "false",
                CellDisplayKind.BooleanTrue => "true",
                CellDisplayKind.Zero => "0",
                CellDisplayKind.BelowMin => resource.ScalarKind == PredicateScalarKind.Integer
                    ? "<" + integerConstants![0].ToString(CultureInfo.InvariantCulture)
                    : "<" + decimalConstants![0].ToString(),
                CellDisplayKind.ExactConstant => resource.ScalarKind == PredicateScalarKind.Integer
                    ? integerConstants![desc.ConstIndex].ToString(CultureInfo.InvariantCulture)
                    : decimalConstants![desc.ConstIndex].ToString(),
                CellDisplayKind.BetweenConstants => resource.ScalarKind == PredicateScalarKind.Integer
                    ? "(" + integerConstants![desc.ConstIndex].ToString(CultureInfo.InvariantCulture)
                        + ", " + integerConstants![desc.ConstIndex + 1].ToString(CultureInfo.InvariantCulture) + ")"
                    : "(" + decimalConstants![desc.ConstIndex] + ", " + decimalConstants![desc.ConstIndex + 1] + ")",
                CellDisplayKind.AboveMax => resource.ScalarKind == PredicateScalarKind.Integer
                    ? ">" + integerConstants![^1].ToString(CultureInfo.InvariantCulture)
                    : ">" + decimalConstants![^1].ToString(),
                CellDisplayKind.DiscreteConstant => FormatDiscreteConstantDisplay(discreteConstants![desc.ConstIndex]),
                CellDisplayKind.DiscreteOther => FormatDiscreteOtherDisplay(),
                _ => string.Empty,
            };
        }

        private string FormatDiscreteConstantDisplay(string constant) =>
            resource.ScalarKind switch
            {
                PredicateScalarKind.String => PredicateLiteral.Quote(constant),
                PredicateScalarKind.Symbol => $"symbol({PredicateLiteral.Quote(constant)})",
                PredicateScalarKind.Enum => $"{resource.EnumTypeName}.{constant}",
                _ => constant,
            };

        private string FormatDiscreteOtherDisplay() =>
            resource.ScalarKind switch
            {
                PredicateScalarKind.String => "<other-string>",
                PredicateScalarKind.Enum => "<other-enum>",
                PredicateScalarKind.Symbol => "<other-symbol>",
                _ => "<other>",
            };

        private static int CountLiteralsOfKind(List<PredicateLiteral>? rawLiterals, PredicateLiteralKind kind)
        {
            if (rawLiterals is null)
            {
                return 0;
            }

            var count = 0;
            for (var i = 0; i < rawLiterals.Count; i++)
            {
                if (rawLiterals[i].Kind == kind)
                {
                    count++;
                }
            }

            return count;
        }

        private static int CountNonNullLiterals(List<PredicateLiteral>? rawLiterals)
        {
            if (rawLiterals is null)
            {
                return 0;
            }

            var count = 0;
            for (var i = 0; i < rawLiterals.Count; i++)
            {
                if (rawLiterals[i].Kind != PredicateLiteralKind.Null)
                {
                    count++;
                }
            }

            return count;
        }

        private static CompiledDomain BuildIntegerDomain(
            ResourceEntry resource,
            List<PredicateLiteral>? rawLiterals,
            int nullOffset,
            int nullCellIndex)
        {
            var rawCount = CountLiteralsOfKind(rawLiterals, PredicateLiteralKind.Integer);
            if (rawCount == 0)
            {
                var emptyCells = new CellDescriptor[nullOffset + 1];
                if (resource.IsNullable)
                {
                    emptyCells[0] = new CellDescriptor(CellDisplayKind.Null, -1);
                }

                emptyCells[nullOffset] = new CellDescriptor(CellDisplayKind.Zero, -1);
                return new CompiledDomain(resource, emptyCells, nullCellIndex, -1, [], null, null, []);
            }

            var values = new BigInteger[rawCount];
            var vPos = 0;
            for (var i = 0; i < rawLiterals!.Count; i++)
            {
                if (rawLiterals[i].Kind == PredicateLiteralKind.Integer)
                {
                    values[vPos++] = rawLiterals[i].IntegerValue;
                }
            }

            Array.Sort(values);
            var uniqueCount = 1;
            for (var i = 1; i < values.Length; i++)
            {
                if (values[i] != values[uniqueCount - 1])
                {
                    values[uniqueCount++] = values[i];
                }
            }

            if (uniqueCount < values.Length)
            {
                Array.Resize(ref values, uniqueCount);
            }

            var midpoints = 0;
            for (var i = 0; i + 1 < uniqueCount; i++)
            {
                if (values[i + 1] - values[i] > BigInteger.One)
                {
                    midpoints++;
                }
            }

            var cells = new CellDescriptor[nullOffset + uniqueCount + midpoints + 2];
            var constMap = new int[uniqueCount];
            var cPos = 0;
            if (resource.IsNullable)
            {
                cells[cPos++] = new CellDescriptor(CellDisplayKind.Null, -1);
            }

            cells[cPos++] = new CellDescriptor(CellDisplayKind.BelowMin, 0);
            for (var i = 0; i < uniqueCount; i++)
            {
                constMap[i] = cPos;
                cells[cPos++] = new CellDescriptor(CellDisplayKind.ExactConstant, i);
                if (i + 1 < uniqueCount && values[i + 1] - values[i] > BigInteger.One)
                {
                    cells[cPos++] = new CellDescriptor(CellDisplayKind.BetweenConstants, i);
                }
            }

            cells[cPos] = new CellDescriptor(CellDisplayKind.AboveMax, uniqueCount - 1);
            return new CompiledDomain(resource, cells, nullCellIndex, -1, integerConstants: values, constCellIndex: constMap);
        }

        private static CompiledDomain BuildDecimalDomain(
            ResourceEntry resource,
            List<PredicateLiteral>? rawLiterals,
            int nullOffset,
            int nullCellIndex)
        {
            var rawCount = CountLiteralsOfKind(rawLiterals, PredicateLiteralKind.Decimal);
            if (rawCount == 0)
            {
                var emptyCells = new CellDescriptor[nullOffset + 1];
                if (resource.IsNullable)
                {
                    emptyCells[0] = new CellDescriptor(CellDisplayKind.Null, -1);
                }

                emptyCells[nullOffset] = new CellDescriptor(CellDisplayKind.Zero, -1);
                return new CompiledDomain(resource, emptyCells, nullCellIndex, -1, null, [], null, []);
            }

            var values = new PredicateDecimal[rawCount];
            var vPos = 0;
            for (var i = 0; i < rawLiterals!.Count; i++)
            {
                if (rawLiterals[i].Kind == PredicateLiteralKind.Decimal)
                {
                    values[vPos++] = rawLiterals[i].DecimalValue;
                }
            }

            Array.Sort(values);
            var uniqueCount = 1;
            for (var i = 1; i < values.Length; i++)
            {
                if (values[i] != values[uniqueCount - 1])
                {
                    values[uniqueCount++] = values[i];
                }
            }

            if (uniqueCount < values.Length)
            {
                Array.Resize(ref values, uniqueCount);
            }

            var midpoints = uniqueCount - 1;
            var cells = new CellDescriptor[nullOffset + uniqueCount + midpoints + 2];
            var constMap = new int[uniqueCount];
            var cPos = 0;
            if (resource.IsNullable)
            {
                cells[cPos++] = new CellDescriptor(CellDisplayKind.Null, -1);
            }

            cells[cPos++] = new CellDescriptor(CellDisplayKind.BelowMin, 0);
            for (var i = 0; i < uniqueCount; i++)
            {
                constMap[i] = cPos;
                cells[cPos++] = new CellDescriptor(CellDisplayKind.ExactConstant, i);
                if (i + 1 < uniqueCount)
                {
                    cells[cPos++] = new CellDescriptor(CellDisplayKind.BetweenConstants, i);
                }
            }

            cells[cPos] = new CellDescriptor(CellDisplayKind.AboveMax, uniqueCount - 1);
            return new CompiledDomain(resource, cells, nullCellIndex, -1, decimalConstants: values, constCellIndex: constMap);
        }

        private static CompiledDomain BuildDiscreteDomain(
            ResourceEntry resource,
            List<PredicateLiteral>? rawLiterals,
            int nullOffset,
            int nullCellIndex)
        {
            var rawCount = CountNonNullLiterals(rawLiterals);
            var values = rawCount == 0
                ? []
                : ExtractUniqueDiscreteValues(rawLiterals!, rawCount);

            var cells = new CellDescriptor[nullOffset + values.Length + 1];
            var cPos = 0;
            if (resource.IsNullable)
            {
                cells[cPos++] = new CellDescriptor(CellDisplayKind.Null, -1);
            }

            for (var i = 0; i < values.Length; i++)
            {
                cells[cPos++] = new CellDescriptor(CellDisplayKind.DiscreteConstant, i);
            }

            cells[cPos] = new CellDescriptor(CellDisplayKind.DiscreteOther, -1);
            return new CompiledDomain(resource, cells, nullCellIndex, -1, discreteConstants: values);
        }

        private static string[] ExtractUniqueDiscreteValues(List<PredicateLiteral> rawLiterals, int rawCount)
        {
            var values = new string[rawCount];
            var vPos = 0;
            for (var i = 0; i < rawLiterals.Count; i++)
            {
                if (rawLiterals[i].Kind != PredicateLiteralKind.Null)
                {
                    values[vPos++] = rawLiterals[i].CanonicalValue;
                }
            }

            Array.Sort(values, StringComparer.Ordinal);
            var uniqueCount = 1;
            for (var i = 1; i < values.Length; i++)
            {
                if (!string.Equals(values[i], values[uniqueCount - 1], StringComparison.Ordinal))
                {
                    values[uniqueCount++] = values[i];
                }
            }

            if (uniqueCount < values.Length)
            {
                Array.Resize(ref values, uniqueCount);
            }

            return values;
        }

        private static int[] BuildCellKeyWeights(
            ResourceEntry resource,
            CellDescriptor[] cells,
            BigInteger[]? integerConstants,
            PredicateDecimal[]? decimalConstants,
            string[]? discreteConstants)
        {
            var weights = new int[cells.Length];
            var enumTypeLen = resource.EnumTypeName?.Length ?? 0;
            for (var i = 0; i < cells.Length; i++)
            {
                var desc = cells[i];
                weights[i] = desc.Kind switch
                {
                    CellDisplayKind.DiscreteConstant => 10 + enumTypeLen + discreteConstants![desc.ConstIndex].Length,
                    CellDisplayKind.DiscreteOther => 24 + enumTypeLen + (discreteConstants is { Length: > 0 } ? discreteConstants[^1].Length : 0),
                    CellDisplayKind.BelowMin => resource.ScalarKind == PredicateScalarKind.Integer
                        ? 12 + EstimateDigits(integerConstants![0])
                        : 14 + EstimateDigits(decimalConstants![0].UnscaledValue) + decimalConstants[0].Scale,
                    CellDisplayKind.ExactConstant => resource.ScalarKind == PredicateScalarKind.Integer
                        ? 12 + EstimateDigits(integerConstants![desc.ConstIndex])
                        : 14 + EstimateDigits(decimalConstants![desc.ConstIndex].UnscaledValue) + decimalConstants[desc.ConstIndex].Scale,
                    CellDisplayKind.BetweenConstants => resource.ScalarKind == PredicateScalarKind.Integer
                        ? 14 + EstimateDigits(integerConstants![desc.ConstIndex + 1])
                        : 16 + EstimateDigits(decimalConstants![desc.ConstIndex + 1].UnscaledValue) + decimalConstants[desc.ConstIndex + 1].Scale,
                    CellDisplayKind.AboveMax => resource.ScalarKind == PredicateScalarKind.Integer
                        ? 12 + EstimateDigits(integerConstants![^1])
                        : 14 + EstimateDigits(decimalConstants![^1].UnscaledValue) + decimalConstants[^1].Scale,
                    _ => 14,
                };
            }

            return weights;
        }

        private static int EstimateDigits(BigInteger value)
        {
            var bits = BigInteger.Abs(value).GetBitLength();
            return 1 + (int)(bits / 3);
        }
    }

    private struct SolverBudget
    {
        private long remaining;

        internal SolverBudget(long limit)
        {
            remaining = limit;
        }

        internal bool TryCharge(long cost)
        {
            if (cost > remaining)
            {
                remaining = 0;
                return false;
            }

            remaining -= cost;
            return true;
        }

        internal void Charge(long cost)
        {
            if (!TryCharge(cost))
            {
                throw new SolverBudgetExceededException();
            }
        }
    }

    private sealed class ResourceKeyOrderComparer(List<ResourceEntry> resources) : IComparer<int>
    {
        public int Compare(int x, int y) => string.CompareOrdinal(resources[x].Key, resources[y].Key);
    }

    private sealed class SolverBudgetExceededException : Exception
    {
    }
}
