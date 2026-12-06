using System.Buffers;
using System.Collections.Immutable;
using System.Globalization;
using System.Numerics;

using Strategos.Ontology.ActionLogic;

namespace Strategos.Ontology.Descriptors;

internal static class ActionCalculusProofKernel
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

    internal readonly struct KernelActionProof
    {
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
            ImmutableArray<KeyValuePair<string, string>> witness = default)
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
        }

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
    }

    internal readonly struct KernelDecision
    {
        internal KernelDecision(
            LogicDecisionKind kind,
            ImmutableArray<KeyValuePair<string, string>> witness = default,
            string? reason = null)
        {
            Kind = kind;
            Witness = witness.IsDefault ? ImmutableArray<KeyValuePair<string, string>>.Empty : witness;
            Reason = reason;
        }

        internal LogicDecisionKind Kind { get; }

        internal ImmutableArray<KeyValuePair<string, string>> Witness { get; }

        internal string? Reason { get; }
    }

    internal sealed class ProofSession
    {
        private readonly List<ResourceEntry> resources = new(8);
        private readonly Dictionary<ResourceSignatureKey, int> resourceIndexBySignature = new();
        private readonly Dictionary<string, int> firstResourceByKey = new(StringComparer.Ordinal);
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
        private bool hasAnyMetadataConflict;

        internal ProofSession()
        {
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
                    fallback.Witness);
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
                effectiveGuaranteeId);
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

            if (!minimizeWitness && nodes[formulaId].Weight <= (MaxSearchCost >> 2))
            {
                var rootKind = nodes[formulaId].Kind;
                if (rootKind is NodeKind.Comparison or NodeKind.BooleanAtom
                    || (rootKind == NodeKind.Not && nodes[nodes[formulaId].SingleOperand].Kind is NodeKind.Comparison or NodeKind.BooleanAtom))
                {
                    return new KernelDecision(LogicDecisionKind.Satisfiable);
                }
            }

            var compiled = CompileFormula(formulaId, cancellationToken);
            var budget = new SolverBudget(MaxSearchCost);
            var assignment = new int[compiled.Domains.Length];
            assignment.AsSpan().Fill(-1);
            int[]? witnessCells = null;

            try
            {
                if (!SearchSatisfying(compiled, assignment, 0, ref budget, cancellationToken, ref witnessCells))
                {
                    return new KernelDecision(LogicDecisionKind.Unsatisfiable);
                }
            }
            catch (SolverBudgetExceededException)
            {
                return new KernelDecision(LogicDecisionKind.Invalid, reason: SearchBudgetExceededReason);
            }

            if (minimizeWitness)
            {
                MinimizeWitness(compiled, witnessCells!, ref budget, cancellationToken);
            }

            var witnessBuilder = ImmutableArray.CreateBuilder<KeyValuePair<string, string>>(compiled.Domains.Length);
            for (var d = 0; d < compiled.Domains.Length; d++)
            {
                var cellIndex = witnessCells![d];
                if (cellIndex >= 0)
                {
                    var domain = compiled.Domains[d];
                    witnessBuilder.Add(new KeyValuePair<string, string>(
                        domain.ResourceKey,
                        domain.FormatCellDisplay(cellIndex)));
                }
            }

            return new KernelDecision(LogicDecisionKind.Satisfiable, witnessBuilder.ToImmutable());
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
                if (preconditions[i] is null)
                {
                    failureReason = "The precondition collection contains a null entry.";
                    return false;
                }
            }

            var ensures = action.Ensures;
            for (var i = 0; i < ensures.Count; i++)
            {
                if (ensures[i] is null)
                {
                    failureReason = "The guarantee collection contains a null entry.";
                    return false;
                }
            }

            var postconditions = action.Postconditions;
            for (var i = 0; i < postconditions.Count; i++)
            {
                if (postconditions[i] is null)
                {
                    failureReason = "The postcondition collection contains a null entry.";
                    return false;
                }
            }

            var touched = action.TouchedResources;
            for (var i = 0; i < touched.Count; i++)
            {
                if (touched[i] is null)
                {
                    failureReason = "The action frame contains a null resource.";
                    return false;
                }
            }

            for (var i = 0; i < preconditions.Count; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var strength = preconditions[i].Strength;
                if (!Enum.IsDefined(strength))
                {
                    failureReason = $"Precondition '{preconditions[i].Expression}' has unknown constraint strength "
                        + $"'{(int)strength}'.";
                    return false;
                }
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

            for (var i = 0; i < touched.Count; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var resource = touched[i];
                if (!Enum.IsDefined(resource.Kind))
                {
                    failureReason = $"The action frame contains unknown resource kind '{(int)resource.Kind}'.";
                    return false;
                }

                if (string.IsNullOrWhiteSpace(resource.Name))
                {
                    failureReason = $"The declared {resource.Kind} resource name is empty.";
                    return false;
                }
            }

            if (postconditions.Count > 0)
            {
                HashSet<ActionResource>? largeFrame = touched.Count > 8 ? new HashSet<ActionResource>(touched) : null;
                for (var i = 0; i < postconditions.Count; i++)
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
                    if (!inFrame)
                    {
                        failureReason = $"Postcondition mutates '{mutated.Kind}:{mutated.Name}' outside the declared frame.";
                        return false;
                    }
                }
            }

            failureReason = null;
            return true;
        }

        private static bool ContainsResourceLinear(IReadOnlyList<ActionResource> resources, ActionResource target)
        {
            for (var i = 0; i < resources.Count; i++)
            {
                if (resources[i].Equals(target))
                {
                    return true;
                }
            }

            return false;
        }

        private static bool SearchSatisfying(
            CompiledFormula compiled,
            int[] assignment,
            int domainIndex,
            ref SolverBudget budget,
            CancellationToken cancellationToken,
            ref int[]? witnessCells)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var partial = compiled.Evaluate(assignment, ref budget, cancellationToken);
            if (partial == LogicTruthValue.False)
            {
                return false;
            }

            if (partial == LogicTruthValue.True)
            {
                witnessCells = (int[])assignment.Clone();
                return true;
            }

            while (domainIndex < compiled.Domains.Length && assignment[domainIndex] >= 0)
            {
                domainIndex++;
            }

            if (domainIndex == compiled.Domains.Length)
            {
                return false;
            }

            var useMemo = compiled.Domains.Length > 1 && domainIndex > 0;
            if (useMemo)
            {
                var hit = compiled.HasUnsatPrefix(assignment, domainIndex, out var keyCost);
                budget.Charge(keyCost + SearchKeyOverhead);
                if (hit)
                {
                    return false;
                }
            }

            var cellCount = compiled.Domains[domainIndex].CellCount;
            for (var cell = 0; cell < cellCount; cell++)
            {
                assignment[domainIndex] = cell;
                if (SearchSatisfying(compiled, assignment, domainIndex + 1, ref budget, cancellationToken, ref witnessCells))
                {
                    assignment[domainIndex] = -1;
                    return true;
                }

                assignment[domainIndex] = -1;
            }

            if (useMemo)
            {
                compiled.AddUnsatPrefix(assignment, domainIndex);
            }

            return false;
        }

        private static bool SearchFalsifyingCompletion(
            CompiledFormula compiled,
            int[] assignment,
            int domainIndex,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var partial = compiled.Evaluate(assignment, ref budget, cancellationToken);
            if (partial == LogicTruthValue.True)
            {
                return false;
            }

            if (partial == LogicTruthValue.False)
            {
                return true;
            }

            while (domainIndex < compiled.Domains.Length && assignment[domainIndex] >= 0)
            {
                domainIndex++;
            }

            if (domainIndex == compiled.Domains.Length)
            {
                return false;
            }

            budget.Charge(SearchKeyOverhead + (domainIndex * 4));
            var cellCount = compiled.Domains[domainIndex].CellCount;
            for (var cell = 0; cell < cellCount; cell++)
            {
                assignment[domainIndex] = cell;
                if (SearchFalsifyingCompletion(compiled, assignment, domainIndex + 1, ref budget, cancellationToken))
                {
                    assignment[domainIndex] = -1;
                    return true;
                }

                assignment[domainIndex] = -1;
            }

            return false;
        }

        private static void MinimizeWitness(
            CompiledFormula compiled,
            int[] witnessCells,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            for (var d = compiled.Domains.Length - 1; d >= 0; d--)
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
                    var kleene = compiled.Evaluate(witnessCells, ref budget, cancellationToken);
                    removable = kleene == LogicTruthValue.True
                        || (kleene == LogicTruthValue.Unknown
                            && !SearchFalsifyingCompletion(compiled, witnessCells, 0, ref budget, cancellationToken));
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
            var ids = ArrayPool<int>.Shared.Rent(multipleHard!.Count);
            try
            {
                for (var i = 0; i < multipleHard.Count; i++)
                {
                    ids[i] = ImportPredicate(multipleHard[i], cancellationToken);
                }

                return MakeJunctionFromSpan(NodeKind.All, ids.AsSpan(0, multipleHard.Count));
            }
            finally
            {
                ArrayPool<int>.Shared.Return(ids);
            }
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
                if (postconditions[i].Kind == PostconditionKind.CreatesLink)
                {
                    if (string.IsNullOrWhiteSpace(postconditions[i].LinkName))
                    {
                        declaredGuaranteeId = TrueId;
                        failureReason = "A CreatesLink postcondition must name the created link.";
                        return false;
                    }

                    createdLinkCount++;
                }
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

            var ids = ArrayPool<int>.Shared.Rent(totalTerms);
            try
            {
                var pos = 0;
                for (var i = 0; i < ensures.Count; i++)
                {
                    ids[pos++] = ImportPredicate(ensures[i].Predicate, cancellationToken);
                }

                for (var i = 0; i < postconditions.Count; i++)
                {
                    if (postconditions[i].Kind == PostconditionKind.CreatesLink)
                    {
                        var linkPred = ActionPredicate.LinkExists(postconditions[i].LinkName!);
                        ids[pos++] = InternLinkAtom((LinkExistsPredicate)linkPred);
                    }
                }

                declaredGuaranteeId = MakeJunctionFromSpan(NodeKind.All, ids.AsSpan(0, pos));
                return true;
            }
            finally
            {
                ArrayPool<int>.Shared.Return(ids);
            }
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

            var ids = ArrayPool<int>.Shared.Rent(operands.Length);
            try
            {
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

                return MakeJunctionFromSpan(isAll ? NodeKind.All : NodeKind.Any, ids.AsSpan(0, operands.Length));
            }
            finally
            {
                ArrayPool<int>.Shared.Return(ids);
            }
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

            var rented = ArrayPool<int>.Shared.Rent(flatCapacity);
            try
            {
                var count = 0;
                for (var i = 0; i < rawOperands.Length; i++)
                {
                    var id = rawOperands[i];
                    if (id == identity)
                    {
                        continue;
                    }

                    var child = nodes[id];
                    if (child.Kind == kind)
                    {
                        for (var j = 0; j < child.OperandCount; j++)
                        {
                            rented[count++] = operandPool[child.OperandStart + j];
                        }
                    }
                    else
                    {
                        rented[count++] = id;
                    }
                }

                var span = rented.AsSpan(0, count);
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
                    var childId = span[i];
                    var child = nodes[childId];
                    mask64 |= child.ResourceMask64;
                    weight += child.Weight + 4L;
                    if (child.OverflowResources is not null)
                    {
                        overflowSet ??= new HashSet<int>();
                        foreach (var r in child.OverflowResources)
                        {
                            overflowSet.Add(r);
                        }
                    }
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
            finally
            {
                ArrayPool<int>.Shared.Return(rented);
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
            if (overflow is not null)
            {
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

            for (var r = 0; r < resources.Count; r++)
            {
                var entry = resources[r];
                var isWritten = false;
                for (var t = 0; t < touchedResources.Count; t++)
                {
                    var touched = touchedResources[t];
                    if (touched.Kind == ActionResourceKind.Property
                        && entry.PropertyName is not null
                        && string.Equals(entry.PropertyName, touched.Name, StringComparison.Ordinal))
                    {
                        isWritten = true;
                        break;
                    }

                    if (touched.Kind == ActionResourceKind.Link
                        && entry.WritableLinkName is not null
                        && string.Equals(entry.WritableLinkName, touched.Name, StringComparison.Ordinal))
                    {
                        isWritten = true;
                        break;
                    }
                }

                if (!isWritten)
                {
                    continue;
                }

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

            if (node.OverflowResources is not null)
            {
                if (writtenOverflow is null)
                {
                    return false;
                }

                for (var i = 0; i < node.OverflowResources.Length; i++)
                {
                    if (!writtenOverflow.Contains(node.OverflowResources[i]))
                    {
                        return false;
                    }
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

            if (node.OverflowResources is not null && writtenOverflow is not null)
            {
                for (var i = 0; i < node.OverflowResources.Length; i++)
                {
                    if (writtenOverflow.Contains(node.OverflowResources[i]))
                    {
                        return false;
                    }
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
                dependentBuffer.Clear();
                for (var i = 0; i < indexes.Count; i++)
                {
                    var idx = indexes[i];
                    var c = conjuncts[idx];
                    if (c >= 0)
                    {
                        dependentBuffer.Add(c);
                        conjuncts[idx] = -1;
                    }
                }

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
                altBuffer.Clear();
                var hitTrue = false;
                for (var cellIndex = 0; cellIndex < domain.CellCount; cellIndex++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var altId = SubstituteSingleResource(scopeId, resourceId, domain, cellIndex, ref budget, cancellationToken);
                    if (altId < 0)
                    {
                        projectedId = formulaId;
                        failureReason = ProjectionBudgetExceededReason;
                        return false;
                    }

                    if (altId == TrueId)
                    {
                        hitTrue = true;
                        break;
                    }

                    if (altId != FalseId)
                    {
                        altBuffer.Add(altId);
                    }
                }

                int projectedScopeId;
                if (hitTrue)
                {
                    projectedScopeId = TrueId;
                }
                else if (altBuffer.Count == 0)
                {
                    projectedScopeId = FalseId;
                }
                else
                {
                    projectedScopeId = SimplifyLocally(
                        MakeJunctionFromList(NodeKind.Any, altBuffer),
                        ref budget,
                        cancellationToken);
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

        private int MakeJunctionFromList(NodeKind kind, List<int> items)
        {
            var rented = ArrayPool<int>.Shared.Rent(items.Count);
            try
            {
                for (var i = 0; i < items.Count; i++)
                {
                    rented[i] = items[i];
                }

                return MakeJunctionFromSpan(kind, rented.AsSpan(0, items.Count));
            }
            finally
            {
                ArrayPool<int>.Shared.Return(rented);
            }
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

            var compiled = CompileFormula(formulaId, cancellationToken);
            long totalAssignments = 1;
            for (var d = 0; d < compiled.Domains.Length; d++)
            {
                totalAssignments *= compiled.Domains[d].CellCount;
                if (totalAssignments > MaxLocalSimplificationAssignments)
                {
                    return formulaId;
                }
            }

            if (!budget.TryCharge(totalAssignments * compiled.Domains.Length * nodes[formulaId].Weight))
            {
                return formulaId;
            }

            var cellIndexes = new int[compiled.Domains.Length];
            var sawTrue = false;
            var sawFalse = false;
            var evalBudget = new SolverBudget(long.MaxValue);
            for (var a = 0L; a < totalAssignments; a++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var truth = compiled.Evaluate(cellIndexes, ref evalBudget, cancellationToken);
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

                for (var i = compiled.Domains.Length - 1; i >= 0; i--)
                {
                    if (++cellIndexes[i] < compiled.Domains[i].CellCount)
                    {
                        break;
                    }

                    cellIndexes[i] = 0;
                }
            }

            return sawTrue ? TrueId : FalseId;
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
                {
                    var isAll = node.Kind == NodeKind.All;
                    var count = node.OperandCount;
                    var start = node.OperandStart;
                    var buffer = ArrayPool<int>.Shared.Rent(count);
                    try
                    {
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

                        return MakeJunctionFromSpan(node.Kind, buffer.AsSpan(0, count));
                    }
                    finally
                    {
                        ArrayPool<int>.Shared.Return(buffer);
                    }
                }

                default:
                    return formulaId;
            }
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
            while (active64 != 0)
            {
                var bit = BitOperations.TrailingZeroCount(active64);
                active64 &= active64 - 1;
                if (!conjunctsByResource.TryGetValue(bit, out var list))
                {
                    list = new List<int>(2);
                    conjunctsByResource.Add(bit, list);
                }

                list.Add(index);
            }

            if (node.OverflowResources is not null && pendingOverflow is not null)
            {
                for (var i = 0; i < node.OverflowResources.Length; i++)
                {
                    var r = node.OverflowResources[i];
                    if (!pendingOverflow.Contains(r))
                    {
                        continue;
                    }

                    if (!conjunctsByResource.TryGetValue(r, out var list))
                    {
                        list = new List<int>(2);
                        conjunctsByResource.Add(r, list);
                    }

                    list.Add(index);
                }
            }
        }

        private int[] CollectReferencedWrittenResources(
            int formulaId,
            ulong writtenMask64,
            HashSet<int>? writtenOverflow)
        {
            var node = nodes[formulaId];
            var active64 = node.ResourceMask64 & writtenMask64;
            var count = BitOperations.PopCount(active64);
            if (node.OverflowResources is not null && writtenOverflow is not null)
            {
                for (var i = 0; i < node.OverflowResources.Length; i++)
                {
                    if (writtenOverflow.Contains(node.OverflowResources[i]))
                    {
                        count++;
                    }
                }
            }

            if (count == 0)
            {
                return [];
            }

            var result = new int[count];
            var pos = 0;
            while (active64 != 0)
            {
                var bit = BitOperations.TrailingZeroCount(active64);
                active64 &= active64 - 1;
                result[pos++] = bit;
            }

            if (node.OverflowResources is not null && writtenOverflow is not null)
            {
                for (var i = 0; i < node.OverflowResources.Length; i++)
                {
                    var r = node.OverflowResources[i];
                    if (writtenOverflow.Contains(r))
                    {
                        result[pos++] = r;
                    }
                }
            }

            Array.Sort(result, (a, b) => string.CompareOrdinal(resources[a].Key, resources[b].Key));
            return result;
        }

        private CompiledDomain BuildSingleDomain(int formulaId, int resourceId, CancellationToken cancellationToken)
        {
            var literalSet = new List<PredicateLiteral>(8);
            var visited = new HashSet<int>();
            CollectLiteralsForResource(formulaId, resourceId, literalSet, visited, cancellationToken);
            return CompiledDomain.Build(resources[resourceId], literalSet);
        }

        private void CollectLiteralsForResource(
            int formulaId,
            int resourceId,
            List<PredicateLiteral> destination,
            HashSet<int> visited,
            CancellationToken cancellationToken)
        {
            if (!DependsOnResource(formulaId, resourceId) || !visited.Add(formulaId))
            {
                return;
            }

            cancellationToken.ThrowIfCancellationRequested();
            var node = nodes[formulaId];
            switch (node.Kind)
            {
                case NodeKind.Comparison when node.ResourceId == resourceId:
                    destination.Add(literals[node.LiteralIndex]);
                    break;
                case NodeKind.Not:
                    CollectLiteralsForResource(node.SingleOperand, resourceId, destination, visited, cancellationToken);
                    break;
                case NodeKind.All:
                case NodeKind.Any:
                    for (var i = 0; i < node.OperandCount; i++)
                    {
                        CollectLiteralsForResource(operandPool[node.OperandStart + i], resourceId, destination, visited, cancellationToken);
                    }

                    break;
            }
        }

        private CompiledFormula CompileFormula(int rootFormulaId, CancellationToken cancellationToken)
        {
            var rootNode = nodes[rootFormulaId];
            var active64 = rootNode.ResourceMask64;
            var domainCount = BitOperations.PopCount(active64) + (rootNode.OverflowResources?.Length ?? 0);
            var domainResourceIds = domainCount == 0 ? [] : new int[domainCount];
            var pos = 0;
            while (active64 != 0)
            {
                var bit = BitOperations.TrailingZeroCount(active64);
                active64 &= active64 - 1;
                domainResourceIds[pos++] = bit;
            }

            if (rootNode.OverflowResources is not null)
            {
                for (var i = 0; i < rootNode.OverflowResources.Length; i++)
                {
                    domainResourceIds[pos++] = rootNode.OverflowResources[i];
                }
            }

            if (domainCount > 1)
            {
                Array.Sort(domainResourceIds, (a, b) => string.CompareOrdinal(resources[a].Key, resources[b].Key));
            }

            var resourceToSlot = new int[resources.Count];
            resourceToSlot.AsSpan().Fill(-1);
            var literalLists = new List<PredicateLiteral>?[domainCount];
            for (var d = 0; d < domainCount; d++)
            {
                resourceToSlot[domainResourceIds[d]] = d;
            }

            var arenaToCompiled = new Dictionary<int, int>(32);
            var compiledNodes = new List<CompiledNode>(32);
            var compiledOperands = new List<int>(64);
            var compiledDeps = new List<int>(32);

            int GatherAndCompile(int arenaId)
            {
                if (arenaToCompiled.TryGetValue(arenaId, out var existing))
                {
                    return existing;
                }

                cancellationToken.ThrowIfCancellationRequested();
                var arenaNode = nodes[arenaId];
                int compiledId;
                switch (arenaNode.Kind)
                {
                    case NodeKind.False:
                        compiledId = compiledNodes.Count;
                        compiledNodes.Add(CompiledNode.CreateConstant(isTrue: false));
                        break;
                    case NodeKind.True:
                        compiledId = compiledNodes.Count;
                        compiledNodes.Add(CompiledNode.CreateConstant(isTrue: true));
                        break;
                    case NodeKind.BooleanAtom:
                    {
                        var slot = resourceToSlot[arenaNode.ResourceId];
                        compiledId = compiledNodes.Count;
                        compiledNodes.Add(CompiledNode.CreateAtom(NodeKind.BooleanAtom, slot, PredicateComparisonOperator.Equal, -1));
                        break;
                    }

                    case NodeKind.Comparison:
                    {
                        var slot = resourceToSlot[arenaNode.ResourceId];
                        (literalLists[slot] ??= new List<PredicateLiteral>(8)).Add(literals[arenaNode.LiteralIndex]);
                        compiledId = compiledNodes.Count;
                        compiledNodes.Add(CompiledNode.CreateAtom(NodeKind.Comparison, slot, arenaNode.ComparisonOp, arenaNode.LiteralIndex));
                        break;
                    }

                    case NodeKind.Not:
                    {
                        var childCompiled = GatherAndCompile(arenaNode.SingleOperand);
                        var childNode = compiledNodes[childCompiled];
                        compiledId = compiledNodes.Count;
                        compiledNodes.Add(CompiledNode.CreateNot(childCompiled, childNode.DepStart, childNode.DepCount));
                        break;
                    }

                    case NodeKind.All:
                    case NodeKind.Any:
                    {
                        var count = arenaNode.OperandCount;
                        var tempChildren = ArrayPool<int>.Shared.Rent(count);
                        try
                        {
                            for (var i = 0; i < count; i++)
                            {
                                tempChildren[i] = GatherAndCompile(operandPool[arenaNode.OperandStart + i]);
                            }

                            var opStart = compiledOperands.Count;
                            for (var i = 0; i < count; i++)
                            {
                                compiledOperands.Add(tempChildren[i]);
                            }

                            var depStart = compiledDeps.Count;
                            var depCount = AppendNodeDomainSlots(arenaNode, resourceToSlot, compiledDeps);
                            compiledId = compiledNodes.Count;
                            compiledNodes.Add(CompiledNode.CreateJunction(arenaNode.Kind, opStart, count, depStart, depCount));
                        }
                        finally
                        {
                            ArrayPool<int>.Shared.Return(tempChildren);
                        }

                        break;
                    }

                    default:
                        throw new InvalidOperationException($"Unsupported node kind '{arenaNode.Kind}'.");
                }

                arenaToCompiled.Add(arenaId, compiledId);
                return compiledId;
            }

            var rootCompiledId = GatherAndCompile(rootFormulaId);
            var compiledDomains = new CompiledDomain[domainCount];
            for (var d = 0; d < domainCount; d++)
            {
                compiledDomains[d] = CompiledDomain.Build(resources[domainResourceIds[d]], literalLists[d]);
            }

            var finalNodes = compiledNodes.ToArray();
            for (var i = 0; i < finalNodes.Length; i++)
            {
                if (finalNodes[i].Kind == NodeKind.Comparison)
                {
                    var domain = compiledDomains[finalNodes[i].DomainSlot];
                    var lit = literals[finalNodes[i].RawLiteralIndex];
                    finalNodes[i] = finalNodes[i].WithResolvedTargetCell(domain.GetLiteralCellIndex(lit), domain.NullCellIndex);
                }
                else if (finalNodes[i].Kind == NodeKind.BooleanAtom)
                {
                    var domain = compiledDomains[finalNodes[i].DomainSlot];
                    finalNodes[i] = finalNodes[i].WithResolvedTargetCell(domain.BooleanTrueCellIndex, domain.NullCellIndex);
                }
            }

            return new CompiledFormula(
                finalNodes,
                compiledOperands.ToArray(),
                compiledDeps.ToArray(),
                compiledDomains,
                rootCompiledId);
        }

        private static int AppendNodeDomainSlots(FormulaNode node, int[] resourceToSlot, List<int> destination)
        {
            var start = destination.Count;
            var active64 = node.ResourceMask64;
            while (active64 != 0)
            {
                var bit = BitOperations.TrailingZeroCount(active64);
                active64 &= active64 - 1;
                destination.Add(resourceToSlot[bit]);
            }

            if (node.OverflowResources is not null)
            {
                for (var i = 0; i < node.OverflowResources.Length; i++)
                {
                    destination.Add(resourceToSlot[node.OverflowResources[i]]);
                }
            }

            var count = destination.Count - start;
            if (count > 1)
            {
                destination.Sort(start, count, Comparer<int>.Default);
            }

            return count;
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
                CellDisplayKind.DiscreteConstant => resource.ScalarKind switch
                {
                    PredicateScalarKind.String => PredicateLiteral.Quote(discreteConstants![desc.ConstIndex]),
                    PredicateScalarKind.Symbol => $"symbol({PredicateLiteral.Quote(discreteConstants![desc.ConstIndex])})",
                    PredicateScalarKind.Enum => $"{resource.EnumTypeName}.{discreteConstants![desc.ConstIndex]}",
                    _ => discreteConstants![desc.ConstIndex],
                },
                CellDisplayKind.DiscreteOther => resource.ScalarKind switch
                {
                    PredicateScalarKind.String => "<other-string>",
                    PredicateScalarKind.Enum => "<other-enum>",
                    PredicateScalarKind.Symbol => "<other-symbol>",
                    _ => "<other>",
                },
                _ => string.Empty,
            };
        }

        private static CompiledDomain BuildIntegerDomain(
            ResourceEntry resource,
            List<PredicateLiteral>? rawLiterals,
            int nullOffset,
            int nullCellIndex)
        {
            var rawCount = 0;
            if (rawLiterals is not null)
            {
                for (var i = 0; i < rawLiterals.Count; i++)
                {
                    if (rawLiterals[i].Kind == PredicateLiteralKind.Integer)
                    {
                        rawCount++;
                    }
                }
            }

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
            var rawCount = 0;
            if (rawLiterals is not null)
            {
                for (var i = 0; i < rawLiterals.Count; i++)
                {
                    if (rawLiterals[i].Kind == PredicateLiteralKind.Decimal)
                    {
                        rawCount++;
                    }
                }
            }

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
            var rawCount = 0;
            if (rawLiterals is not null)
            {
                for (var i = 0; i < rawLiterals.Count; i++)
                {
                    if (rawLiterals[i].Kind != PredicateLiteralKind.Null)
                    {
                        rawCount++;
                    }
                }
            }

            string[] values;
            if (rawCount == 0)
            {
                values = [];
            }
            else
            {
                values = new string[rawCount];
                var vPos = 0;
                for (var i = 0; i < rawLiterals!.Count; i++)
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
            }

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

    private readonly struct CompiledNode
    {
        private CompiledNode(
            NodeKind kind,
            int domainSlot,
            PredicateComparisonOperator op,
            int rawLiteralIndex,
            int targetCellIndex,
            int nullCellIndex,
            int operandStart,
            int operandCount,
            int depStart,
            int depCount)
        {
            Kind = kind;
            DomainSlot = domainSlot;
            Op = op;
            RawLiteralIndex = rawLiteralIndex;
            TargetCellIndex = targetCellIndex;
            NullCellIndex = nullCellIndex;
            OperandStart = operandStart;
            OperandCount = operandCount;
            DepStart = depStart;
            DepCount = depCount;
        }

        internal NodeKind Kind { get; }

        internal int DomainSlot { get; }

        internal PredicateComparisonOperator Op { get; }

        internal int RawLiteralIndex { get; }

        internal int TargetCellIndex { get; }

        internal int NullCellIndex { get; }

        internal int OperandStart { get; }

        internal int OperandCount { get; }

        internal int DepStart { get; }

        internal int DepCount { get; }

        internal static CompiledNode CreateConstant(bool isTrue) => new(
            isTrue ? NodeKind.True : NodeKind.False,
            -1,
            PredicateComparisonOperator.Equal,
            -1,
            -1,
            -1,
            0,
            0,
            0,
            0);

        internal static CompiledNode CreateAtom(NodeKind kind, int domainSlot, PredicateComparisonOperator op, int rawLiteralIndex) => new(
            kind,
            domainSlot,
            op,
            rawLiteralIndex,
            -1,
            -1,
            0,
            0,
            -1,
            1);

        internal static CompiledNode CreateNot(int childCompiledId, int depStart, int depCount) => new(
            NodeKind.Not,
            -1,
            PredicateComparisonOperator.Equal,
            -1,
            -1,
            -1,
            childCompiledId,
            1,
            depStart,
            depCount);

        internal static CompiledNode CreateJunction(NodeKind kind, int opStart, int opCount, int depStart, int depCount) => new(
            kind,
            -1,
            PredicateComparisonOperator.Equal,
            -1,
            -1,
            -1,
            opStart,
            opCount,
            depStart,
            depCount);

        internal CompiledNode WithResolvedTargetCell(int targetCellIndex, int nullCellIndex) => new(
            Kind,
            DomainSlot,
            Op,
            RawLiteralIndex,
            targetCellIndex,
            nullCellIndex,
            OperandStart,
            OperandCount,
            DepStart,
            DepCount);
    }

    private readonly struct AssignmentSliceKey : IEquatable<AssignmentSliceKey>
    {
        private readonly List<int> pool;

        internal AssignmentSliceKey(int tag, List<int> pool, int start, int length, int hash)
        {
            Tag = tag;
            this.pool = pool;
            Start = start;
            Length = length;
            Hash = hash;
        }

        internal int Tag { get; }

        internal int Start { get; }

        internal int Length { get; }

        internal int Hash { get; }

        public bool Equals(AssignmentSliceKey other)
        {
            if (Hash != other.Hash || Tag != other.Tag || Length != other.Length)
            {
                return false;
            }

            for (var i = 0; i < Length; i++)
            {
                if (pool[Start + i] != other.pool[other.Start + i])
                {
                    return false;
                }
            }

            return true;
        }

        public override bool Equals(object? obj) => obj is AssignmentSliceKey other && Equals(other);

        public override int GetHashCode() => Hash;
    }

    private sealed class CompiledFormula
    {
        private readonly CompiledNode[] nodes;
        private readonly int[] operands;
        private readonly int[] deps;
        private readonly int[] stepCache;
        private readonly HashSet<AssignmentSliceKey>? unsatPrefixes;
        private readonly List<int>? prefixKeyPool;
        private readonly Dictionary<AssignmentSliceKey, LogicTruthValue>? crossMemo;
        private readonly List<int>? nodeKeyPool;
        private int currentStamp;

        internal CompiledFormula(
            CompiledNode[] nodes,
            int[] operands,
            int[] deps,
            CompiledDomain[] domains,
            int rootIndex)
        {
            this.nodes = nodes;
            this.operands = operands;
            this.deps = deps;
            Domains = domains;
            RootIndex = rootIndex;
            stepCache = new int[nodes.Length];
            if (domains.Length > 1)
            {
                unsatPrefixes = new HashSet<AssignmentSliceKey>();
                prefixKeyPool = new List<int>(256);
                crossMemo = new Dictionary<AssignmentSliceKey, LogicTruthValue>(64);
                nodeKeyPool = new List<int>(512);
            }
        }

        internal CompiledDomain[] Domains { get; }

        internal int RootIndex { get; }

        internal bool HasUnsatPrefix(int[] assignment, int domainIndex, out long keyCost)
        {
            var pool = prefixKeyPool!;
            var probeStart = pool.Count;
            var hash = unchecked((domainIndex + 1) * 397);
            keyCost = 4;
            for (var i = 0; i < domainIndex; i++)
            {
                var cell = assignment[i];
                pool.Add(cell);
                hash = unchecked((hash * 31) + (cell + 2));
                if (cell >= 0)
                {
                    var domain = Domains[i];
                    keyCost += 4L + domain.ResourceKey.Length + domain.GetCellKeyWeight(cell);
                }
            }

            var probeKey = new AssignmentSliceKey(domainIndex, pool, probeStart, domainIndex, hash);
            var hit = unsatPrefixes!.Contains(probeKey);
            pool.RemoveRange(probeStart, domainIndex);
            return hit;
        }

        internal void AddUnsatPrefix(int[] assignment, int domainIndex)
        {
            var pool = prefixKeyPool!;
            var insertStart = pool.Count;
            var hash = unchecked((domainIndex + 1) * 397);
            for (var i = 0; i < domainIndex; i++)
            {
                var cell = assignment[i];
                pool.Add(cell);
                hash = unchecked((hash * 31) + (cell + 2));
            }

            unsatPrefixes!.Add(new AssignmentSliceKey(domainIndex, pool, insertStart, domainIndex, hash));
        }

        internal LogicTruthValue Evaluate(
            int[] assignment,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            currentStamp++;
            if (currentStamp == (1 << 28))
            {
                Array.Clear(stepCache, 0, stepCache.Length);
                currentStamp = 1;
            }

            return EvaluateNode(RootIndex, assignment, ref budget, cancellationToken);
        }

        private LogicTruthValue EvaluateNode(
            int nodeIndex,
            int[] assignment,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            var stampEntry = stepCache[nodeIndex];
            if ((stampEntry >> 2) == currentStamp)
            {
                return (LogicTruthValue)(stampEntry & 3);
            }

            var node = nodes[nodeIndex];
            switch (node.Kind)
            {
                case NodeKind.False:
                    return LogicTruthValue.False;
                case NodeKind.True:
                    return LogicTruthValue.True;
                case NodeKind.BooleanAtom:
                {
                    var cell = assignment[node.DomainSlot];
                    if (cell < 0)
                    {
                        return LogicTruthValue.Unknown;
                    }

                    return cell == node.TargetCellIndex ? LogicTruthValue.True : LogicTruthValue.False;
                }

                case NodeKind.Comparison:
                {
                    var cell = assignment[node.DomainSlot];
                    if (cell < 0)
                    {
                        return LogicTruthValue.Unknown;
                    }

                    if (Domains.Length == 1)
                    {
                        budget.Charge(Domains[0].GetCellKeyWeight(cell) + SearchKeyOverhead);
                    }

                    return EvaluateCellComparison(cell, node.NullCellIndex, node.Op, node.TargetCellIndex)
                        ? LogicTruthValue.True
                        : LogicTruthValue.False;
                }

                case NodeKind.Not:
                {
                    var inner = EvaluateNode(node.OperandStart, assignment, ref budget, cancellationToken);
                    var negated = inner switch
                    {
                        LogicTruthValue.True => LogicTruthValue.False,
                        LogicTruthValue.False => LogicTruthValue.True,
                        _ => LogicTruthValue.Unknown,
                    };
                    stepCache[nodeIndex] = (currentStamp << 2) | (int)negated;
                    return negated;
                }
            }

            cancellationToken.ThrowIfCancellationRequested();
            var memoHash = 0;
            var useCrossMemo = crossMemo is not null && node.DepCount > 0 && node.DepCount < Domains.Length;
            if (useCrossMemo)
            {
                var pool = nodeKeyPool!;
                var probeStart = pool.Count;
                memoHash = unchecked(((nodeIndex + 1) * 397) ^ node.DepCount);
                var keyCost = 4L;
                for (var i = 0; i < node.DepCount; i++)
                {
                    var slot = deps[node.DepStart + i];
                    var cell = assignment[slot];
                    pool.Add(cell);
                    memoHash = unchecked((memoHash * 31) + (cell + 2));
                    if (cell >= 0)
                    {
                        keyCost += 6L + Domains[slot].GetCellKeyWeight(cell);
                    }
                }

                var probeKey = new AssignmentSliceKey(nodeIndex, pool, probeStart, node.DepCount, memoHash);
                var found = crossMemo!.TryGetValue(probeKey, out var cached);
                pool.RemoveRange(probeStart, node.DepCount);
                budget.Charge(keyCost + SearchKeyOverhead);
                if (found)
                {
                    stepCache[nodeIndex] = (currentStamp << 2) | (int)cached;
                    return cached;
                }
            }
            else
            {
                var keyCost = 4L;
                for (var i = 0; i < node.DepCount; i++)
                {
                    var slot = deps[node.DepStart + i];
                    var cell = assignment[slot];
                    if (cell >= 0)
                    {
                        keyCost += 6L + Domains[slot].GetCellKeyWeight(cell);
                    }
                }

                budget.Charge(keyCost + SearchKeyOverhead);
            }

            LogicTruthValue result;
            if (node.Kind == NodeKind.All)
            {
                var sawUnknown = false;
                result = LogicTruthValue.True;
                for (var i = 0; i < node.OperandCount; i++)
                {
                    var v = EvaluateNode(operands[node.OperandStart + i], assignment, ref budget, cancellationToken);
                    if (v == LogicTruthValue.False)
                    {
                        result = LogicTruthValue.False;
                        sawUnknown = false;
                        break;
                    }

                    sawUnknown |= v == LogicTruthValue.Unknown;
                }

                if (sawUnknown)
                {
                    result = LogicTruthValue.Unknown;
                }
            }
            else
            {
                var sawUnknown = false;
                result = LogicTruthValue.False;
                for (var i = 0; i < node.OperandCount; i++)
                {
                    var v = EvaluateNode(operands[node.OperandStart + i], assignment, ref budget, cancellationToken);
                    if (v == LogicTruthValue.True)
                    {
                        result = LogicTruthValue.True;
                        sawUnknown = false;
                        break;
                    }

                    sawUnknown |= v == LogicTruthValue.Unknown;
                }

                if (sawUnknown)
                {
                    result = LogicTruthValue.Unknown;
                }
            }

            stepCache[nodeIndex] = (currentStamp << 2) | (int)result;
            if (useCrossMemo)
            {
                var pool = nodeKeyPool!;
                var insertStart = pool.Count;
                for (var i = 0; i < node.DepCount; i++)
                {
                    pool.Add(assignment[deps[node.DepStart + i]]);
                }

                crossMemo![new AssignmentSliceKey(nodeIndex, pool, insertStart, node.DepCount, memoHash)] = result;
            }

            return result;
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

    private sealed class SolverBudgetExceededException : Exception
    {
    }
}
