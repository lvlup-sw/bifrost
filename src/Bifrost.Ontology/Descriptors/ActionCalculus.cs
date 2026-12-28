using System.Collections.Immutable;

using Bifrost.Ontology.ActionLogic;

namespace Bifrost.Ontology.Descriptors;

/// <summary>Pure composition operations over action contracts.</summary>
public static class ActionCalculus
{
    /// <summary>Derives the inverse of a forward action without an authored inverse.</summary>
    public static ActionInverseAnalysis AnalyzeInverse(
        ActionDescriptor forwardAction,
        AuthorityLattice authorityLattice) =>
        AnalyzeInverse(forwardAction, null, authorityLattice, default);

    /// <summary>Derives the inverse of a forward action without an authored inverse.</summary>
    public static ActionInverseAnalysis AnalyzeInverse(
        ActionDescriptor forwardAction,
        AuthorityLattice authorityLattice,
        CancellationToken cancellationToken) =>
        AnalyzeInverse(forwardAction, null, authorityLattice, cancellationToken);

    /// <summary>Derives and proves an authored inverse using the supplied authority lattice.</summary>
    public static ActionInverseAnalysis AnalyzeInverse(
        ActionDescriptor forwardAction,
        ActionDescriptor? authoredInverse,
        AuthorityLattice authorityLattice) =>
        AnalyzeInverse(forwardAction, authoredInverse, authorityLattice, default);

    /// <summary>
    /// Derives <c>A^-1</c> and proves that an optional authored inverse is semantically equivalent.
    /// </summary>
    public static ActionInverseAnalysis AnalyzeInverse(
        ActionDescriptor forwardAction,
        ActionDescriptor? authoredInverse,
        AuthorityLattice authorityLattice,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(forwardAction);
        ArgumentNullException.ThrowIfNull(authorityLattice);
        cancellationToken.ThrowIfCancellationRequested();

        var session = new ActionCalculusProofKernel.ProofSession();
        var forwardProof = session.AnalyzeAction(
            forwardAction,
            materializeRequirement: true,
            materializeEffectiveGuarantee: true,
            cancellationToken);
        return AnalyzeInverseCore(
            session,
            in forwardProof,
            authoredInverse,
            authoredProofOpt: null,
            authorityLattice,
            cancellationToken);
    }

    internal static ActionInverseAnalysis AnalyzeInverseWithSession(
        ActionCalculusProofKernel.ProofSession session,
        in ActionCalculusProofKernel.KernelActionProof forwardProof,
        ActionDescriptor? authoredInverse,
        ActionCalculusProofKernel.KernelActionProof? authoredProofOpt,
        AuthorityLattice authorityLattice,
        CancellationToken cancellationToken = default) =>
        AnalyzeInverseCore(session, in forwardProof, authoredInverse, authoredProofOpt, authorityLattice, cancellationToken);

    private static ActionInverseAnalysis AnalyzeInverseCore(
        ActionCalculusProofKernel.ProofSession session,
        in ActionCalculusProofKernel.KernelActionProof forwardProof,
        ActionDescriptor? authoredInverse,
        ActionCalculusProofKernel.KernelActionProof? authoredProofOpt,
        AuthorityLattice authorityLattice,
        CancellationToken cancellationToken)
    {
        var forwardAction = forwardProof.Action;
#if NET11_0_OR_GREATER
        switch (forwardProof)
        {
            case ActionCalculusProofKernel.InvalidKernelProof invalidForward:
                return InverseResult(
                    ActionInverseAnalysisStatus.Invalid,
                    forwardAction,
                    authoredInverse,
                    null,
                    ActionInverseObligation.ForwardContract,
                    invalidForward.Reason ?? "The forward action contract is invalid.");
            case ActionCalculusProofKernel.OpaqueKernelProof opaqueForward:
                return InverseResult(
                    ActionInverseAnalysisStatus.Opaque,
                    forwardAction,
                    authoredInverse,
                    null,
                    ActionInverseObligation.ForwardContract,
                    "Custom predicate evaluator(s) prevent derivation of a closed inverse: "
                    + string.Join(", ", opaqueForward.OpaqueKeys)
                    + ".");
            case ActionCalculusProofKernel.ClosedKernelProof:
                break;
        }
#else
        if (forwardProof.Kind == ActionCalculusProofKernel.KernelProofKind.Invalid)
        {
            return InverseResult(
                ActionInverseAnalysisStatus.Invalid,
                forwardAction,
                authoredInverse,
                null,
                ActionInverseObligation.ForwardContract,
                forwardProof.Reason ?? "The forward action contract is invalid.");
        }

        if (forwardProof.Kind == ActionCalculusProofKernel.KernelProofKind.Opaque)
        {
            return InverseResult(
                ActionInverseAnalysisStatus.Opaque,
                forwardAction,
                authoredInverse,
                null,
                ActionInverseObligation.ForwardContract,
                "Custom predicate evaluator(s) prevent derivation of a closed inverse: "
                + string.Join(", ", forwardProof.OpaqueKeys)
                + ".");
        }
#endif

        if (!TryResolveAuthority(
                forwardAction,
                authorityLattice,
                out var forwardAuthority,
                out var authorityFailure))
        {
            return InverseResult(
                ActionInverseAnalysisStatus.Invalid,
                forwardAction,
                authoredInverse,
                null,
                ActionInverseObligation.ForwardContract,
                authorityFailure!);
        }

        var frame = new ActionFrame(forwardAction.TouchedResources);
        var derivedContract = new ActionInverseContract(
            new ActionContractIdentity(forwardAction.Subject, forwardAction.Name),
            forwardProof.EffectiveGuarantee!,
            forwardProof.Requirement!,
            forwardAuthority!,
            frame);
        if (!session.ValidateDerivedInverseContract(
                in forwardProof,
                frame.Resources,
                cancellationToken,
                out var derivedFailure))
        {
            return InverseResult(
                ActionInverseAnalysisStatus.Invalid,
                forwardAction,
                authoredInverse,
                derivedContract,
                ActionInverseObligation.ForwardContract,
                derivedFailure ?? "The mechanically derived inverse contract is invalid.");
        }

        if (authoredInverse is null)
        {
            if (frame.Resources.IsEmpty)
            {
                if (forwardAction.CompensatingActionName is not null)
                {
                    return InverseResult(
                        ActionInverseAnalysisStatus.Refuted,
                        forwardAction,
                        null,
                        derivedContract,
                        ActionInverseObligation.ExecutableInverse,
                        $"The declared inverse action '{forwardAction.CompensatingActionName}' was not supplied; "
                        + "remove the broken declaration to use the empty identity inverse.");
                }

                return new ActionInverseAnalysis(
                    ActionInverseAnalysisStatus.Proven,
                    forwardAction,
                    null,
                    derivedContract,
                    [],
                    usesIdentityInverse: true);
            }

            var expected = forwardAction.CompensatingActionName is null
                ? "The non-empty action frame requires an authored inverse."
                : $"The declared inverse action '{forwardAction.CompensatingActionName}' was not supplied.";
            return InverseResult(
                ActionInverseAnalysisStatus.Missing,
                forwardAction,
                null,
                derivedContract,
                ActionInverseObligation.ExecutableInverse,
                expected);
        }

        var failures = ImmutableArray.CreateBuilder<ActionInverseFailure>();
        var hasInvalid = false;
        var hasRefuted = false;
        var hasOpaque = false;

        if (forwardAction.CompensatingActionName is not null
            && !string.Equals(
                forwardAction.CompensatingActionName,
                authoredInverse.Name,
                StringComparison.Ordinal))
        {
            failures.Add(new ActionInverseFailure(
                ActionInverseObligation.ExecutableInverse,
                $"Forward action '{forwardAction.Subject}/{forwardAction.Name}' names inverse "
                + $"'{forwardAction.CompensatingActionName}', but '{authoredInverse.Name}' was supplied."));
            hasRefuted = true;
        }

        var authoredProof = authoredProofOpt ?? session.AnalyzeAction(
            authoredInverse,
            materializeRequirement: false,
            materializeEffectiveGuarantee: false,
            cancellationToken);
        if (authoredProof.Kind == ActionCalculusProofKernel.KernelProofKind.Invalid)
        {
            failures.Add(new ActionInverseFailure(
                ActionInverseObligation.AuthoredContract,
                authoredProof.Reason ?? "The authored inverse contract is invalid.",
                ToCounterexample(authoredProof.Witness)));
            hasInvalid = true;
        }

        if (!forwardAction.Subject.Equals(authoredInverse.Subject))
        {
            failures.Add(new ActionInverseFailure(
                ActionInverseObligation.Subject,
                $"Authored inverse subject '{authoredInverse.Subject}' does not match forward subject "
                + $"'{forwardAction.Subject}'."));
            hasRefuted = true;
        }

        AuthorityRequirement? authoredAuthority = null;
        if (!TryResolveAuthority(
                authoredInverse,
                authorityLattice,
                out authoredAuthority,
                out authorityFailure))
        {
            failures.Add(new ActionInverseFailure(
                ActionInverseObligation.AuthoredContract,
                authorityFailure!));
            hasInvalid = true;
        }
        else if (!AuthoritiesEqual(forwardAuthority!, authoredAuthority!, authorityLattice))
        {
            failures.Add(new ActionInverseFailure(
                ActionInverseObligation.Authority,
                "The authored inverse authority is not semantically equal to the forward authority."));
            hasRefuted = true;
        }

        var authoredFrame = new ActionFrame(FilterNonNullResources(authoredInverse.TouchedResources));
        if (!frame.Resources.SequenceEqual(authoredFrame.Resources))
        {
            var expected = FormatFrame(frame);
            var actual = FormatFrame(authoredFrame);
            failures.Add(new ActionInverseFailure(
                ActionInverseObligation.Frame,
                $"The authored inverse declares a different frame: [{actual}] does not equal "
                + $"the forward frame [{expected}]."));
            hasRefuted = true;
        }

        if (authoredProof.Kind == ActionCalculusProofKernel.KernelProofKind.Opaque)
        {
            failures.Add(new ActionInverseFailure(
                ActionInverseObligation.AuthoredContract,
                "Custom predicate evaluator(s) prevent a complete inverse proof: "
                + string.Join(", ", authoredProof.OpaqueKeys)
                + "."));
            hasOpaque = true;
        }
        else if (authoredProof.Kind == ActionCalculusProofKernel.KernelProofKind.Closed)
        {
            AddKernelEquivalenceFailures(
                session,
                failures,
                ActionInverseObligation.Requirements,
                forwardProof.EffectiveGuaranteeId,
                authoredProof.RequirementId,
                "Derived inverse requirement does not imply the authored inverse requirement.",
                "Authored inverse requirement does not imply the derived inverse requirement.",
                cancellationToken,
                ref hasInvalid,
                ref hasRefuted,
                ref hasOpaque);
            AddKernelEquivalenceFailures(
                session,
                failures,
                ActionInverseObligation.Guarantees,
                forwardProof.RequirementId,
                authoredProof.EffectiveGuaranteeId,
                "Derived inverse guarantee does not imply the authored inverse guarantee.",
                "Authored inverse guarantee does not imply the derived inverse guarantee.",
                cancellationToken,
                ref hasInvalid,
                ref hasRefuted,
                ref hasOpaque);
        }

        var status = ResolveInverseStatus(hasInvalid, hasRefuted, hasOpaque);
        return new ActionInverseAnalysis(
            status,
            forwardAction,
            authoredInverse,
            derivedContract,
            failures,
            usesIdentityInverse: false);
    }

    /// <summary>
    /// Proves that an executable action is a behavioral refinement of a declared
    /// action specification.
    /// </summary>
    public static ActionRefinementAnalysis AnalyzeRefinement(
        ActionDescriptor specification,
        ActionDescriptor implementation,
        AuthorityLattice authorityLattice,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(specification);
        ArgumentNullException.ThrowIfNull(implementation);
        ArgumentNullException.ThrowIfNull(authorityLattice);
        cancellationToken.ThrowIfCancellationRequested();

        var session = new ActionCalculusProofKernel.ProofSession();
        var implProof = session.AnalyzeAction(
            implementation,
            materializeRequirement: false,
            materializeEffectiveGuarantee: false,
            cancellationToken);

        AuthorityRequirement implementationAuthority;
        try
        {
            implementationAuthority = implementation.RequiredAuthority is null
                ? authorityLattice.Join([])
                : authorityLattice.Join(implementation.RequiredAuthority);
        }
        catch (KeyNotFoundException exception)
        {
            return RefinementResult(
                ActionRefinementStatus.Invalid,
                ActionRefinementObligation.ImplementationContract,
                exception.Message);
        }

        var specProof = session.AnalyzeAction(
            specification,
            materializeRequirement: false,
            materializeEffectiveGuarantee: false,
            cancellationToken);
        if (specProof.Kind == ActionCalculusProofKernel.KernelProofKind.Invalid)
        {
            return RefinementResult(
                ActionRefinementStatus.Invalid,
                ActionRefinementObligation.SpecificationContract,
                specProof.Reason ?? "The specification contract is invalid.");
        }

        if (implProof.Kind == ActionCalculusProofKernel.KernelProofKind.Invalid)
        {
            return RefinementResult(
                ActionRefinementStatus.Invalid,
                ActionRefinementObligation.ImplementationContract,
                implProof.Reason ?? "The implementation contract is invalid or refuted.");
        }

        if (specProof.Kind == ActionCalculusProofKernel.KernelProofKind.Closed
            && implProof.Kind == ActionCalculusProofKernel.KernelProofKind.Closed)
        {
            return CompleteClosedRefinement(
                session,
                specification,
                implementation.Subject,
                specProof.RequirementId,
                specProof.DeclaredGuaranteeId,
                implProof.RequirementId,
                implProof.EffectiveGuaranteeId,
                implementationAuthority,
                new ActionFrame(implementation.TouchedResources),
                authorityLattice,
                cancellationToken);
        }

        var fallbackImpl = ActionContractProofEngine.Analyze(implementation, cancellationToken);
        return AnalyzeRefinement(
            specification,
            fallbackImpl.Action.Subject,
            fallbackImpl.Requirement,
            fallbackImpl.Kind == ActionContractProofKind.Closed ? fallbackImpl.EffectiveGuarantee : null,
            implementationAuthority,
            new ActionFrame(implementation.TouchedResources),
            fallbackImpl.Kind switch
            {
                ActionContractProofKind.Closed => ActionContractVerificationStatus.Proven,
                ActionContractProofKind.Opaque => ActionContractVerificationStatus.PartiallyVerified,
                _ => ActionContractVerificationStatus.Refuted,
            },
            fallbackImpl.Reason,
            authorityLattice,
            cancellationToken);
    }

    /// <summary>
    /// Proves that a composed workflow contract is a behavioral refinement of a
    /// declared action specification.
    /// </summary>
    public static ActionRefinementAnalysis AnalyzeRefinement(
        ActionDescriptor specification,
        CompositeActionContract implementation,
        AuthorityLattice authorityLattice,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(specification);
        ArgumentNullException.ThrowIfNull(implementation);
        ArgumentNullException.ThrowIfNull(authorityLattice);
        cancellationToken.ThrowIfCancellationRequested();

        if ((implementation.VerificationStatus == ActionContractVerificationStatus.Proven
                || implementation.VerificationStatus == ActionContractVerificationStatus.Identity)
            && !implementation.FirstRequirement.ContainsCustom
            && implementation.FinalGuarantee is { ContainsCustom: false } finalGuarantee)
        {
            var session = new ActionCalculusProofKernel.ProofSession();
            var specProof = session.AnalyzeAction(
                specification,
                materializeRequirement: false,
                materializeEffectiveGuarantee: false,
                cancellationToken);
            if (specProof.Kind == ActionCalculusProofKernel.KernelProofKind.Invalid)
            {
                return RefinementResult(
                    ActionRefinementStatus.Invalid,
                    ActionRefinementObligation.SpecificationContract,
                    specProof.Reason ?? "The specification contract is invalid.");
            }

            if (specProof.Kind == ActionCalculusProofKernel.KernelProofKind.Closed)
            {
                var implReqId = session.ImportPredicate(implementation.FirstRequirement, cancellationToken);
                var implGuarId = session.ImportPredicate(finalGuarantee, cancellationToken);
                return CompleteClosedRefinement(
                    session,
                    specification,
                    implementation.Subject,
                    specProof.RequirementId,
                    specProof.DeclaredGuaranteeId,
                    implReqId,
                    implGuarId,
                    implementation.RequiredAuthority,
                    implementation.Frame,
                    authorityLattice,
                    cancellationToken);
            }
        }

        return AnalyzeRefinement(
            specification,
            implementation.Subject,
            implementation.FirstRequirement,
            implementation.FinalGuarantee,
            implementation.RequiredAuthority,
            implementation.Frame,
            implementation.VerificationStatus,
            implementation.VerificationStatus == ActionContractVerificationStatus.Refuted
                ? "The implementation composite contains a refuted seam."
                : null,
            authorityLattice,
            cancellationToken);
    }

    /// <summary>Creates the distinct empty sequential operand for a subject.</summary>
    public static ActionCompositionOperand Identity(ActionSubject subject) =>
        ActionCompositionOperand.Identity(subject);

    /// <summary>Analyzes a flattened sequence without throwing for contract failures.</summary>
    public static ActionCompositionAnalysis AnalyzeSequential(
        AuthorityLattice authorityLattice,
        params ActionCompositionOperand[] operands) =>
        AnalyzeSequentialCore(authorityLattice, operands, CancellationToken.None);

    /// <summary>Analyzes an operand sequence, with optional cooperative proof cancellation, without throwing.</summary>
    public static ActionCompositionAnalysis AnalyzeSequential(
        AuthorityLattice authorityLattice,
        IEnumerable<ActionCompositionOperand> operands,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(operands);
        cancellationToken.ThrowIfCancellationRequested();
        var materialized = new List<ActionCompositionOperand>();
        foreach (var operand in operands)
        {
            cancellationToken.ThrowIfCancellationRequested();
            materialized.Add(operand);
        }

        cancellationToken.ThrowIfCancellationRequested();
        return AnalyzeSequentialCore(authorityLattice, materialized.ToArray(), cancellationToken);
    }

    private static ActionCompositionAnalysis AnalyzeSequentialCore(
        AuthorityLattice authorityLattice,
        ActionCompositionOperand[] operands,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(authorityLattice);
        ArgumentNullException.ThrowIfNull(operands);
        cancellationToken.ThrowIfCancellationRequested();

        if (operands.Length == 0)
        {
            return Invalid("A sequential composition requires an action, nested composite, or explicit identity operand.");
        }

        var actions = ImmutableArray.CreateBuilder<ActionDescriptor>();
        ActionSubject? subject = null;
        foreach (var operand in operands)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (operand is null)
            {
                return Invalid("A sequential composition cannot contain a null operand.");
            }

            var operandSubject = GetSubject(operand);
            if (subject is null)
            {
                subject = operandSubject;
            }
            else if (!subject.Equals(operandSubject))
            {
                return Invalid(
                    $"Sequential composition is restricted to one subject: '{subject}' and '{operandSubject}' do not match.");
            }

            if (operand.Action is not null)
            {
                actions.Add(operand.Action);
            }
            else if (operand.Composite is { IsIdentity: false } composite)
            {
                actions.AddRange(composite.Actions);
            }
        }

        if (subject is null)
        {
            return Invalid("A sequential composition operand did not declare a subject.");
        }

        if (actions.Count == 0)
        {
            var identityContract = new CompositeActionContract(
                subject,
                [],
                ActionPredicate.True,
                ActionPredicate.True,
                authorityLattice.Join([]),
                ActionFrame.Empty,
                ActionContractVerificationStatus.Identity,
                [],
                [],
                isIdentity: true);
            return new ActionCompositionAnalysis(
                ActionCompositionAnalysisStatus.Proven,
                identityContract,
                [],
                []);
        }

        var immutableActions = actions.ToImmutable();
        var session = new ActionCalculusProofKernel.ProofSession();
        var proofs = new ActionCalculusProofKernel.KernelActionProof[immutableActions.Length];
        List<string>? invalidErrors = null;
        ImmutableArray<ActionCompositionExclusion>.Builder? exclusionsBuilder = null;

        for (var i = 0; i < immutableActions.Length; i++)
        {
            var proof = session.AnalyzeAction(
                immutableActions[i],
                materializeRequirement: i == 0,
                materializeEffectiveGuarantee: i == immutableActions.Length - 1,
                cancellationToken);
            proofs[i] = proof;
#if NET11_0_OR_GREATER
            switch (proof)
            {
                case ActionCalculusProofKernel.InvalidKernelProof invalidProof:
                    invalidErrors ??= new List<string>(1);
                    invalidErrors.Add($"Invalid contract for '{invalidProof.Action.Subject}/{invalidProof.Action.Name}': {invalidProof.Reason}");
                    break;
                case ActionCalculusProofKernel.OpaqueKernelProof opaqueProof:
                    exclusionsBuilder ??= ImmutableArray.CreateBuilder<ActionCompositionExclusion>();
                    exclusionsBuilder.Add(new ActionCompositionExclusion(
                        opaqueProof.Action.Subject,
                        opaqueProof.Action.Name,
                        opaqueProof.OpaqueKeys));
                    break;
                case ActionCalculusProofKernel.ClosedKernelProof:
                    break;
            }
#else
            if (proof.Kind == ActionCalculusProofKernel.KernelProofKind.Invalid)
            {
                invalidErrors ??= new List<string>(1);
                invalidErrors.Add($"Invalid contract for '{proof.Action.Subject}/{proof.Action.Name}': {proof.Reason}");
            }
            else if (proof.Kind == ActionCalculusProofKernel.KernelProofKind.Opaque)
            {
                exclusionsBuilder ??= ImmutableArray.CreateBuilder<ActionCompositionExclusion>();
                exclusionsBuilder.Add(new ActionCompositionExclusion(
                    proof.Action.Subject,
                    proof.Action.Name,
                    proof.OpaqueKeys));
            }
#endif
        }

        if (invalidErrors is not null)
        {
            return new ActionCompositionAnalysis(
                ActionCompositionAnalysisStatus.Invalid,
                null,
                [],
                invalidErrors);
        }

        var exclusions = exclusionsBuilder is null
            ? ImmutableArray<ActionCompositionExclusion>.Empty
            : exclusionsBuilder.ToImmutable();
        var seamCount = proofs.Length - 1;
        var seams = seamCount == 0
            ? null
            : ImmutableArray.CreateBuilder<ActionCompositionSeamResult>(seamCount);
        List<string>? proofErrors = null;
        for (var index = 0; index + 1 < proofs.Length; index++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var upstream = proofs[index];
            var downstream = proofs[index + 1];
            if (upstream.Kind == ActionCalculusProofKernel.KernelProofKind.Opaque
                || downstream.Kind == ActionCalculusProofKernel.KernelProofKind.Opaque)
            {
                seams!.Add(new ActionCompositionSeamResult(
                    upstream.Action,
                    downstream.Action,
                    ActionCompositionSeamStatus.Opaque,
                    message: "A custom predicate makes this seam runtime-only."));
                continue;
            }

            var decision = session.Implies(
                upstream.EffectiveGuaranteeId,
                downstream.RequirementId,
                cancellationToken);
#if NET11_0_OR_GREATER
            switch (decision)
            {
                case ActionCalculusProofKernel.UnsatisfiableDecision:
                    seams!.Add(new ActionCompositionSeamResult(
                        upstream.Action,
                        downstream.Action,
                        ActionCompositionSeamStatus.Proven));
                    break;
                case ActionCalculusProofKernel.SatisfiableDecision satDecision:
                    var satFacts = ToCounterexample(satDecision.Witness);
                    var satMessage = IllegalSeamMessage(upstream.Action, downstream.Action, satFacts);
                    seams!.Add(new ActionCompositionSeamResult(
                        upstream.Action,
                        downstream.Action,
                        ActionCompositionSeamStatus.Refuted,
                        satFacts,
                        satMessage));
                    proofErrors ??= new List<string>(1);
                    proofErrors.Add(satMessage);
                    break;
                case ActionCalculusProofKernel.OpaqueDecision opaqueDecision:
                    return Invalid(
                        opaqueDecision.Reason
                        ?? $"The seam '{upstream.Action.Name}' to '{downstream.Action.Name}' could not be decided.");
                case ActionCalculusProofKernel.InvalidDecision invalidDecision:
                    return Invalid(
                        invalidDecision.Reason
                        ?? $"The seam '{upstream.Action.Name}' to '{downstream.Action.Name}' could not be decided.");
            }
#else
            if (decision.Kind == LogicDecisionKind.Unsatisfiable)
            {
                seams!.Add(new ActionCompositionSeamResult(
                    upstream.Action,
                    downstream.Action,
                    ActionCompositionSeamStatus.Proven));
                continue;
            }

            if (decision.Kind == LogicDecisionKind.Satisfiable)
            {
                var facts = ToCounterexample(decision.Witness);
                var message = IllegalSeamMessage(upstream.Action, downstream.Action, facts);
                seams!.Add(new ActionCompositionSeamResult(
                    upstream.Action,
                    downstream.Action,
                    ActionCompositionSeamStatus.Refuted,
                    facts,
                    message));
                proofErrors ??= new List<string>(1);
                proofErrors.Add(message);
                continue;
            }

            return Invalid(
                decision.Reason
                ?? $"The seam '{upstream.Action.Name}' to '{downstream.Action.Name}' could not be decided.");
#endif
        }

        var frame = ActionFrame.UnionTouchedResources(immutableActions);
        List<string>? requiredAuthorities = null;
        for (var i = 0; i < immutableActions.Length; i++)
        {
            if (immutableActions[i].RequiredAuthority is not { } auth)
            {
                continue;
            }

            requiredAuthorities ??= new List<string>(immutableActions.Length);
            requiredAuthorities.Add(auth);
        }

        if (!TryJoinRequiredAuthorities(authorityLattice, requiredAuthorities, out var requiredAuthority, out var authorityError)
            || requiredAuthority is null)
        {
            return Invalid(authorityError);
        }

        var immutableSeams = seams is null
            ? ImmutableArray<ActionCompositionSeamResult>.Empty
            : seams.MoveToImmutable();
        var hasOpaque = !exclusions.IsEmpty;
        var hasErrors = proofErrors is { Count: > 0 };
        var lastProof = proofs[proofs.Length - 1];
        var contract = new CompositeActionContract(
            subject,
            immutableActions,
            proofs[0].Requirement!,
            lastProof.Kind == ActionCalculusProofKernel.KernelProofKind.Closed
                ? lastProof.EffectiveGuarantee
                : null,
            requiredAuthority,
            frame,
            ResolveVerificationStatus(hasErrors, hasOpaque),
            immutableSeams,
            exclusions,
            isIdentity: false);

        if (hasErrors)
        {
            return new ActionCompositionAnalysis(
                ActionCompositionAnalysisStatus.Refuted,
                contract,
                immutableSeams,
                proofErrors!);
        }

        return new ActionCompositionAnalysis(
            hasOpaque
                ? ActionCompositionAnalysisStatus.PartiallyVerified
                : ActionCompositionAnalysisStatus.Proven,
            contract,
            immutableSeams,
            []);
    }

    /// <summary>
    /// Constructs a sequential composite, throwing only for invalid contracts
    /// or refuted seams. Opaque seams produce a partially verified contract.
    /// </summary>
    public static CompositeActionContract Sequential(
        AuthorityLattice authorityLattice,
        params ActionCompositionOperand[] operands)
    {
        var analysis = AnalyzeSequential(authorityLattice, operands);
        if (!analysis.CanCompose || analysis.Contract is null)
        {
            throw new ActionCompositionException(analysis);
        }

        return analysis.Contract;
    }

    /// <summary>
    /// Constructs a sequential composite from a materialized operand sequence.
    /// </summary>
    public static CompositeActionContract Sequential(
        AuthorityLattice authorityLattice,
        IEnumerable<ActionCompositionOperand> operands)
    {
        var analysis = AnalyzeSequential(authorityLattice, operands);
        if (!analysis.CanCompose || analysis.Contract is null)
        {
            throw new ActionCompositionException(analysis);
        }

        return analysis.Contract;
    }

    /// <summary>Creates the distinct empty rollback identity for one subject.</summary>
    public static ActionRollbackPlan RollbackIdentity(ActionSubject subject) =>
        new(ActionRollbackPlanKind.Identity, subject, null, []);

    /// <summary>Derives one rollback leaf from a completed forward action.</summary>
    public static ActionRollbackPlan DeriveRollbackPlan(ActionInverseAnalysis inverse)
    {
        ArgumentNullException.ThrowIfNull(inverse);
        var leaf = new ActionRollbackLeaf(inverse);
        return new ActionRollbackPlan(
            ActionRollbackPlanKind.Leaf,
            inverse.ForwardAction.Subject,
            leaf,
            []);
    }

    /// <summary>
    /// Derives rollback for a completed forward prefix. Only supplied completed
    /// leaves participate, and their execution order is reversed mechanically.
    /// </summary>
    public static ActionRollbackPlan DeriveRollbackPlan(
        ActionSubject subject,
        IEnumerable<ActionInverseAnalysis> completedForwardPrefix)
    {
        ArgumentNullException.ThrowIfNull(subject);
        ArgumentNullException.ThrowIfNull(completedForwardPrefix);
        var children = completedForwardPrefix
            .Select(DeriveRollbackPlan)
            .ToArray();
        return DeriveSequentialRollbackPlan(subject, children);
    }

    /// <summary>
    /// Derives sequential rollback by reversing the completed forward children.
    /// Nested sequential plans are flattened after reversal; scope boundaries are retained.
    /// </summary>
    public static ActionRollbackPlan DeriveSequentialRollbackPlan(
        ActionSubject subject,
        IEnumerable<ActionRollbackPlan> completedForwardChildren)
    {
        ArgumentNullException.ThrowIfNull(subject);
        var children = MaterializeRollbackChildren(subject, completedForwardChildren);
        var rollbackOrder = children
            .Reverse()
            .SelectMany(child => child.Kind == ActionRollbackPlanKind.Sequence
                ? child.Children
                : [child])
            .Where(child => child.Kind != ActionRollbackPlanKind.Identity)
            .ToImmutableArray();
        return rollbackOrder.Length switch
        {
            0 => RollbackIdentity(subject),
            1 => rollbackOrder[0],
            _ => new ActionRollbackPlan(
                ActionRollbackPlanKind.Sequence,
                subject,
                null,
                rollbackOrder),
        };
    }

    /// <summary>
    /// Derives parallel rollback without imposing a sequential order on independent branches.
    /// </summary>
    public static ActionRollbackPlan DeriveParallelRollbackPlan(
        ActionSubject subject,
        IEnumerable<ActionRollbackPlan> completedForwardBranches)
    {
        ArgumentNullException.ThrowIfNull(subject);
        var branches = MaterializeRollbackChildren(subject, completedForwardBranches)
            .Where(child => child.Kind != ActionRollbackPlanKind.Identity)
            .ToImmutableArray();
        var interference = FindParallelRollbackInterference(branches);
        if (interference is not null)
        {
            throw new ArgumentException(
                interference,
                nameof(completedForwardBranches));
        }

        return branches.IsEmpty
            ? RollbackIdentity(subject)
            : new ActionRollbackPlan(
                ActionRollbackPlanKind.Parallel,
                subject,
                null,
                branches);
    }

    /// <summary>Gets the resources with write/write or write/read interference between two action footprints.</summary>
    /// <param name="leftWrites">The left action's write frame.</param>
    /// <param name="leftReads">The left action's read footprint.</param>
    /// <param name="rightWrites">The right action's write frame.</param>
    /// <param name="rightReads">The right action's read footprint.</param>
    /// <returns>The distinct conflicting resources. An empty frame means the actions are partitionable.</returns>
    public static ActionFrame FindPartitionConflicts(
        ActionFrame leftWrites,
        ActionFrame leftReads,
        ActionFrame rightWrites,
        ActionFrame rightReads)
    {
        ArgumentNullException.ThrowIfNull(leftWrites);
        ArgumentNullException.ThrowIfNull(leftReads);
        ArgumentNullException.ThrowIfNull(rightWrites);
        ArgumentNullException.ThrowIfNull(rightReads);

        return new ActionFrame(ActionFrameConflicts.Find(
            leftWrites.Resources,
            leftReads.Resources,
            rightWrites.Resources,
            rightReads.Resources).Select(static conflict => conflict.Resource));
    }

    private static string? FindParallelRollbackInterference(
        ImmutableArray<ActionRollbackPlan> branches)
    {
        var conflicts = new List<(
            ActionResource Resource,
            bool IsWriteWrite,
            int WriterIndex,
            int OtherIndex)>();
        for (var leftIndex = 0; leftIndex < branches.Length; leftIndex++)
        {
            var left = branches[leftIndex];
            for (var rightIndex = leftIndex + 1; rightIndex < branches.Length; rightIndex++)
            {
                AppendPairRollbackConflicts(conflicts, left, leftIndex, branches[rightIndex], rightIndex);
            }
        }

        if (conflicts.Count == 0)
        {
            return null;
        }

        var conflict = conflicts
            .OrderBy(static item => item.Resource.Kind)
            .ThenBy(static item => item.Resource.Name, StringComparer.Ordinal)
            .ThenBy(static item => item.IsWriteWrite ? 0 : 1)
            .ThenBy(static item => item.WriterIndex)
            .ThenBy(static item => item.OtherIndex)
            .First();
        return conflict.IsWriteWrite
            ? "Parallel rollback branches must have pairwise-disjoint frames; resource "
                + $"'{conflict.Resource.Kind}:{conflict.Resource.Name}' is written during rollback by more than one branch."
            : "Parallel rollback branches must be noninterfering; resource "
                + $"'{conflict.Resource.Kind}:{conflict.Resource.Name}' is written during rollback by branch "
                + $"{conflict.WriterIndex} and read by branch {conflict.OtherIndex}.";
    }

    private static void AppendPairRollbackConflicts(
        List<(ActionResource Resource, bool IsWriteWrite, int WriterIndex, int OtherIndex)> conflicts,
        ActionRollbackPlan left,
        int leftIndex,
        ActionRollbackPlan right,
        int rightIndex)
    {
        var found = ActionFrameConflicts.Find(
            left.Frame.Resources,
            left.ReadFootprint.Resources,
            right.Frame.Resources,
            right.ReadFootprint.Resources);
        foreach (var conflict in found)
        {
            var writerIndex = conflict.LeftIsWriter ? leftIndex : rightIndex;
            var otherIndex = conflict.LeftIsWriter ? rightIndex : leftIndex;
            conflicts.Add((conflict.Resource, conflict.IsWriteWrite, writerIndex, otherIndex));
        }
    }

    /// <summary>Preserves a nested compensation boundary around a derived body plan.</summary>
    public static ActionRollbackPlan DeriveScopedRollbackPlan(ActionRollbackPlan completedBody)
    {
        ArgumentNullException.ThrowIfNull(completedBody);
        return new ActionRollbackPlan(
            ActionRollbackPlanKind.Scope,
            completedBody.Subject,
            null,
            [completedBody]);
    }

    private static ActionSubject GetSubject(ActionCompositionOperand operand)
    {
        if (operand.Action is not null)
        {
            return operand.Action.Subject;
        }

        if (operand.Composite is not null)
        {
            return operand.Composite.Subject;
        }

        return operand.IdentitySubject
            ?? throw new InvalidOperationException("Unknown composition operand variant.");
    }

    private static ActionCompositionAnalysis Invalid(string message) => new(
        ActionCompositionAnalysisStatus.Invalid,
        null,
        [],
        [message]);

    private static ActionInverseAnalysis InverseResult(
        ActionInverseAnalysisStatus status,
        ActionDescriptor forwardAction,
        ActionDescriptor? authoredInverse,
        ActionInverseContract? derivedContract,
        ActionInverseObligation obligation,
        string message) => new(
            status,
            forwardAction,
            authoredInverse,
            derivedContract,
            [new ActionInverseFailure(obligation, message)],
            usesIdentityInverse: false);

    private static bool TryResolveAuthority(
        ActionDescriptor action,
        AuthorityLattice authorityLattice,
        out AuthorityRequirement? authority,
        out string? failure)
    {
        try
        {
            authority = action.RequiredAuthority is null
                ? authorityLattice.Join([])
                : authorityLattice.Join(action.RequiredAuthority);
            failure = null;
            return true;
        }
        catch (Exception exception) when (exception is KeyNotFoundException or ArgumentException)
        {
            authority = null;
            failure = exception.Message;
            return false;
        }
    }

    private static bool AuthoritiesEqual(
        AuthorityRequirement left,
        AuthorityRequirement right,
        AuthorityLattice authorityLattice) =>
        authorityLattice.IsAtMost(left, right)
        && authorityLattice.IsAtMost(right, left);

    private static string FormatFrame(ActionFrame frame) => string.Join(
        ", ",
        frame.Resources.Select(resource => $"{resource.Kind}:{resource.Name}"));

    private static IReadOnlyList<ActionResource> FilterNonNullResources(IReadOnlyList<ActionResource> resources)
    {
        for (var i = 0; i < resources.Count; i++)
        {
            if (resources[i] is null)
            {
                return CopyNonNullResources(resources);
            }
        }

        return resources;
    }

    private static List<ActionResource> CopyNonNullResources(IReadOnlyList<ActionResource> resources)
    {
        var filtered = new List<ActionResource>(resources.Count);
        for (var j = 0; j < resources.Count; j++)
        {
            if (resources[j] is not null)
            {
                filtered.Add(resources[j]);
            }
        }

        return filtered;
    }

    private static ActionRefinementAnalysis CompleteClosedRefinement(
        ActionCalculusProofKernel.ProofSession session,
        ActionDescriptor specification,
        ActionSubject implementationSubject,
        int specRequirementId,
        int specDeclaredGuaranteeId,
        int implRequirementId,
        int implGuaranteeId,
        AuthorityRequirement implementationAuthority,
        ActionFrame implementationFrame,
        AuthorityLattice authorityLattice,
        CancellationToken cancellationToken)
    {
        List<ActionRefinementFailure>? failures = null;
        var hasInvalidObligation = false;
        var hasRefutedObligation = false;
        var hasOpaqueObligation = false;

        if (!specification.Subject.Equals(implementationSubject))
        {
            (failures ??= new List<ActionRefinementFailure>()).Add(new ActionRefinementFailure(
                ActionRefinementObligation.Subject,
                $"Implementation subject '{implementationSubject}' does not match specification subject "
                + $"'{specification.Subject}'."));
            hasRefutedObligation = true;
        }

        AddKernelRefinementImplicationFailure(
            ref failures,
            ActionRefinementObligation.Requirements,
            session.Implies(specRequirementId, implRequirementId, cancellationToken),
            "The specification requirement does not imply the implementation requirement.",
            ref hasInvalidObligation,
            ref hasRefutedObligation,
            ref hasOpaqueObligation);

        AddKernelRefinementImplicationFailure(
            ref failures,
            ActionRefinementObligation.Guarantees,
            session.Implies(implGuaranteeId, specDeclaredGuaranteeId, cancellationToken),
            "The implementation guarantee does not imply the specification guarantee.",
            ref hasInvalidObligation,
            ref hasRefutedObligation,
            ref hasOpaqueObligation);

        CheckClosedRefinementAuthority(
            specification,
            implementationAuthority,
            authorityLattice,
            ref failures,
            ref hasInvalidObligation,
            ref hasRefutedObligation);

        var specificationFrame = new ActionFrame(specification.TouchedResources);
        List<ActionResource>? outsideFrame = null;
        var implResources = implementationFrame.Resources;
        for (var i = 0; i < implResources.Length; i++)
        {
            if (!specificationFrame.Contains(implResources[i]))
            {
                (outsideFrame ??= new List<ActionResource>()).Add(implResources[i]);
            }
        }

        if (outsideFrame is { Count: > 0 })
        {
            (failures ??= new List<ActionRefinementFailure>()).Add(new ActionRefinementFailure(
                ActionRefinementObligation.Frame,
                "The implementation writes outside the specification frame: "
                + string.Join(", ", outsideFrame.Select(static resource => $"{resource.Kind}:{resource.Name}"))
                + "."));
            hasRefutedObligation = true;
        }

        return new ActionRefinementAnalysis(
            ResolveRefinementStatus(hasInvalidObligation, hasRefutedObligation, hasOpaqueObligation),
            failures is null ? [] : failures);
    }

    private static void AddKernelRefinementImplicationFailure(
        ref List<ActionRefinementFailure>? failures,
        ActionRefinementObligation obligation,
        ActionCalculusProofKernel.KernelDecision decision,
        string fallbackMessage,
        ref bool hasInvalidObligation,
        ref bool hasRefutedObligation,
        ref bool hasOpaqueObligation)
    {
#if NET11_0_OR_GREATER
        switch (decision)
        {
            case ActionCalculusProofKernel.UnsatisfiableDecision:
                return;
            case ActionCalculusProofKernel.SatisfiableDecision satDecision:
                (failures ??= new List<ActionRefinementFailure>()).Add(new ActionRefinementFailure(
                    obligation,
                    fallbackMessage,
                    ToCounterexample(satDecision.Witness)));
                hasRefutedObligation = true;
                break;
            case ActionCalculusProofKernel.OpaqueDecision opaqueDecision:
                (failures ??= new List<ActionRefinementFailure>()).Add(new ActionRefinementFailure(
                    obligation,
                    opaqueDecision.Reason ?? "The implication could not be decided.",
                    ToCounterexample(opaqueDecision.Witness)));
                hasOpaqueObligation = true;
                break;
            case ActionCalculusProofKernel.InvalidDecision invalidDecision:
                (failures ??= new List<ActionRefinementFailure>()).Add(new ActionRefinementFailure(
                    obligation,
                    invalidDecision.Reason ?? "The implication could not be decided.",
                    ToCounterexample(invalidDecision.Witness)));
                hasInvalidObligation = true;
                break;
        }
#else
        if (decision.Kind == LogicDecisionKind.Unsatisfiable)
        {
            return;
        }

        (failures ??= new List<ActionRefinementFailure>()).Add(new ActionRefinementFailure(
            obligation,
            decision.Kind == LogicDecisionKind.Satisfiable
                ? fallbackMessage
                : decision.Reason ?? "The implication could not be decided.",
            ToCounterexample(decision.Witness)));
        switch (decision.Kind)
        {
            case LogicDecisionKind.Satisfiable:
                hasRefutedObligation = true;
                break;
            case LogicDecisionKind.Opaque:
                hasOpaqueObligation = true;
                break;
            default:
                hasInvalidObligation = true;
                break;
        }
#endif
    }

    private static void AddKernelEquivalenceFailures(
        ActionCalculusProofKernel.ProofSession session,
        ICollection<ActionInverseFailure> failures,
        ActionInverseObligation obligation,
        int derivedId,
        int authoredId,
        string derivedToAuthoredMessage,
        string authoredToDerivedMessage,
        CancellationToken cancellationToken,
        ref bool hasInvalid,
        ref bool hasRefuted,
        ref bool hasOpaque)
    {
        AddKernelInverseImplicationFailure(
            failures,
            obligation,
            session.Implies(derivedId, authoredId, cancellationToken),
            derivedToAuthoredMessage,
            ref hasInvalid,
            ref hasRefuted,
            ref hasOpaque);
        AddKernelInverseImplicationFailure(
            failures,
            obligation,
            session.Implies(authoredId, derivedId, cancellationToken),
            authoredToDerivedMessage,
            ref hasInvalid,
            ref hasRefuted,
            ref hasOpaque);
    }

    private static void AddKernelInverseImplicationFailure(
        ICollection<ActionInverseFailure> failures,
        ActionInverseObligation obligation,
        ActionCalculusProofKernel.KernelDecision decision,
        string refutationMessage,
        ref bool hasInvalid,
        ref bool hasRefuted,
        ref bool hasOpaque)
    {
#if NET11_0_OR_GREATER
        switch (decision)
        {
            case ActionCalculusProofKernel.UnsatisfiableDecision:
                return;
            case ActionCalculusProofKernel.SatisfiableDecision satDecision:
                failures.Add(new ActionInverseFailure(
                    obligation,
                    refutationMessage,
                    ToCounterexample(satDecision.Witness)));
                hasRefuted = true;
                break;
            case ActionCalculusProofKernel.OpaqueDecision opaqueDecision:
                failures.Add(new ActionInverseFailure(
                    obligation,
                    opaqueDecision.Reason ?? "The inverse equivalence could not be decided.",
                    ToCounterexample(opaqueDecision.Witness)));
                hasOpaque = true;
                break;
            case ActionCalculusProofKernel.InvalidDecision invalidDecision:
                failures.Add(new ActionInverseFailure(
                    obligation,
                    invalidDecision.Reason ?? "The inverse equivalence could not be decided.",
                    ToCounterexample(invalidDecision.Witness)));
                hasInvalid = true;
                break;
        }
#else
        if (decision.Kind == LogicDecisionKind.Unsatisfiable)
        {
            return;
        }

        failures.Add(new ActionInverseFailure(
            obligation,
            decision.Kind == LogicDecisionKind.Satisfiable
                ? refutationMessage
                : decision.Reason ?? "The inverse equivalence could not be decided.",
            ToCounterexample(decision.Witness)));
        switch (decision.Kind)
        {
            case LogicDecisionKind.Satisfiable:
                hasRefuted = true;
                break;
            case LogicDecisionKind.Opaque:
                hasOpaque = true;
                break;
            default:
                hasInvalid = true;
                break;
        }
#endif
    }

    private static ImmutableArray<ActionCounterexampleFact> ToCounterexample(
        ImmutableArray<KeyValuePair<string, string>> witness)
    {
        if (witness.IsEmpty)
        {
            return ImmutableArray<ActionCounterexampleFact>.Empty;
        }

        var builder = ImmutableArray.CreateBuilder<ActionCounterexampleFact>(witness.Length);
        for (var i = 0; i < witness.Length; i++)
        {
            builder.Add(new ActionCounterexampleFact(witness[i].Key, witness[i].Value));
        }

        return builder.MoveToImmutable();
    }

    private static ImmutableArray<ActionRollbackPlan> MaterializeRollbackChildren(
        ActionSubject subject,
        IEnumerable<ActionRollbackPlan> children)
    {
        ArgumentNullException.ThrowIfNull(children);
        var materialized = children.ToImmutableArray();
        if (materialized.Any(child => child is null))
        {
            throw new ArgumentException(
                "Rollback plan children cannot contain null entries.",
                nameof(children));
        }

        var foreign = materialized.FirstOrDefault(child => !subject.Equals(child.Subject));
        if (foreign is not null)
        {
            throw new ArgumentException(
                $"Rollback composition is restricted to one subject: '{subject}' and "
                + $"'{foreign.Subject}' do not match.",
                nameof(children));
        }

        return materialized;
    }

    private static ActionRefinementAnalysis AnalyzeRefinement(
        ActionDescriptor specification,
        ActionSubject implementationSubject,
        ActionPredicate implementationRequirement,
        ActionPredicate? implementationGuarantee,
        AuthorityRequirement implementationAuthority,
        ActionFrame implementationFrame,
        ActionContractVerificationStatus implementationStatus,
        string? implementationFailure,
        AuthorityLattice authorityLattice,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(specification);
        ArgumentNullException.ThrowIfNull(implementationSubject);
        ArgumentNullException.ThrowIfNull(implementationRequirement);
        ArgumentNullException.ThrowIfNull(implementationAuthority);
        ArgumentNullException.ThrowIfNull(implementationFrame);
        ArgumentNullException.ThrowIfNull(authorityLattice);
        cancellationToken.ThrowIfCancellationRequested();

        var specificationProof = ActionContractProofEngine.Analyze(specification, cancellationToken);
        if (specificationProof.Kind == ActionContractProofKind.Invalid)
        {
            return RefinementResult(
                ActionRefinementStatus.Invalid,
                ActionRefinementObligation.SpecificationContract,
                specificationProof.Reason ?? "The specification contract is invalid.");
        }

        if (implementationStatus == ActionContractVerificationStatus.Refuted)
        {
            return RefinementResult(
                ActionRefinementStatus.Invalid,
                ActionRefinementObligation.ImplementationContract,
                implementationFailure ?? "The implementation contract is invalid or refuted.");
        }

        if (!Enum.IsDefined(implementationStatus))
        {
            return RefinementResult(
                ActionRefinementStatus.Invalid,
                ActionRefinementObligation.ImplementationContract,
                $"The implementation contract has unknown verification status '{implementationStatus}'.");
        }

        var failures = ImmutableArray.CreateBuilder<ActionRefinementFailure>();
        var hasInvalidObligation = false;
        var hasRefutedObligation = false;
        var hasOpaqueObligation = false;
        if (implementationStatus == ActionContractVerificationStatus.PartiallyVerified)
        {
            failures.Add(new ActionRefinementFailure(
                ActionRefinementObligation.ImplementationContract,
                "A custom predicate leaves part of the implementation contract runtime-only."));
            hasOpaqueObligation = true;
        }

        if (!specification.Subject.Equals(implementationSubject))
        {
            failures.Add(new ActionRefinementFailure(
                ActionRefinementObligation.Subject,
                $"Implementation subject '{implementationSubject}' does not match specification subject "
                + $"'{specification.Subject}'."));
            hasRefutedObligation = true;
        }

        var adapter = new ActionPredicateLogicAdapter();
        var implementationRequirementFormula = adapter.ToLogic(
            implementationRequirement,
            cancellationToken);
        if (specificationProof.RequirementFormula.ContainsOpaque
            || implementationRequirementFormula.ContainsOpaque)
        {
            failures.Add(new ActionRefinementFailure(
                ActionRefinementObligation.Requirements,
                "A custom predicate prevents a complete requirements-refinement proof."));
            hasOpaqueObligation = true;
        }
        else
        {
            AddImplicationFailure(
                failures,
                ActionRefinementObligation.Requirements,
                FiniteDomainSolver.Implies(
                    specificationProof.RequirementFormula,
                    implementationRequirementFormula,
                    cancellationToken),
                "The specification requirement does not imply the implementation requirement.",
                ref hasInvalidObligation,
                ref hasRefutedObligation,
                ref hasOpaqueObligation);
        }

        if (implementationGuarantee is null
            || specificationProof.DeclaredGuaranteeFormula.ContainsOpaque)
        {
            failures.Add(new ActionRefinementFailure(
                ActionRefinementObligation.Guarantees,
                "A custom predicate prevents a complete guarantees-refinement proof."));
            hasOpaqueObligation = true;
        }
        else
        {
            var implementationGuaranteeFormula = adapter.ToLogic(
                implementationGuarantee,
                cancellationToken);
            if (implementationGuaranteeFormula.ContainsOpaque)
            {
                failures.Add(new ActionRefinementFailure(
                    ActionRefinementObligation.Guarantees,
                    "A custom predicate prevents a complete guarantees-refinement proof."));
                hasOpaqueObligation = true;
            }
            else
            {
                AddImplicationFailure(
                    failures,
                    ActionRefinementObligation.Guarantees,
                    FiniteDomainSolver.Implies(
                        implementationGuaranteeFormula,
                        specificationProof.DeclaredGuaranteeFormula,
                        cancellationToken),
                    "The implementation guarantee does not imply the specification guarantee.",
                    ref hasInvalidObligation,
                    ref hasRefutedObligation,
                    ref hasOpaqueObligation);
            }
        }

        CheckFallbackRefinementAuthority(
            specification,
            implementationAuthority,
            authorityLattice,
            failures,
            ref hasInvalidObligation,
            ref hasRefutedObligation);

        var specificationFrame = new ActionFrame(specification.TouchedResources);
        var outsideFrame = implementationFrame.Resources
            .Where(resource => !specificationFrame.Contains(resource))
            .ToArray();
        if (outsideFrame.Length != 0)
        {
            failures.Add(new ActionRefinementFailure(
                ActionRefinementObligation.Frame,
                "The implementation writes outside the specification frame: "
                + string.Join(", ", outsideFrame.Select(resource => $"{resource.Kind}:{resource.Name}"))
                + "."));
            hasRefutedObligation = true;
        }

        return new ActionRefinementAnalysis(
            ResolveRefinementStatus(hasInvalidObligation, hasRefutedObligation, hasOpaqueObligation),
            failures);
    }

    private static ActionInverseAnalysisStatus ResolveInverseStatus(
        bool hasInvalid,
        bool hasRefuted,
        bool hasOpaque)
    {
        if (hasInvalid)
        {
            return ActionInverseAnalysisStatus.Invalid;
        }

        if (hasRefuted)
        {
            return ActionInverseAnalysisStatus.Refuted;
        }

        return hasOpaque
            ? ActionInverseAnalysisStatus.Opaque
            : ActionInverseAnalysisStatus.Proven;
    }

    private static ActionContractVerificationStatus ResolveVerificationStatus(
        bool hasErrors,
        bool hasOpaque)
    {
        if (hasErrors)
        {
            return ActionContractVerificationStatus.Refuted;
        }

        return hasOpaque
            ? ActionContractVerificationStatus.PartiallyVerified
            : ActionContractVerificationStatus.Proven;
    }

    private static ActionRefinementStatus ResolveRefinementStatus(
        bool hasInvalidObligation,
        bool hasRefutedObligation,
        bool hasOpaqueObligation)
    {
        if (hasInvalidObligation)
        {
            return ActionRefinementStatus.Invalid;
        }

        if (hasRefutedObligation)
        {
            return ActionRefinementStatus.Refuted;
        }

        return hasOpaqueObligation
            ? ActionRefinementStatus.Opaque
            : ActionRefinementStatus.Proven;
    }

    private static bool TryJoinRequiredAuthorities(
        AuthorityLattice authorityLattice,
        List<string>? requiredAuthorities,
        out AuthorityRequirement? requiredAuthority,
        out string errorMessage)
    {
        try
        {
            requiredAuthority = JoinRequiredAuthorities(authorityLattice, requiredAuthorities);
            errorMessage = string.Empty;
            return true;
        }
        catch (KeyNotFoundException exception)
        {
            requiredAuthority = null;
            errorMessage = exception.Message;
            return false;
        }
    }

    private static AuthorityRequirement JoinRequiredAuthorities(
        AuthorityLattice authorityLattice,
        List<string>? requiredAuthorities)
    {
        if (requiredAuthorities is null)
        {
            return authorityLattice.Join([]);
        }

        for (var i = 0; i < requiredAuthorities.Count; i++)
        {
            _ = authorityLattice.Resolve(requiredAuthorities[i]);
        }

        return authorityLattice.Join(requiredAuthorities);
    }

    private static void CheckClosedRefinementAuthority(
        ActionDescriptor specification,
        AuthorityRequirement implementationAuthority,
        AuthorityLattice authorityLattice,
        ref List<ActionRefinementFailure>? failures,
        ref bool hasInvalidObligation,
        ref bool hasRefutedObligation)
    {
        AuthorityRequirement specificationAuthority;
        try
        {
            specificationAuthority = specification.RequiredAuthority is null
                ? authorityLattice.Join([])
                : authorityLattice.Join(specification.RequiredAuthority);
        }
        catch (Exception exception) when (exception is KeyNotFoundException or ArgumentException)
        {
            (failures ??= new List<ActionRefinementFailure>()).Add(new ActionRefinementFailure(
                ActionRefinementObligation.SpecificationContract,
                exception.Message));
            hasInvalidObligation = true;
            return;
        }

        try
        {
            if (authorityLattice.IsAtMost(implementationAuthority, specificationAuthority))
            {
                return;
            }

            (failures ??= new List<ActionRefinementFailure>()).Add(new ActionRefinementFailure(
                ActionRefinementObligation.Authority,
                "The implementation requires more authority than the specification permits."));
            hasRefutedObligation = true;
        }
        catch (ArgumentException exception)
        {
            (failures ??= new List<ActionRefinementFailure>()).Add(new ActionRefinementFailure(
                ActionRefinementObligation.ImplementationContract,
                exception.Message));
            hasInvalidObligation = true;
        }
    }

    private static void CheckFallbackRefinementAuthority(
        ActionDescriptor specification,
        AuthorityRequirement implementationAuthority,
        AuthorityLattice authorityLattice,
        ICollection<ActionRefinementFailure> failures,
        ref bool hasInvalidObligation,
        ref bool hasRefutedObligation)
    {
        AuthorityRequirement specificationAuthority;
        try
        {
            specificationAuthority = specification.RequiredAuthority is null
                ? authorityLattice.Join([])
                : authorityLattice.Join(specification.RequiredAuthority);
        }
        catch (Exception exception) when (exception is KeyNotFoundException or ArgumentException)
        {
            failures.Add(new ActionRefinementFailure(
                ActionRefinementObligation.SpecificationContract,
                exception.Message));
            hasInvalidObligation = true;
            return;
        }

        try
        {
            if (authorityLattice.IsAtMost(implementationAuthority, specificationAuthority))
            {
                return;
            }

            failures.Add(new ActionRefinementFailure(
                ActionRefinementObligation.Authority,
                "The implementation requires more authority than the specification permits."));
            hasRefutedObligation = true;
        }
        catch (ArgumentException exception)
        {
            failures.Add(new ActionRefinementFailure(
                ActionRefinementObligation.ImplementationContract,
                exception.Message));
            hasInvalidObligation = true;
        }
    }

    private static ActionRefinementAnalysis RefinementResult(
        ActionRefinementStatus status,
        ActionRefinementObligation obligation,
        string message) => new(
            status,
            [new ActionRefinementFailure(obligation, message)]);

    private static void AddImplicationFailure(
        ICollection<ActionRefinementFailure> failures,
        ActionRefinementObligation obligation,
        LogicDecision decision,
        string fallbackMessage,
        ref bool hasInvalidObligation,
        ref bool hasRefutedObligation,
        ref bool hasOpaqueObligation)
    {
        if (decision.Kind == LogicDecisionKind.Unsatisfiable)
        {
            return;
        }

        failures.Add(new ActionRefinementFailure(
            obligation,
            decision.Kind == LogicDecisionKind.Satisfiable
                ? fallbackMessage
                : decision.Reason ?? "The implication could not be decided.",
            decision.Witness.Select(pair => new ActionCounterexampleFact(pair.Key, pair.Value))));
        switch (decision.Kind)
        {
            case LogicDecisionKind.Satisfiable:
                hasRefutedObligation = true;
                break;
            case LogicDecisionKind.Opaque:
                hasOpaqueObligation = true;
                break;
            default:
                hasInvalidObligation = true;
                break;
        }
    }

    private static string IllegalSeamMessage(
        ActionDescriptor upstream,
        ActionDescriptor downstream,
        ImmutableArray<ActionCounterexampleFact> facts)
    {
        var witness = facts.IsEmpty
            ? "<empty state>"
            : string.Join(", ", facts.Select(fact => $"{fact.Resource}={fact.Value}"));
        return $"Illegal action seam '{upstream.Subject}/{upstream.Name}' -> "
            + $"'{downstream.Subject}/{downstream.Name}'; counterexample: {witness}.";
    }
}
