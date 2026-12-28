using System.Reflection;
using System.Runtime.CompilerServices;

using Bifrost.Ontology.Descriptors;

namespace Bifrost.Ontology.Tests.Descriptors;

public sealed class ActionCalculusP15Tests
{
    private static readonly ActionSubject Subject = new("p15", "Item");
    private static readonly AuthorityLattice EmptyLattice = new([], []);

    [Test]
    public async Task PublicSurface_NeverExposesCSharp15UnionOrClosedTypes()
    {
        var assembly = typeof(ActionCalculus).Assembly;
        foreach (var type in assembly.GetExportedTypes())
        {
            var attrs = type.GetCustomAttributesData();
            bool hasUnionOrClosed = attrs.Any(a =>
                a.AttributeType.FullName == "System.Runtime.CompilerServices.UnionAttribute" ||
                a.AttributeType.FullName == "System.Runtime.CompilerServices.IsClosedTypeAttribute");
            await Assert.That(hasUnionOrClosed).IsFalse();
        }
    }

#if NET11_0_OR_GREATER
    [Test]
    public async Task Net11_InternalProofAndSolverTypes_EmitUnionMetadata()
    {
        const string kernelTypeName = "Bifrost.Ontology.Descriptors.ActionCalculusProofKernel";
        var kernelType = typeof(ActionCalculus).Assembly.GetType(kernelTypeName)
            ?? throw new TypeLoadException($"Could not load {kernelTypeName}.");
        var proofType = kernelType.GetNestedType("KernelActionProof", BindingFlags.NonPublic)
            ?? throw new MissingMemberException(kernelType.FullName, "KernelActionProof");
        var decisionType = kernelType.GetNestedType("KernelDecision", BindingFlags.NonPublic)
            ?? throw new MissingMemberException(kernelType.FullName, "KernelDecision");
        var solverType = kernelType.GetNestedType("CdclSolver", BindingFlags.NonPublic)
            ?? throw new MissingMemberException(kernelType.FullName, "CdclSolver");
        var conflictType = kernelType.GetNestedType("SolverConflict", BindingFlags.NonPublic)
            ?? throw new MissingMemberException(kernelType.FullName, "SolverConflict");

        await Assert.That(HasUnionAttribute(proofType)).IsTrue();
        await Assert.That(HasUnionAttribute(decisionType)).IsTrue();
        await Assert.That(HasUnionAttribute(conflictType)).IsTrue();
        await Assert.That(proofType.IsPublic).IsFalse();
        await Assert.That(decisionType.IsPublic).IsFalse();
        await Assert.That(conflictType.IsPublic).IsFalse();
        await Assert.That(solverType).IsNotNull();
    }

    private static bool HasUnionAttribute(Type type) =>
        type.GetCustomAttributesData().Any(a => a.AttributeType == typeof(UnionAttribute));
#endif

    [Test]
    public async Task ActionCalculus_CoversClosedOpaqueInvalidAndCdclConflicts()
    {
        var xRef = new PredicatePropertyReference("X", PredicateScalarKind.Integer);
        var yRef = new PredicatePropertyReference("Y", PredicateScalarKind.Integer);
        var xProp = ActionPredicate.Property(xRef, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(1));
        var xTwo = ActionPredicate.Property(xRef, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(2));
        var yProp = ActionPredicate.Property(yRef, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(1));

        var closed = new ActionDescriptor(Subject, "set-x", "set-x")
        {
            Preconditions = [new ActionPrecondition(ActionPredicate.True, "always")],
            Ensures = [new ActionGuarantee(xProp)],
            TouchedResources = [ActionResource.Property("X")],
        };

        var opaque = new ActionDescriptor(Subject, "custom-op", "custom-op")
        {
            Preconditions = [new ActionPrecondition(ActionPredicate.Custom("ext-rule"), "custom")],
            Ensures = [new ActionGuarantee(ActionPredicate.True)],
        };

        var invalid = new ActionDescriptor(Subject, "contradict", "contradict")
        {
            Preconditions = [new ActionPrecondition(ActionPredicate.All(xProp, xTwo), "impossible")],
            Ensures = [new ActionGuarantee(ActionPredicate.True)],
        };

        var refutingDownstream = new ActionDescriptor(Subject, "need-y", "need-y")
        {
            Preconditions = [new ActionPrecondition(yProp, "needs-y")],
        };

        var provenDownstream = new ActionDescriptor(Subject, "need-x", "need-x")
        {
            Preconditions = [new ActionPrecondition(xProp, "needs-x")],
        };

        var seqProven = ActionCalculus.AnalyzeSequential(EmptyLattice, closed, provenDownstream);
        var seqRefuted = ActionCalculus.AnalyzeSequential(EmptyLattice, closed, refutingDownstream);
        var seqOpaque = ActionCalculus.AnalyzeSequential(EmptyLattice, closed, opaque);
        var seqInvalid = ActionCalculus.AnalyzeSequential(EmptyLattice, invalid, provenDownstream);

        await Assert.That(seqProven.Status).IsEqualTo(ActionCompositionAnalysisStatus.Proven);
        await Assert.That(seqRefuted.Status).IsEqualTo(ActionCompositionAnalysisStatus.Refuted);
        await Assert.That(seqOpaque.Status).IsEqualTo(ActionCompositionAnalysisStatus.PartiallyVerified);
        await Assert.That(seqInvalid.Status).IsEqualTo(ActionCompositionAnalysisStatus.Invalid);

        var invOpaque = ActionCalculus.AnalyzeInverse(opaque, EmptyLattice);
        var invInvalid = ActionCalculus.AnalyzeInverse(invalid, EmptyLattice);
        var invMissing = ActionCalculus.AnalyzeInverse(closed, EmptyLattice);

        await Assert.That(invOpaque.Status).IsEqualTo(ActionInverseAnalysisStatus.Opaque);
        await Assert.That(invInvalid.Status).IsEqualTo(ActionInverseAnalysisStatus.Invalid);
        await Assert.That(invMissing.Status).IsEqualTo(ActionInverseAnalysisStatus.Missing);

        var refInvalid = ActionCalculus.AnalyzeRefinement(invalid, closed, EmptyLattice);
        var refRefuted = ActionCalculus.AnalyzeRefinement(refutingDownstream, closed, EmptyLattice);
        await Assert.That(refInvalid.Status).IsEqualTo(ActionRefinementStatus.Invalid);
        await Assert.That(refRefuted.Status).IsEqualTo(ActionRefinementStatus.Refuted);
    }

    [Test]
    public async Task CdclSolver_ClauseAndBinaryConflicts_ProduceDeterministicUnsat()
    {
        var clauses = new List<ActionPredicate>();
        for (int p = 0; p < 4; p++)
        {
            var propRef = new PredicatePropertyReference($"P{p}", PredicateScalarKind.Integer);
            clauses.Add(ActionPredicate.Any(
                ActionPredicate.Property(propRef, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(0)),
                ActionPredicate.Property(propRef, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(1)),
                ActionPredicate.Property(propRef, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(2))));
        }

        for (int a = 0; a < 4; a++)
        {
            CollectClauses(clauses, a);
        }

        var unsatAction = new ActionDescriptor(Subject, "php-4-3", "php-4-3")
        {
            Preconditions = [new ActionPrecondition(ActionPredicate.All([.. clauses]), "unsat-php")],
        };

        var analysis = ActionCalculus.AnalyzeInverse(unsatAction, EmptyLattice);
        await Assert.That(analysis.Status).IsEqualTo(ActionInverseAnalysisStatus.Invalid);

        static void CollectClauses(List<ActionPredicate> clauses, int a)
        {
            var aRef = new PredicatePropertyReference($"P{a}", PredicateScalarKind.Integer);
            for (int b = a + 1; b < 4; b++)
            {
                var bRef = new PredicatePropertyReference($"P{b}", PredicateScalarKind.Integer);
                for (int v = 0; v < 3; v++)
                {
                    clauses.Add(ActionPredicate.Not(ActionPredicate.All(
                        ActionPredicate.Property(aRef, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(v)),
                        ActionPredicate.Property(bRef, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(v)))));
                }
            }
        }
    }
}
