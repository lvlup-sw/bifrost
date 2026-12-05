namespace Strategos.Durable.Workflow.Recovery;

/// <summary>An exact outcome backed by an independent receipt or destination fence.</summary>
public enum RecoveryEvidenceDisposition
{
    /// <summary>An independently witnessed commit or destination application.</summary>
    Applied,

    /// <summary>Authoritative exclusion, including stale-request protection where applicable.</summary>
    Excluded,

    /// <summary>No safe conclusion was established.</summary>
    Uncertain,
}

/// <summary>One authoritative enumeration of accepted activity across the rewind interval.</summary>
public sealed record RecoveryEnumeration(string Authority, DateTimeOffset After, DateTimeOffset Through, bool Complete);

/// <summary>An original ingress or protected write and its independently reconciled outcome.</summary>
public sealed record RecoveryMutationEvidence(Guid OperationId, string ReceiptId, RecoveryEvidenceDisposition Disposition,
    bool MatchedInRestoredState, Guid? PermitId = null, RecoveryMutation? Mutation = null);

/// <summary>An exact external effect below one original operation.</summary>
public sealed record RecoveryEffectEvidence(Guid EffectId, Guid OperationId, string Destination, string PayloadDigest,
    DateTimeOffset? FirstSendAt, DateTimeOffset? OriginalHorizon, string ProofId,
    RecoveryEvidenceDisposition Disposition, DateTimeOffset? ExclusionProtectedThrough, bool MatchedInRestoredState);

/// <summary>Independent per-scope rewind evidence and matching restored outcomes.</summary>
public sealed record RecoveryScopeEvidence(RecoveryEpoch Epoch, RecoveryScope Scope, string EvidenceId, string RestorePointId, DateTimeOffset RestorePoint,
    DateTimeOffset ObservedThrough, IReadOnlyList<string> RequiredDestinations, IReadOnlyList<RecoveryEnumeration> Enumerations,
    IReadOnlyList<RecoveryMutationEvidence> Mutations, IReadOnlyList<RecoveryEffectEvidence> Effects);

/// <summary>Supplies exact evidence from provider authorities plus the checked results from the restored workload.</summary>
public interface IRecoveryReconciliationAuthority
{
    /// <summary>Reads complete, independently retained inventories for the original scope and cutoff.</summary>
    ValueTask<RecoveryScopeEvidence> ReadScopeAsync(RecoveryEpoch epoch, RecoveryScope scope, CancellationToken cancellationToken);
}

/// <summary>Per-scope result recorded by the recovery control database.</summary>
public sealed record RecoveryScopeReconciliation(RecoveryScope Scope, string EvidenceId, bool Cleared, IReadOnlyList<string> Reasons);

internal static class RuntimeRewindReconciliation
{
    internal static IReadOnlyList<string> Assess(RecoveryScopeEvidence evidence)
    {
        var reasons = new List<string>();
        if (evidence.RestorePoint.Offset != TimeSpan.Zero || evidence.ObservedThrough.Offset != TimeSpan.Zero
            || evidence.ObservedThrough < evidence.RestorePoint)
        {
            reasons.Add("The recovery interval has no verified UTC order.");
        }

        var required = new HashSet<string>(StringComparer.Ordinal) { "ingress", "workload" };
        foreach (string destination in evidence.RequiredDestinations)
        {
            if (string.IsNullOrWhiteSpace(destination) || !required.Add(destination))
            {
                reasons.Add("The required destination inventory is ambiguous.");
            }
        }

        foreach (string authority in required)
        {
            var sources = evidence.Enumerations.Where(item => item.Authority == authority).ToArray();
            if (sources.Length != 1 || !sources[0].Complete || sources[0].After.Offset != TimeSpan.Zero
                || sources[0].Through.Offset != TimeSpan.Zero || sources[0].After > evidence.RestorePoint
                || sources[0].Through < evidence.ObservedThrough)
            {
                reasons.Add("An independent authority could not enumerate the complete rewind interval.");
            }
        }

        var operations = new HashSet<Guid>();
        var identities = new HashSet<(Guid OperationId, Guid? PermitId)>();
        var permits = new HashSet<Guid>();
        foreach (var mutation in evidence.Mutations)
        {
            operations.Add(mutation.OperationId);
            if (mutation.OperationId == Guid.Empty || !identities.Add((mutation.OperationId, mutation.PermitId))
                || mutation.PermitId.HasValue != mutation.Mutation.HasValue
                || (mutation.PermitId is { } permit && (permit == Guid.Empty || !permits.Add(permit)
                    || !Enum.IsDefined(mutation.Mutation!.Value)))
                || string.IsNullOrWhiteSpace(mutation.ReceiptId) || !mutation.MatchedInRestoredState
                || mutation.Disposition is not (RecoveryEvidenceDisposition.Applied or RecoveryEvidenceDisposition.Excluded))
            {
                reasons.Add("An original operation has no unique reconciled receipt or exclusion.");
            }
        }

        var effects = new HashSet<Guid>();
        foreach (var effect in evidence.Effects)
        {
            if (effect.EffectId == Guid.Empty || !effects.Add(effect.EffectId) || effect.OperationId == Guid.Empty
                || !operations.Contains(effect.OperationId) || !evidence.RequiredDestinations.Contains(effect.Destination, StringComparer.Ordinal)
                || effect.PayloadDigest.Length != 64 || !effect.PayloadDigest.All(value => value is >= '0' and <= '9' or >= 'a' and <= 'f')
                || string.IsNullOrWhiteSpace(effect.ProofId) || !effect.MatchedInRestoredState || !PreservesOriginalHorizon(effect))
            {
                reasons.Add("An original effect lacks exact destination proof, identity or horizon.");
            }
        }

        return reasons.Distinct(StringComparer.Ordinal).ToArray();
    }

    private static bool PreservesOriginalHorizon(RecoveryEffectEvidence effect)
    {
        if (effect.FirstSendAt.HasValue != effect.OriginalHorizon.HasValue
            || (effect.FirstSendAt is { } first && (first.Offset != TimeSpan.Zero || effect.OriginalHorizon!.Value.Offset != TimeSpan.Zero
                || first > effect.OriginalHorizon.Value)))
        {
            return false;
        }

        return effect.Disposition switch
        {
            RecoveryEvidenceDisposition.Applied => effect.FirstSendAt is not null,
            RecoveryEvidenceDisposition.Excluded => effect.ExclusionProtectedThrough is { Offset: var offset } through
                && offset == TimeSpan.Zero && (effect.OriginalHorizon is null || through >= effect.OriginalHorizon.Value),
            _ => false,
        };
    }
}
