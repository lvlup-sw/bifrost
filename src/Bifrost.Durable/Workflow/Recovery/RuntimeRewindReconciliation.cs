namespace Bifrost.Durable.Workflow.Recovery;

/// <summary>An exact outcome backed by an independent receipt or destination fence.</summary>
[Bifrost.Conventions.ClosedOutcome]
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
        List<string>? reasons = null;
        if (evidence.RestorePoint.Offset != TimeSpan.Zero || evidence.ObservedThrough.Offset != TimeSpan.Zero
            || evidence.ObservedThrough < evidence.RestorePoint)
        {
            AddUniqueReason(ref reasons, "The recovery interval has no verified UTC order.");
        }

        int destCount = evidence.RequiredDestinations.Count;
        var required = new HashSet<string>(destCount + 2, StringComparer.Ordinal) { "ingress", "workload" };
        var requiredDestinations = new HashSet<string?>(destCount, StringComparer.Ordinal);
        for (int i = 0; i < destCount; i++)
        {
            string destination = evidence.RequiredDestinations[i];
            requiredDestinations.Add(destination);
            if (string.IsNullOrWhiteSpace(destination) || !required.Add(destination))
            {
                AddUniqueReason(ref reasons, "The required destination inventory is ambiguous.");
            }
        }

        int enumCount = evidence.Enumerations.Count;
        var enumerationsByAuthority = new Dictionary<string, (RecoveryEnumeration First, int Count)>(enumCount, StringComparer.Ordinal);
        for (int i = 0; i < enumCount; i++)
        {
            var item = evidence.Enumerations[i];
            if (item.Authority is null)
            {
                continue;
            }

            if (enumerationsByAuthority.TryGetValue(item.Authority, out var existing))
            {
                enumerationsByAuthority[item.Authority] = (existing.First, existing.Count + 1);
            }
            else
            {
                enumerationsByAuthority.Add(item.Authority, (item, 1));
            }
        }

        foreach (string authority in required)
        {
            if (!(!enumerationsByAuthority.TryGetValue(authority, out var matched)
                || matched.Count != 1
                || !matched.First.Complete
                || matched.First.After.Offset != TimeSpan.Zero
                || matched.First.Through.Offset != TimeSpan.Zero
                || matched.First.After > evidence.RestorePoint
                || matched.First.Through < evidence.ObservedThrough))
            {
                continue;
            }

            AddUniqueReason(ref reasons, "An independent authority could not enumerate the complete rewind interval.");
            break;
        }

        int mutationCount = evidence.Mutations.Count;
        var operations = new HashSet<Guid>(mutationCount);
        var identities = new HashSet<(Guid OperationId, Guid? PermitId)>(mutationCount);
        HashSet<Guid>? permits = null;
        for (int i = 0; i < mutationCount; i++)
        {
            var mutation = evidence.Mutations[i];
            operations.Add(mutation.OperationId);
            if (mutation.OperationId == Guid.Empty || !identities.Add((mutation.OperationId, mutation.PermitId))
                || mutation.PermitId.HasValue != mutation.Mutation.HasValue
                || (mutation.PermitId is { } permit && (permit == Guid.Empty
                    || !(permits ??= new HashSet<Guid>()).Add(permit)))
                || (mutation.Mutation is { } kind && !Enum.IsDefined(kind))
                || string.IsNullOrWhiteSpace(mutation.ReceiptId) || !mutation.MatchedInRestoredState
                || mutation.Disposition is not (RecoveryEvidenceDisposition.Applied or RecoveryEvidenceDisposition.Excluded))
            {
                AddUniqueReason(ref reasons, "An original operation has no unique reconciled receipt or exclusion.");
            }
        }

        int effectCount = evidence.Effects.Count;
        var effects = new HashSet<Guid>(effectCount);
        for (int i = 0; i < effectCount; i++)
        {
            var effect = evidence.Effects[i];
            if (effect.EffectId == Guid.Empty || !effects.Add(effect.EffectId) || effect.OperationId == Guid.Empty
                || !operations.Contains(effect.OperationId) || !requiredDestinations.Contains(effect.Destination)
                || !RecoveryReference.IsSha256(effect.PayloadDigest)
                || string.IsNullOrWhiteSpace(effect.ProofId) || !effect.MatchedInRestoredState || !PreservesOriginalHorizon(effect))
            {
                AddUniqueReason(ref reasons, "An original effect lacks exact destination proof, identity or horizon.");
            }
        }

        return reasons is null ? [] : reasons.ToArray();
    }

    private static void AddUniqueReason(ref List<string>? reasons, string reason)
    {
        reasons ??= new List<string>(4);
        if (!reasons.Contains(reason))
        {
            reasons.Add(reason);
        }
    }

    private static bool PreservesOriginalHorizon(RecoveryEffectEvidence effect)
    {
        if (effect.FirstSendAt.HasValue != effect.OriginalHorizon.HasValue
            || (effect.FirstSendAt is { } first && effect.OriginalHorizon is { } horizon
                && (first.Offset != TimeSpan.Zero || horizon.Offset != TimeSpan.Zero || first > horizon)))
        {
            return false;
        }

        return effect.Disposition switch
        {
            RecoveryEvidenceDisposition.Applied => effect.FirstSendAt is not null,
            RecoveryEvidenceDisposition.Excluded => effect.ExclusionProtectedThrough is { Offset: var offset } through
                && offset == TimeSpan.Zero && (effect.OriginalHorizon is null || through >= effect.OriginalHorizon.Value),
            RecoveryEvidenceDisposition.Uncertain => false,
            _ => throw new ArgumentOutOfRangeException(nameof(effect), effect.Disposition, "Unknown recovery evidence disposition."),
        };
    }
}
