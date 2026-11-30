using System.Collections.Generic;
using System.Linq;

namespace Strategos.Ontology.ActionLogic;

/// <summary>Finds resource interference between two concurrent action footprints.</summary>
internal static class ActionFrameConflicts
{
    internal static IEnumerable<(TResource Resource, bool IsWriteWrite, bool LeftIsWriter)> Find<TResource>(
        IEnumerable<TResource> leftWrites,
        IEnumerable<TResource> leftReads,
        IEnumerable<TResource> rightWrites,
        IEnumerable<TResource> rightReads) =>
        leftWrites.Intersect(rightWrites)
            .Select(static resource => (resource, true, true))
            .Concat(leftWrites.Intersect(rightReads)
                .Select(static resource => (resource, false, true)))
            .Concat(rightWrites.Intersect(leftReads)
                .Select(static resource => (resource, false, false)));
}
