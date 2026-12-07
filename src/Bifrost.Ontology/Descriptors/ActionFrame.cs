using System.Collections.Immutable;

namespace Strategos.Ontology.Descriptors;

/// <summary>
/// The immutable set of resources an action may affect. Predicates outside the
/// frame retain their truth value across the action.
/// </summary>
public sealed class ActionFrame
{
    /// <summary>
    /// Initializes a new instance of the <see cref="ActionFrame"/> class.
    /// </summary>
    /// <param name="resources">The resources the action may affect.</param>
    public ActionFrame(IEnumerable<ActionResource> resources)
    {
        ArgumentNullException.ThrowIfNull(resources);
        Resources = Canonicalize(resources);
    }

    private ActionFrame(ImmutableArray<ActionResource> canonicalResources)
    {
        Resources = canonicalResources;
    }

    /// <summary>Gets the frame that affects no resources.</summary>
    public static ActionFrame Empty { get; } = new(ImmutableArray<ActionResource>.Empty);

    /// <summary>Gets the distinct resources in canonical order.</summary>
    public ImmutableArray<ActionResource> Resources { get; }

    /// <summary>Determines whether this frame contains the specified resource.</summary>
    /// <param name="resource">The resource to locate.</param>
    /// <returns><see langword="true"/> when the resource is in the frame.</returns>
    public bool Contains(ActionResource resource)
    {
        ArgumentNullException.ThrowIfNull(resource);
        var items = Resources;
        var low = 0;
        var high = items.Length - 1;
        while (low <= high)
        {
            var mid = low + ((high - low) >> 1);
            var cmp = CompareOrder(items[mid], resource);
            if (cmp == 0)
            {
                return true;
            }

            if (cmp < 0)
            {
                low = mid + 1;
            }
            else
            {
                high = mid - 1;
            }
        }

        return false;
    }

    /// <summary>Determines whether this frame and another frame affect no common resource.</summary>
    /// <param name="other">The other frame.</param>
    /// <returns><see langword="true"/> when the frames are disjoint.</returns>
    public bool IsDisjointFrom(ActionFrame other)
    {
        ArgumentNullException.ThrowIfNull(other);
        var left = Resources;
        var right = other.Resources;
        var i = 0;
        var j = 0;
        while (i < left.Length && j < right.Length)
        {
            var cmp = CompareOrder(left[i], right[j]);
            if (cmp == 0)
            {
                return false;
            }

            if (cmp < 0)
            {
                i++;
            }
            else
            {
                j++;
            }
        }

        return true;
    }

    /// <summary>Creates the union of this frame and another frame.</summary>
    /// <param name="other">The other frame.</param>
    /// <returns>A canonical frame containing both resource sets.</returns>
    public ActionFrame Union(ActionFrame other)
    {
        ArgumentNullException.ThrowIfNull(other);
        var left = Resources;
        var right = other.Resources;
        if (right.IsEmpty)
        {
            return this;
        }

        if (left.IsEmpty)
        {
            return other;
        }

        var builder = ImmutableArray.CreateBuilder<ActionResource>(left.Length + right.Length);
        var i = 0;
        var j = 0;
        while (i < left.Length && j < right.Length)
        {
            var cmp = CompareOrder(left[i], right[j]);
            if (cmp == 0)
            {
                builder.Add(left[i]);
                i++;
                j++;
            }
            else if (cmp < 0)
            {
                builder.Add(left[i++]);
            }
            else
            {
                builder.Add(right[j++]);
            }
        }

        while (i < left.Length)
        {
            builder.Add(left[i++]);
        }

        while (j < right.Length)
        {
            builder.Add(right[j++]);
        }

        if (builder.Count == left.Length)
        {
            return this;
        }

        if (builder.Count == right.Length)
        {
            return other;
        }

        return new ActionFrame(builder.ToImmutable());
    }

    internal static ActionFrame UnionTouchedResources(ImmutableArray<ActionDescriptor> actions)
    {
        if (actions.IsEmpty)
        {
            return Empty;
        }

        if (actions.Length == 1)
        {
            var singleTouched = actions[0].TouchedResources;
            return singleTouched.Count == 0 ? Empty : new ActionFrame(singleTouched);
        }

        var totalEstimate = 0;
        for (var i = 0; i < actions.Length; i++)
        {
            totalEstimate += actions[i].TouchedResources.Count;
        }

        if (totalEstimate == 0)
        {
            return Empty;
        }

        var buffer = new ActionResource[totalEstimate];
        var count = 0;
        for (var i = 0; i < actions.Length; i++)
        {
            var touched = actions[i].TouchedResources;
            for (var j = 0; j < touched.Count; j++)
            {
                var item = touched[j];
                _ = item.Kind;
                buffer[count++] = item;
            }
        }

        return FromScratchArray(buffer, count);
    }

    private static ImmutableArray<ActionResource> Canonicalize(IEnumerable<ActionResource> resources)
    {
        if (resources is IReadOnlyList<ActionResource> list)
        {
            if (list.Count == 0)
            {
                return ImmutableArray<ActionResource>.Empty;
            }

            if (list.Count == 1)
            {
                var item = list[0];
                _ = item.Kind;
                return ImmutableArray.Create(item);
            }

            if (list.Count == 2)
            {
                var first = list[0];
                var second = list[1];
                var cmp = CompareOrder(first, second);
                if (cmp == 0)
                {
                    return ImmutableArray.Create(first);
                }

                return cmp < 0
                    ? ImmutableArray.Create(first, second)
                    : ImmutableArray.Create(second, first);
            }

            var array = new ActionResource[list.Count];
            for (var i = 0; i < list.Count; i++)
            {
                var item = list[i];
                _ = item.Kind;
                array[i] = item;
            }

            return SortAndDeduplicate(array, array.Length);
        }

        var collected = new List<ActionResource>();
        foreach (var resource in resources)
        {
            _ = resource.Kind;
            collected.Add(resource);
        }

        if (collected.Count == 0)
        {
            return ImmutableArray<ActionResource>.Empty;
        }

        if (collected.Count == 1)
        {
            return ImmutableArray.Create(collected[0]);
        }

        return SortAndDeduplicate(collected.ToArray(), collected.Count);
    }

    private static ActionFrame FromScratchArray(ActionResource[] buffer, int length)
    {
        var canonical = SortAndDeduplicate(buffer, length);
        return canonical.IsEmpty ? Empty : new ActionFrame(canonical);
    }

    private static ImmutableArray<ActionResource> SortAndDeduplicate(ActionResource[] buffer, int length)
    {
        Array.Sort(buffer, 0, length, ResourceOrderComparer.Instance);
        var write = 1;
        for (var read = 1; read < length; read++)
        {
            if (!buffer[read].Equals(buffer[write - 1]))
            {
                buffer[write++] = buffer[read];
            }
        }

        var builder = ImmutableArray.CreateBuilder<ActionResource>(write);
        for (var i = 0; i < write; i++)
        {
            builder.Add(buffer[i]);
        }

        return builder.MoveToImmutable();
    }

    private static int CompareOrder(ActionResource left, ActionResource right)
    {
        var kindCmp = left.Kind.CompareTo(right.Kind);
        return kindCmp != 0 ? kindCmp : string.CompareOrdinal(left.Name, right.Name);
    }

    private sealed class ResourceOrderComparer : IComparer<ActionResource>
    {
        internal static readonly ResourceOrderComparer Instance = new();

        public int Compare(ActionResource? x, ActionResource? y)
        {
            ArgumentNullException.ThrowIfNull(x);
            ArgumentNullException.ThrowIfNull(y);
            return ReferenceEquals(x, y) ? 0 : CompareOrder(x, y);
        }
    }
}
