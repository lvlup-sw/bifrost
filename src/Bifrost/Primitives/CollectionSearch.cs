// =============================================================================
// <copyright file="CollectionSearch.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;

namespace Bifrost.Collections;

/// <summary>
/// Searches and deferred projections with explicit predicate state. Immutable arrays retain their value-type
/// enumerator, including for lookups on the dispatch path.
/// </summary>
internal static class CollectionSearch
{
    internal static bool Any<T, TState>(this ImmutableArray<T> items, TState state, Func<TState, T, bool> predicate)
    {
        foreach (var item in items)
        {
            if (predicate(state, item))
            {
                return true;
            }
        }

        return false;
    }

    internal static bool All<T, TState>(this ImmutableArray<T> items, TState state, Func<TState, T, bool> predicate)
    {
        foreach (var item in items)
        {
            if (!predicate(state, item))
            {
                return false;
            }
        }

        return true;
    }

    internal static T First<T, TState>(this ImmutableArray<T> items, TState state, Func<TState, T, bool> predicate) =>
        Find(items, state, predicate, single: false).Required;

    internal static T? FirstOrDefault<T, TState>(this ImmutableArray<T> items, TState state, Func<TState, T, bool> predicate) =>
        Find(items, state, predicate, single: false).Value;

    internal static T Single<T, TState>(this ImmutableArray<T> items, TState state, Func<TState, T, bool> predicate) =>
        Find(items, state, predicate, single: true).Required;

    internal static T? SingleOrDefault<T, TState>(this ImmutableArray<T> items, TState state, Func<TState, T, bool> predicate) =>
        Find(items, state, predicate, single: true).Value;

    private static Match<T> Find<T, TState>(ImmutableArray<T> items, TState state, Func<TState, T, bool> predicate, bool single)
    {
        Match<T> result = default;
        foreach (var item in items)
        {
            if (!predicate(state, item))
            {
                continue;
            }

            if (result.Found)
            {
                throw new InvalidOperationException("Sequence contains more than one matching element");
            }

            result = new(true, item);
            if (!single)
            {
                break;
            }
        }

        return result;
    }

    internal static bool Any<T, TState>(this IEnumerable<T> items, TState state, Func<TState, T, bool> predicate)
    {
        ArgumentNullException.ThrowIfNull(items);
        foreach (var item in items)
        {
            if (predicate(state, item))
            {
                return true;
            }
        }

        return false;
    }

    internal static bool All<T, TState>(this IEnumerable<T> items, TState state, Func<TState, T, bool> predicate)
    {
        ArgumentNullException.ThrowIfNull(items);
        foreach (var item in items)
        {
            if (!predicate(state, item))
            {
                return false;
            }
        }

        return true;
    }

    internal static T? FirstOrDefault<T, TState>(this IEnumerable<T> items, TState state, Func<TState, T, bool> predicate) =>
        Find(items, state, predicate, single: false).Value;

    internal static T Single<T, TState>(this IEnumerable<T> items, TState state, Func<TState, T, bool> predicate) =>
        Find(items, state, predicate, single: true).Required;

    internal static T? SingleOrDefault<T, TState>(this IEnumerable<T> items, TState state, Func<TState, T, bool> predicate) =>
        Find(items, state, predicate, single: true).Value;

    private static Match<T> Find<T, TState>(IEnumerable<T> items, TState state, Func<TState, T, bool> predicate, bool single)
    {
        ArgumentNullException.ThrowIfNull(items);
        Match<T> result = default;
        foreach (var item in items)
        {
            if (!predicate(state, item))
            {
                continue;
            }

            if (result.Found)
            {
                throw new InvalidOperationException("Sequence contains more than one matching element");
            }

            result = new(true, item);
            if (!single)
            {
                break;
            }
        }

        return result;
    }

    internal static IEnumerable<T> Where<T, TState>(this IEnumerable<T> items, TState state, Func<TState, T, bool> predicate)
    {
        foreach (var item in items)
        {
            if (predicate(state, item))
            {
                yield return item;
            }
        }
    }

    internal static IEnumerable<TResult> Select<T, TState, TResult>(
        this IEnumerable<T> items, TState state, Func<TState, T, TResult> selector)
    {
        foreach (var item in items)
        {
            yield return selector(state, item);
        }
    }

    internal static IEnumerable<T> Where<T, TState>(this ImmutableArray<T> items, TState state, Func<TState, T, bool> predicate)
    {
        foreach (var item in items)
        {
            if (predicate(state, item))
            {
                yield return item;
            }
        }
    }

    internal static IEnumerable<TResult> Select<T, TState, TResult>(
        this ImmutableArray<T> items, TState state, Func<TState, T, TResult> selector)
    {
        foreach (var item in items)
        {
            yield return selector(state, item);
        }
    }

    internal static int Count<T, TState>(this IEnumerable<T> items, TState state, Func<TState, T, bool> predicate)
    {
        int count = 0;
        foreach (var item in items)
        {
            if (predicate(state, item))
            {
                count = checked(count + 1);
            }
        }

        return count;
    }

    internal static int FindIndex<T, TState>(this List<T> items, TState state, Func<TState, T, bool> predicate)
    {
        for (int index = 0; index < items.Count; index++)
        {
            if (predicate(state, items[index]))
            {
                return index;
            }
        }

        return -1;
    }

    private readonly record struct Match<T>(bool Found, T Value)
    {
        internal T Required => this.Found ? this.Value : throw new InvalidOperationException("Sequence contains no matching element");
    }
}
