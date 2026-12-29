// =============================================================================
// <copyright file="CollectionSearchTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using Bifrost.Collections;
using TUnit.Assertions.Enums;

namespace Bifrost.Tests.Primitives;

/// <summary>Explicit predicate state preserves the lookup and iteration semantics of a captured query.</summary>
public sealed class CollectionSearchTests
{
    [Test]
    public async Task ImmutableArrayDistinguishesAMissingResultFromAMatchingDefault()
    {
        ImmutableArray<string?> values = ["first", null, "last"];
        await Assert.That(values.First(true, static (matchNull, value) => (value is null) == matchNull)).IsNull();
        await Assert.That(values.Single(true, static (matchNull, value) => (value is null) == matchNull)).IsNull();
        await Assert.That(values.FirstOrDefault("absent", static (key, value) => key == value)).IsNull();
        await Assert.That(values.SingleOrDefault("last", static (key, value) => key == value)).IsEqualTo("last");
        await Assert.That(() => values.First("absent", static (key, value) => key == value)).Throws<InvalidOperationException>();
        await Assert.That(() => values.SingleOrDefault(false, static (matchNull, value) => (value is null) == matchNull))
            .Throws<InvalidOperationException>();
    }

    [Test]
    public async Task EnumerableSingleRejectsDuplicatesEvenWhenTheFirstMatchIsNull()
    {
        IEnumerable<string?> values = new List<string?> { null, "first", null };
        await Assert.That(values.FirstOrDefault("first", static (key, value) => key == value)).IsEqualTo("first");
        await Assert.That(values.SingleOrDefault("missing", static (key, value) => key == value)).IsNull();
        await Assert.That(() => values.Single("missing", static (key, value) => key == value)).Throws<InvalidOperationException>();
        await Assert.That(() => values.SingleOrDefault(true, static (matchNull, value) => (value is null) == matchNull))
            .Throws<InvalidOperationException>();
        await Assert.That(() => values.Single(true, static (matchNull, value) => (value is null) == matchNull))
            .Throws<InvalidOperationException>();
    }

    [Test]
    public async Task ShortCircuitReleasesTheEnumeratorBeforeReadingAnotherItem()
    {
        var visits = new List<int>();
        await Assert.That(ReadOnce(visits).Any(7, static (key, item) => item == key)).IsTrue();
        await Assert.That(ReadOnce(visits).All(9, static (key, item) => item == key)).IsFalse();
        await Assert.That(ReadOnce(visits).FirstOrDefault(7, static (key, item) => key == item)).IsEqualTo(7);
        await Assert.That(visits).IsEquivalentTo([1, 1, 1]);
    }

    private static IEnumerable<int> ReadOnce(List<int> visits)
    {
        using var scope = new Visit(visits);
        yield return 7;
        throw new InvalidOperationException("Read beyond the first matching item");
    }

    private readonly struct Visit(List<int> visits) : IDisposable
    {
        public void Dispose() => visits.Add(1);
    }

    [Test]
    public async Task QuantifiersAndProjectionsPreserveOrderAndDeferEnumeration()
    {
        ImmutableArray<int> empty = [];
        await Assert.That(empty.All(0, static (lower, item) => item > lower)).IsTrue();
        await Assert.That(empty.Any(0, static (lower, item) => item > lower)).IsFalse();
        ImmutableArray<int> numbers = [2, 0, 3];
        await Assert.That(numbers.Any(2, static (lower, item) => item > lower)).IsTrue();
        await Assert.That(numbers.All(0, static (lower, item) => item > lower)).IsFalse();
        await Assert.That(numbers.Select(4, static (factor, item) => factor * item).ToArray()).IsEquivalentTo([8, 0, 12], CollectionOrdering.Matching);
        await Assert.That(numbers.Where(1, static (lower, item) => item > lower).ToArray()).IsEquivalentTo([2, 3], CollectionOrdering.Matching);

        List<int> source = [1, 2, 3];
        var query = source.Where(2, static (lower, item) => item >= lower).Select(5, static (scale, item) => scale * item);
        source.Add(2);
        source.Add(5);
        await Assert.That(query.ToArray()).IsEquivalentTo([10, 15, 10, 25], CollectionOrdering.Matching);
        await Assert.That(source.FindIndex(2, static (key, item) => key == item)).IsEqualTo(1);
        await Assert.That(source.FindIndex(4, static (key, item) => key == item)).IsEqualTo(-1);
    }
}
