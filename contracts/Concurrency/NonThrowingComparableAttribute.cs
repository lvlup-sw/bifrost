// =============================================================================
// <copyright file="NonThrowingComparableAttribute.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Concurrency;

/// <summary>
/// Marks a value-type priority struct whose <see cref="IComparable{T}.CompareTo"/> implementation is
/// pure and guaranteed never to throw an exception, unlocking single-pass bounds-check-free heap sifts
/// and non-journaled buffered operations in <see cref="ConcurrentPriorityQueue{TElement, TPriority}"/>.
/// Verified at compile time by analyzer <c>BF130</c>.
/// </summary>
[AttributeUsage(AttributeTargets.Struct, Inherited = false, AllowMultiple = false)]
public sealed class NonThrowingComparableAttribute : Attribute
{
}
