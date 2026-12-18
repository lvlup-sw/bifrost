// =============================================================================
// <copyright file="ITrustedNonThrowingComparable.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Concurrency;

/// <summary>
/// Internal marker certifying that a value-type priority's default <see cref="IComparable{T}.CompareTo"/>
/// implementation is pure, side-effect-free, and guaranteed never to throw an exception, enabling
/// single-pass heap sifts and non-journaled buffered mutations when using default ordering.
/// </summary>
internal interface ITrustedNonThrowingComparable;
