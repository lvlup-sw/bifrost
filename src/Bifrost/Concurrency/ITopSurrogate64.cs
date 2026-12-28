// =============================================================================
// <copyright file="ITopSurrogate64.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Concurrency;

/// <summary>
/// Projects a composite value-type priority key to an order-preserving 64-bit unsigned surrogate without boxing.
/// </summary>
/// <typeparam name="TPriority">The composite value-type priority key.</typeparam>
/// <param name="value">The priority key passed by readonly reference.</param>
/// <returns>An unsigned 64-bit surrogate preserving weak total order.</returns>
internal delegate ulong TopSurrogateFunc<TPriority>(in TPriority value);

/// <summary>
/// Internal contract for composite value-type priority keys larger than 8 bytes that supply a static
/// globally monotone (<c>a &lt;= b =&gt; SurrogateEncoder(in a) &lt;= SurrogateEncoder(in b)</c>) 64-bit
/// unsigned surrogate encoder for lock-free, fence-free, zero-boxing two-choice sampling in
/// <see cref="TopSlotArena"/>.
/// </summary>
/// <typeparam name="TPriority">The composite value-type priority key.</typeparam>
internal interface ITopSurrogateEncoder<TPriority>
{
    /// <summary>Gets a static delegate that projects a priority key to an order-preserving 64-bit unsigned integer.</summary>
    TopSurrogateFunc<TPriority> SurrogateEncoder { get; }
}
