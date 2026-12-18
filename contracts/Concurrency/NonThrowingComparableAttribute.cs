// =============================================================================
// <copyright file="NonThrowingComparableAttribute.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Concurrency;

/// <summary>
/// Requests BF130 analysis of a priority struct's <see cref="IComparable{T}.CompareTo"/> implementation.
/// This diagnostic helps identify potentially throwing operations. The queue still protects against
/// comparison failures because an annotation cannot guarantee runtime behavior.
/// </summary>
[AttributeUsage(AttributeTargets.Struct, Inherited = false, AllowMultiple = false)]
public sealed class NonThrowingComparableAttribute : Attribute
{
}
