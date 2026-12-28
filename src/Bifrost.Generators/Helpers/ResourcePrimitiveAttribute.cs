// =============================================================================
// <copyright file="ResourcePrimitiveAttribute.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Generators.Conventions;

/// <summary>
/// Marks a zero-allocation RAII struct or canonical resource wrapper in <c>Bifrost.Generators</c>.
/// </summary>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct, Inherited = false)]
internal sealed class ResourcePrimitiveAttribute : Attribute
{
}
