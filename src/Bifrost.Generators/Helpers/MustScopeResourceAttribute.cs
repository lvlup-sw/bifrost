// =============================================================================
// <copyright file="MustScopeResourceAttribute.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Generators.Conventions;

/// <summary>Marks source-linked resources whose lifetime must be scoped in the standalone generator.</summary>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct, Inherited = false)]
internal sealed class MustScopeResourceAttribute : Attribute
{
}
