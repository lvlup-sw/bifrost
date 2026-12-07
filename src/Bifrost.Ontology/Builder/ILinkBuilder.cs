// =============================================================================
// <copyright file="ILinkBuilder.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Ontology.Builder;

public interface ILinkBuilder
{
    ILinkBuilder Inverse(string inverseLinkName);

    ILinkBuilder Description(string description);
}
