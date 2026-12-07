// =============================================================================
// <copyright file="InterfacePropertyMapping.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Ontology.Descriptors;

public sealed record InterfacePropertyMapping(
    string SourcePropertyName,
    string TargetPropertyName,
    string InterfaceName);
