// =============================================================================
// <copyright file="ContentJson.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json.Serialization;
using ContentPipeline.State;

namespace ContentPipeline;

/// <summary>Source-generated serializers for the editorial jobs and their memoized sub-steps.</summary>
[JsonSerializable(typeof(ContentState))]
[JsonSerializable(typeof(string))]
internal sealed partial class ContentJson : JsonSerializerContext;
