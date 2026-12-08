// =============================================================================
// <copyright file="CoderJson.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json.Serialization;
using AgenticCoder.State;

namespace AgenticCoder;

/// <summary>Source-generated serializers for the coding jobs, the workflow state and the memoized model call.</summary>
[JsonSerializable(typeof(CoderState))]
[JsonSerializable(typeof(CoderRun))]
[JsonSerializable(typeof(CodeAttempt))]
[JsonSerializable(typeof(bool))]
[JsonSerializable(typeof(string))]
internal sealed partial class CoderJson : JsonSerializerContext;
