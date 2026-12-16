#if !BIFROST_ANALYZER
using System.Collections.Immutable;
using System.Text.Json.Serialization;

namespace Bifrost.Services;

/// <summary>A logical key and initial state for a new child of the declared type.</summary>
public sealed record ChildStart<T>(
    [property: JsonPropertyName("key")] string Key,
    [property: JsonPropertyName("input")] T Input);

/// <summary>New starts, outstanding keys eligible for this wait, and an explicit completion flag for a drained parent.</summary>
public sealed record ChildSelection<T>(
    [property: JsonPropertyName("starts")] ImmutableArray<ChildStart<T>> Starts,
    [property: JsonPropertyName("eligible")] ImmutableArray<string> Eligible,
    [property: JsonPropertyName("complete")] bool Complete = false);

/// <summary>The first eligible committed child outcome with its stable identity and final typed state.</summary>
public sealed record ChildCompletion<T>(
    [property: JsonPropertyName("key")] string Key,
    [property: JsonPropertyName("callId")] Guid CallId,
    [property: JsonPropertyName("outcome"), JsonConverter(typeof(JsonStringEnumConverter<EdgeKind>))] EdgeKind Outcome,
    [property: JsonPropertyName("state")] T State);
#endif
