// =============================================================================
// <copyright file="DurableInputProjection.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// Applies the deployed selector to a fresh input decoded with the exact bound codec.
/// Job projections may accept JSON null. Batch members must always have a value.
/// </summary>
internal abstract class DurableInputProjection<TResult>
{
    internal static DurableInputProjection<TResult> Create<T>(
        JsonTypeInfo<T> codec, Func<T, TResult> select, bool requireMember = false) =>
        new TypedProjection<T>(codec, select, requireMember);

    internal abstract TResult Read(ReadOnlySpan<byte> input);

    private sealed class TypedProjection<T>(JsonTypeInfo<T> codec, Func<T, TResult> select, bool requireMember)
        : DurableInputProjection<TResult>
    {
        internal override TResult Read(ReadOnlySpan<byte> input)
        {
            var value = JsonSerializer.Deserialize(input, codec);
            if (requireMember && value is null)
            {
                throw new JsonException("Missing batch member.");
            }

            return select(value!);
        }
    }
}
