// =============================================================================
// <copyright file="ExternalEnumJsonContextTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Contracts;

namespace Bifrost.EnumJson.SourceGeneration.Tests;

/// <summary>
/// Proves public wire enums can be consumed by a source-generated serializer
/// context in an assembly that has no access to the contracts package's internals.
/// </summary>
public sealed class ExternalEnumJsonContextTests
{
    [Test]
    public async Task ExactEnumConverters_AreUsableFromExternalSourceGeneratedContext()
    {
        await AssertWireToken(
            global::Bifrost.Contracts.Generated.CodingAttemptOutcome.TestsFailed,
            ExternalEnumJsonContext.Default.ContractsCodingAttemptOutcome,
            "\"tests_failed\"");
        await AssertWireToken(
            global::Bifrost.Contracts.Generated.AgwfCode.DuplicateCompensationSeed,
            ExternalEnumJsonContext.Default.ContractsAgwfCode,
            "\"AGWF038\"");
        await AssertWireToken(
            global::Bifrost.Contracts.Generated.ActionComparisonOperatorV1.GreaterThanOrEqual,
            ExternalEnumJsonContext.Default.ContractsComparisonOperator,
            "\"greater-than-or-equal\"");
        await AssertWireToken(
            global::Bifrost.Contracts.Generated.ActionPredicateScalarKindV1.Enum,
            ExternalEnumJsonContext.Default.ContractsScalarKind,
            "\"enum\"");
        await AssertWireToken(
            global::Bifrost.Contracts.Generated.ActionRequirementStrengthV1.Soft,
            ExternalEnumJsonContext.Default.ContractsRequirementStrength,
            "\"soft\"");
    }

    private static async Task AssertWireToken<T>(T value, JsonTypeInfo<T> metadata, string expected)
        where T : struct, Enum
    {
        var token = JsonSerializer.Serialize(value, metadata);
        await Assert.That(token).IsEqualTo(expected);
        await Assert.That(token).IsEqualTo(ContractsJson.Serialize(value));
    }
}

/// <summary>Source-generated JSON metadata owned by the external consumer.</summary>
[JsonSerializable(
    typeof(global::Bifrost.Contracts.Generated.CodingAttemptOutcome),
    TypeInfoPropertyName = "ContractsCodingAttemptOutcome")]
[JsonSerializable(
    typeof(global::Bifrost.Contracts.Generated.AgwfCode),
    TypeInfoPropertyName = "ContractsAgwfCode")]
[JsonSerializable(
    typeof(global::Bifrost.Contracts.Generated.ActionComparisonOperatorV1),
    TypeInfoPropertyName = "ContractsComparisonOperator")]
[JsonSerializable(
    typeof(global::Bifrost.Contracts.Generated.ActionPredicateScalarKindV1),
    TypeInfoPropertyName = "ContractsScalarKind")]
[JsonSerializable(
    typeof(global::Bifrost.Contracts.Generated.ActionRequirementStrengthV1),
    TypeInfoPropertyName = "ContractsRequirementStrength")]
internal partial class ExternalEnumJsonContext : JsonSerializerContext;
