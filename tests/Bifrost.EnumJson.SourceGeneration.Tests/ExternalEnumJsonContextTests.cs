// =============================================================================
// <copyright file="ExternalEnumJsonContextTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Text.Json.Serialization;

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
        var outcome = JsonSerializer.Serialize(
            global::Bifrost.Contracts.Generated.CodingAttemptOutcome.TestsFailed,
            ExternalEnumJsonContext.Default.ContractsCodingAttemptOutcome);
        var diagnostic = JsonSerializer.Serialize(
            global::Bifrost.Contracts.Generated.AgwfCode.DuplicateCompensationSeed,
            ExternalEnumJsonContext.Default.ContractsAgwfCode);
        var contractsOperator = JsonSerializer.Serialize(
            global::Bifrost.Contracts.Generated.ActionComparisonOperatorV1.GreaterThanOrEqual,
            ExternalEnumJsonContext.Default.ContractsComparisonOperator);
        var contractsScalar = JsonSerializer.Serialize(
            global::Bifrost.Contracts.Generated.ActionPredicateScalarKindV1.Enum,
            ExternalEnumJsonContext.Default.ContractsScalarKind);
        var contractsStrength = JsonSerializer.Serialize(
            global::Bifrost.Contracts.Generated.ActionRequirementStrengthV1.Soft,
            ExternalEnumJsonContext.Default.ContractsRequirementStrength);

        await Assert.That(outcome).IsEqualTo("\"tests_failed\"");
        await Assert.That(diagnostic).IsEqualTo("\"AGWF038\"");
        await Assert.That(contractsOperator).IsEqualTo("\"greater-than-or-equal\"");
        await Assert.That(contractsScalar).IsEqualTo("\"enum\"");
        await Assert.That(contractsStrength).IsEqualTo("\"soft\"");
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
