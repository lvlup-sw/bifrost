namespace Bifrost.Contracts.Tests;

using System.Text;
using System.Text.Json;
using global::Bifrost.Contracts;
using Payments;

public sealed class WireConformanceTests
{
    // Malformed envelopes and unsupported schema revisions must be rejected.
    [Test]
    public void SharedFixtures_HaveMatchingWireBehavior()
    {
        using var fixtures = JsonDocument.Parse(File.ReadAllBytes(Path.Combine(AppContext.BaseDirectory, "cases.json")));
        foreach (var fixture in fixtures.RootElement.EnumerateArray())
        {
            var name = fixture.GetProperty("name").GetString();
            var contract = fixture.GetProperty("contract").GetString();
            bool valid = fixture.GetProperty("valid").GetBoolean();
            byte[] bytes = Encoding.UTF8.GetBytes(fixture.GetProperty("json").GetString()!);
            byte[]? written = null;
            try
            {
                written = contract switch
                {
                    nameof(ArchivedWorkPageV1) => RoundTrip<ArchivedWorkPageV1>(bytes),
                    nameof(ArchivedWorkSearchV1) => RoundTrip<ArchivedWorkSearchV1>(bytes),
                    nameof(ArchivedWorkHistoryV1) => RoundTrip<ArchivedWorkHistoryV1>(bytes),
                    nameof(ImportedWorkStopReceiptV1) => RoundTrip<ImportedWorkStopReceiptV1>(bytes),
                    nameof(ArchivedWorkActionV1) => RoundTrip<ArchivedWorkActionV1>(bytes),
                    nameof(ArtifactRefV1) => RoundTrip<ArtifactRefV1>(bytes),
                    nameof(DispatchConflictV2) => RoundTrip<DispatchConflictV2>(bytes),
                    nameof(EffectReviewCommandV1) => RoundTrip<EffectReviewCommandV1>(bytes),
                    nameof(EffectReviewReceiptV1) => RoundTrip<EffectReviewReceiptV1>(bytes),
                    nameof(EffectReviewAuditV1) => RoundTrip<EffectReviewAuditV1>(bytes),
                    nameof(JobWorkHistoryEntryV1) => RoundTrip<JobWorkHistoryEntryV1>(bytes),
                    nameof(ScheduleCadenceV1) => RoundTrip<ScheduleCadenceV1>(bytes),
                    nameof(ScheduleDescriptorV1) => RoundTrip<ScheduleDescriptorV1>(bytes),
                    nameof(ScheduleDiscoveryQueryV1) => RoundTrip<ScheduleDiscoveryQueryV1>(bytes),
                    nameof(ScheduleDiscoveryPageV1) => RoundTrip<ScheduleDiscoveryPageV1>(bytes),
                    nameof(ScheduleOperatorRequestV1) => RoundTrip<ScheduleOperatorRequestV1>(bytes),
                    nameof(ScheduleOperatorReceiptV1) => RoundTrip<ScheduleOperatorReceiptV1>(bytes),
                    nameof(ScheduleChangeV1) => RoundTrip<ScheduleChangeV1>(bytes),
                    nameof(ScheduleOperatorActionV1) => RoundTrip<ScheduleOperatorActionV1>(bytes),
                    nameof(JobWorkHistoryV1) => RoundTrip<JobWorkHistoryV1>(bytes),
                    nameof(JobDependencyHistoryV1) => RoundTrip<JobDependencyHistoryV1>(bytes),
                    nameof(JobExternalWaitHistoryV1) => RoundTrip<JobExternalWaitHistoryV1>(bytes),
                    nameof(HostRoleV1) => RoundTrip<HostRoleV1>(bytes),
                    nameof(JobKeyV1) => RoundTrip<JobKeyV1>(bytes),
                    nameof(JobPoolSearchV1) => RoundTrip<JobPoolSearchV1>(bytes),
                    nameof(JobPoolSearchPageV1) => RoundTrip<JobPoolSearchPageV1>(bytes),
                    nameof(JobScopeSearchV1) => RoundTrip<JobScopeSearchV1>(bytes),
                    nameof(JobScopeSearchPageV1) => RoundTrip<JobScopeSearchPageV1>(bytes),
                    nameof(JobActionAuditV1) => RoundTrip<JobActionAuditV1>(bytes),
                    nameof(JobRerunLineageWireV1) => RoundTrip<JobRerunLineageWireV1>(bytes),
                    nameof(LegacyWorkStatusV2) => RoundTrip<LegacyWorkStatusV2>(bytes),
                    nameof(LegacyWorkStopAudit) => RoundTrip<LegacyWorkStopAudit>(bytes),
                    nameof(LegacyWorkRerunAudit) => RoundTrip<LegacyWorkRerunAudit>(bytes),
                    nameof(JobEffectFreeRerunRequestWireV1) => RoundTrip<JobEffectFreeRerunRequestWireV1>(bytes),
                    nameof(JobEffectFreeRerunReceiptWireV1) => RoundTrip<JobEffectFreeRerunReceiptWireV1>(bytes),
                    nameof(JobWorkerLaunchHistoryV1) => RoundTrip<JobWorkerLaunchHistoryV1>(bytes),
                    nameof(JobAttemptHistoryV1) => RoundTrip<JobAttemptHistoryV1>(bytes),
                    nameof(JobAttemptHistoryV2) => RoundTrip<JobAttemptHistoryV2>(bytes),
                    nameof(JobOutcomeHistoryV1) => RoundTrip<JobOutcomeHistoryV1>(bytes),
                    nameof(JobCapabilitiesV1) => RoundTrip<JobCapabilitiesV1>(bytes),
                    nameof(JobStartKeyV1) => RoundTrip<JobStartKeyV1>(bytes),
                    nameof(JobStartV1) => RoundTrip<JobStartV1>(bytes),
                    nameof(JobRequestV1) => RoundTrip<JobRequestV1>(bytes),
                    nameof(JobResultV1) => RoundTrip<JobResultV1>(bytes),
                    nameof(JobTenantCountsV1) => RoundTrip<JobTenantCountsV1>(bytes),
                    nameof(BatchItemStatusV1) => RoundTrip<BatchItemStatusV1>(bytes),
                    nameof(JobStatusV1) => RoundTrip<JobStatusV1>(bytes),
                    nameof(OutcomeKindV1) => RoundTrip<OutcomeKindV1>(bytes),
                    nameof(ReceiptV1) => RoundTrip<ReceiptV1>(bytes),
                    nameof(RoleBindingV1) => RoundTrip<RoleBindingV1>(bytes),
                    _ => throw new InvalidOperationException($"Fixture uses unknown contract {contract}."),
                };
            }
            catch (JsonException) when (!valid)
            {
            }

            if (valid != (written is not null))
            {
                throw new InvalidOperationException($"Wrong result for '{name}'. Expected accepted={valid}.");
            }

            if (name == "opaque null input")
            {
                CheckPresentNull(written!, "input");
            }

            if (name == "present opaque null result")
            {
                CheckPresentNull(written!, "result");
            }
        }
    }

    [Test]
    public async Task WireJson_ValidatesWritesAndRejectsDuplicateKeys()
    {
        var request = new JobRequestV1(
            SchemaVersion: 1,
            Job: new JobKeyV1("order-export", "send", 1),
            TenantId: "tenant-1",
            InvocationId: "visit-0001",
            OperationKey: "orders:west-01",
            Generation: 1,
            InputSchema: "order.export.v1",
            Input: JsonSerializer.SerializeToElement(new[] { 1, 3 }),
            AdmissionDeadline: new DateTimeOffset(2028, 2, 29, 13, 10, 9, TimeSpan.FromHours(1)));
        byte[] wireBytes = WireJson.Serialize(request);
        using var wireDocument = JsonDocument.Parse(wireBytes);
        if (wireDocument.RootElement.GetProperty("admissionDeadline").GetString() != "2028-02-29T12:10:09Z"
            || WireJson.Deserialize<JobRequestV1>(wireBytes).AdmissionDeadline.Offset != TimeSpan.Zero)
        {
            throw new InvalidOperationException("DateTimeOffset must write and read an absolute UTC wire value.");
        }

        ExpectJsonException(() => WireJson.Serialize(request with { SchemaVersion = 2 }), "invalid schema version on write");
        ExpectJsonException(() => WireJson.Serialize(request with { TenantId = " tenant-1" }), "invalid identity on write");
        ExpectJsonException(
            () => WireJson.Deserialize<JobKeyV1>("""{"service":"orders","job":"send","job":"other","version":1}"""u8.ToArray()),
            "duplicate JSON property names on read");
        int input = wireBytes.AsSpan().IndexOf("[1,3]"u8);
        byte[] invalidName = [.. wireBytes[..input], .. "{\""u8, 0xFF, .. "\":1}"u8, .. wireBytes[(input + 5)..]];
        await Assert.That(() => WireJson.Deserialize<JobRequestV1>(invalidName)).Throws<InvalidOperationException>()
            .Because("a property name of an opaque value must be UTF-8");
    }

    [Test]
    public void WireJson_Serialize_EnforcesAllStructuralAndDependentRulesWithoutDom()
    {
        var now = new DateTimeOffset(2028, 2, 29, 12, 0, 0, TimeSpan.Zero);
        var validKey = new JobKeyV1("order-export", "send", 1);
        var validRequest = new JobRequestV1(
            SchemaVersion: 1,
            Job: validKey,
            TenantId: "tenant-1",
            InvocationId: "visit-0001",
            OperationKey: "orders:west-01",
            Generation: 1,
            InputSchema: "order.export.v1",
            Input: JsonSerializer.SerializeToElement(new { ok = true }),
            AdmissionDeadline: now);

        ExpectJsonExceptionMessage(
            () => WireJson.Serialize(validRequest with { Job = validKey with { Service = " bad" } }),
            "$.job.service has an invalid representation.");
        ExpectJsonExceptionMessage(
            () => WireJson.Serialize(validRequest with { Job = null! }),
            "$.job is required.");
        ExpectJsonExceptionMessage(
            () => WireJson.Serialize(validRequest with { TenantId = null! }),
            "$.tenantId is required.");
        ExpectJsonExceptionMessage(
            () => WireJson.Serialize(validRequest with { Input = default }),
            "$.input is required.");

        var validResult = new JobResultV1(
            SchemaVersion: 1,
            Job: validKey,
            TenantId: "tenant-1",
            InvocationId: "visit-0001",
            WorkId: "work-1",
            Generation: 1,
            OutcomeRevision: 2,
            Outcome: OutcomeKindV1.Succeeded,
            ResultSchema: "order.export.result.v1",
            Result: JsonSerializer.SerializeToElement(42));

        ExpectJsonExceptionMessage(
            () => WireJson.Serialize(validResult with { Outcome = (OutcomeKindV1)999 }),
            "$.outcome has an unknown wire value.");
        ExpectJsonExceptionMessage(
            () => WireJson.Serialize(validResult with { ResultSchema = null }),
            "$.resultSchema is required with result.");
        ExpectJsonExceptionMessage(
            () => WireJson.Serialize(validResult with { Result = default }),
            "$.result is required with resultSchema.");

        var unicodeWithinLimit = new string('\u00e9', 512);
        var surrogateAtLimit = string.Concat(Enumerable.Repeat("\U0001F600", 512));
        var surrogateOverLimit = string.Concat(Enumerable.Repeat("\U0001F600", 513));
        _ = WireJson.Serialize(new EffectObservationV1(EffectObservationKindV1.Applied, unicodeWithinLimit));
        _ = WireJson.Serialize(new EffectObservationV1(EffectObservationKindV1.Applied, surrogateAtLimit));
        ExpectJsonExceptionMessage(
            () => WireJson.Serialize(new EffectObservationV1(EffectObservationKindV1.Applied, surrogateOverLimit)),
            "$.evidence has a length outside the declared range.");

        using var dupInputDoc = JsonDocument.Parse("""{"dup":1,"dup":2}""");
        ExpectJsonException(
            () => WireJson.Serialize(validRequest with { Input = dupInputDoc.RootElement }),
            "duplicate JSON property inside opaque input on write");
        using var escapedDupDoc = JsonDocument.Parse("""{"a":1,"\u0061":2}""");
        ExpectJsonException(
            () => WireJson.Serialize(validRequest with { Input = escapedDupDoc.RootElement }),
            "escaped duplicate JSON property inside opaque input on write");

        var deep = string.Concat(Enumerable.Repeat("[", 5000)) + string.Concat(Enumerable.Repeat("]", 5000));
        using var deepDoc = JsonDocument.Parse(deep, new JsonDocumentOptions { MaxDepth = 6000 });
        ExpectJsonExceptionMessage(
            () => WireJson.Serialize(validRequest with { Input = deepDoc.RootElement }),
            "Opaque JSON value exceeds the maximum nesting depth of 64.");
    }

    [Test]
    public void WireJson_Deserialize_RejectsOpaqueDuplicatesTrailingTokensAndUnsupportedContracts()
    {
        _ = WireJson.Deserialize<JobRequestV1>(
            """{"schemaVersion":1,"job":{"service":"orders","job":"send","version":1},"tenantId":"t","invocationId":"v","operationKey":"o","generation":1,"inputSchema":"s","input":{"a":1,"b":2,"nested":[{"k":1,"j":2}]},"admissionDeadline":"2028-02-29T12:00:00Z"}"""u8.ToArray());
        ExpectJsonExceptionMessage(
            () => WireJson.Deserialize<JobRequestV1>(
                """{"schemaVersion":1,"job":{"service":"orders","job":"send","version":1},"tenantId":"t","invocationId":"v","operationKey":"o","generation":1,"inputSchema":"s","input":{"a":1,"a":2},"admissionDeadline":"2028-02-29T12:00:00Z"}"""u8.ToArray()),
            "Duplicate JSON property 'a'.");
        ExpectJsonExceptionMessage(
            () => WireJson.Deserialize<JobRequestV1>(
                """{"schemaVersion":1,"job":{"service":"orders","job":"send","version":1},"tenantId":"t","invocationId":"v","operationKey":"o","generation":1,"inputSchema":"s","input":{"nested":[{"k":1,"k":2}]},"admissionDeadline":"2028-02-29T12:00:00Z"}"""u8.ToArray()),
            "Duplicate JSON property 'k'.");
        ExpectJsonException(
            () => WireJson.Deserialize<JobKeyV1>(
                """{"service":"orders","job":"send","version":1} 123"""u8.ToArray()),
            "trailing JSON tokens");
        ExpectJsonExceptionMessage(
            () => WireJson.Deserialize<JobOutcomeHistoryEntryV1>(
                """{"revision":1,"outcome":"succeeded","recordedAt":"2028-02-30T12:00:00Z"}"""u8.ToArray()),
            "$.recordedAt must specify a valid calendar instant.");

        bool threwUnsupportedSerialize = false;
        try
        {
            _ = WireJson.Serialize("not-a-contract");
        }
        catch (NotSupportedException)
        {
            threwUnsupportedSerialize = true;
        }

        if (!threwUnsupportedSerialize)
        {
            throw new InvalidOperationException("Expected NotSupportedException for unsupported Serialize<T> type.");
        }

        bool threwUnsupportedDeserialize = false;
        try
        {
            _ = WireJson.Deserialize<int>("{}"u8.ToArray());
        }
        catch (NotSupportedException)
        {
            threwUnsupportedDeserialize = true;
        }

        if (!threwUnsupportedDeserialize)
        {
            throw new InvalidOperationException("Expected NotSupportedException for unsupported Deserialize<T> type.");
        }
    }

    [Test]
    public void OutcomeHistoryCannotExceedThePublicPageLimit()
    {
        var now = new DateTimeOffset(2028, 2, 29, 12, 0, 0, TimeSpan.Zero);
        var receipt = new ReceiptV1(1, new("exports", "send", 1), "tenant", "visit", "operation", "work", 1, now, now.AddMinutes(5));
        JobOutcomeHistoryEntryV1[] overLimit =
            [.. Enumerable.Range(1, JobOutcomeHistoryPaging.MaximumLimit + 1).Select(index =>
                new JobOutcomeHistoryEntryV1(index, OutcomeKindV1.Succeeded, now))];
        var page = new JobOutcomeHistoryV1(1, receipt, overLimit);
        _ = WireJson.Serialize(page with { Entries = overLimit[..JobOutcomeHistoryPaging.MaximumLimit] });
        ExpectJsonException(() => WireJson.Serialize(page), "an oversized outcome history page");
    }

    [Test]
    public async Task BusinessDecisionsRemainOpaqueSuccessfulJobResults()
    {
        foreach (var value in PaymentUnionTests.Fixture().GetProperty("valid").EnumerateArray())
        {
            var result = new JobResultV1(1, new JobKeyV1("checkout", "charge", 1), "tenant-1", "visit-1", "work-1", 1, 1,
                OutcomeKindV1.Succeeded, "payment.decision.v1", value);
            var bytes = WireJson.Serialize(result);
            var replay = WireJson.Deserialize<JobResultV1>(bytes);
            await Assert.That(replay.Outcome).IsEqualTo(OutcomeKindV1.Succeeded);
            await Assert.That(replay.ResultSchema).IsEqualTo("payment.decision.v1");
            await Assert.That(replay.Result.GetRawText()).IsEqualTo(value.GetRawText());
            var decoded = replay.Result.Deserialize(PaymentJson.Default.PaymentDecision);
            await Assert.That(JsonSerializer.Serialize(decoded, PaymentJson.Default.PaymentDecision)).IsEqualTo(value.GetRawText());
            await Assert.That(WireJson.Serialize(replay).SequenceEqual(bytes)).IsTrue();
        }
    }

    private static byte[] RoundTrip<T>(byte[] bytes)
    {
        var value = WireJson.Deserialize<T>(bytes);
        var serialized = WireJson.Serialize(value);
        _ = WireJson.Deserialize<T>(serialized);
        return serialized;
    }

    private static void CheckPresentNull(byte[] bytes, string property)
    {
        using var document = JsonDocument.Parse(bytes);
        if (!document.RootElement.TryGetProperty(property, out var found) || found.ValueKind != JsonValueKind.Null)
        {
            throw new InvalidOperationException($"Opaque member '{property}' lost its explicit null.");
        }
    }

    private static void ExpectJsonException(Action action, string description)
    {
        try
        {
            action();
        }
        catch (JsonException)
        {
            return;
        }

        throw new InvalidOperationException($"Expected rejection of {description}.");
    }

    private static void ExpectJsonExceptionMessage(Action action, string expectedMessage)
    {
        try
        {
            action();
        }
        catch (JsonException ex) when (ex.Message == expectedMessage)
        {
            return;
        }
        catch (JsonException ex)
        {
            throw new InvalidOperationException($"Expected '{expectedMessage}', got '{ex.Message}'.", ex);
        }

        throw new InvalidOperationException($"Expected '{expectedMessage}', but no exception was thrown.");
    }
}
