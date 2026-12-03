namespace Strategos.Bifrost.Contracts.Tests;

using System.Text;
using System.Text.Json;
using global::Bifrost.Contracts;

public sealed class WireConformanceTests
{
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
                    nameof(ArtifactRefV1) => RoundTrip<ArtifactRefV1>(bytes),
                    nameof(DispatchConflictV2) => RoundTrip<DispatchConflictV2>(bytes),
                    nameof(HostRoleV1) => RoundTrip<HostRoleV1>(bytes),
                    nameof(JobKeyV1) => RoundTrip<JobKeyV1>(bytes),
                    nameof(JobRequestV1) => RoundTrip<JobRequestV1>(bytes),
                    nameof(JobResultV1) => RoundTrip<JobResultV1>(bytes),
                    nameof(JobStatusV1) => RoundTrip<JobStatusV1>(bytes),
                    nameof(OutcomeKindV1) => RoundTrip<OutcomeKindV1>(bytes),
                    nameof(ReceiptV1) => RoundTrip<ReceiptV1>(bytes),
                    nameof(RoleBindingV1) => RoundTrip<RoleBindingV1>(bytes),
                    _ => throw new InvalidOperationException($"Fixture uses unknown contract {contract}."),
                };
            }
            catch (JsonException) when (!valid)
            {
                // Malformed envelopes and unsupported schema revisions must be rejected.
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
    public void WireJson_ValidatesWritesAndRejectsDuplicateKeys()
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
}
