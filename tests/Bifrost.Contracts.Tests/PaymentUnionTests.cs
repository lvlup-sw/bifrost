using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Contracts;

namespace Payments
{
    public sealed record Authorized(string AuthorizationId);
    public sealed record Declined(string Reason);
    public sealed record RequiresReview(string ReviewId);
    public sealed record PaymentSnapshot(string InvoiceId, PaymentDecision Decision);

    [JsonConverter(typeof(PaymentConverter))]
#if NET11_0_OR_GREATER
    public union PaymentDecision(Authorized, Declined, RequiresReview);
#else
    public readonly record struct PaymentDecision
    {
        public PaymentDecision(Authorized value) => Value = value;
        public PaymentDecision(Declined value) => Value = value;
        public PaymentDecision(RequiresReview value) => Value = value;

        public object? Value { get; }
    }
#endif

    public sealed class PaymentConverter : WorkflowUnionConverter<PaymentDecision>
    {
        public PaymentConverter() : base(
            static decision => decision.Value,
            Define("authorized", "payment.authorized.v1", PaymentJson.Default.Authorized,
                static value => new PaymentDecision(value), static value => !string.IsNullOrWhiteSpace(value.AuthorizationId)),
            Define("declined", "payment.declined.v1", PaymentJson.Default.Declined,
                static value => new PaymentDecision(value), static value => !string.IsNullOrWhiteSpace(value.Reason)),
            Define("requires-review", "payment.requires-review.v1", PaymentJson.Default.RequiresReview,
                static value => new PaymentDecision(value), static value => !string.IsNullOrWhiteSpace(value.ReviewId)))
        {
        }
    }

    [JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
        UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow, RespectRequiredConstructorParameters = true,
        RespectNullableAnnotations = true)]
    [JsonSerializable(typeof(PaymentDecision))]
    [JsonSerializable(typeof(PaymentSnapshot))]
    [JsonSerializable(typeof(Authorized))]
    [JsonSerializable(typeof(Declined))]
    [JsonSerializable(typeof(RequiresReview))]
    internal sealed partial class PaymentJson : JsonSerializerContext;
}

#if !PAYMENT_SAMPLE
namespace Bifrost.Contracts.Tests
{
    using Payments;

    public sealed class PaymentUnionTests
    {
        internal static JsonElement Fixture()
        {
            for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
            {
                var path = Path.Combine(directory.FullName, "contracts", "tests", "payment-union.json");
                if (File.Exists(path))
                {
                    return JsonElement.Parse(File.ReadAllBytes(path));
                }
            }

            throw new FileNotFoundException("Cannot find the payment wire fixtures.");
        }

        [Test]
        public async Task CaseMetadataReadsRetainedStateAndWritesCanonicalDecisions()
        {
            var fixture = Fixture();
            var metadata = PaymentJson.Default.PaymentDecision;
            var valid = fixture.GetProperty("valid");
            object[] expected = [new Authorized("auth-1"), new Declined("insufficient-funds"), new RequiresReview("review-1")];
            await Assert.That(valid.GetArrayLength()).IsEqualTo(expected.Length);
            for (var i = 0; i < expected.Length; i++)
            {
                var decision = valid[i].Deserialize(metadata);
                await Assert.That(decision.Value).IsEqualTo(expected[i]);
                await Assert.That(JsonSerializer.Serialize(decision, metadata)).IsEqualTo(valid[i].GetRawText());
            }

            var nonBlank = fixture.GetProperty("nonBlank")[0];
            var accepted = nonBlank.Deserialize(metadata);
            await Assert.That(accepted.Value).IsEqualTo(new Declined("\uFEFF"));
            await Assert.That(JsonElement.DeepEquals(JsonSerializer.SerializeToElement(accepted, metadata), nonBlank)).IsTrue();
            await Assert.That(() => JsonSerializer.Serialize(new PaymentDecision(new Declined("\u0085")), metadata)).Throws<JsonException>();

            var retained = fixture.GetProperty("retained");
            var snapshot = retained.Deserialize(PaymentJson.Default.PaymentSnapshot) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(snapshot.InvoiceId).IsEqualTo("old-42");
            await Assert.That(snapshot.Decision.Value).IsEqualTo(new Authorized("auth-42"));
            var replay = JsonSerializer.SerializeToElement(snapshot, PaymentJson.Default.PaymentSnapshot);
            await Assert.That(JsonElement.DeepEquals(retained, replay)).IsTrue();
        }

        [Test]
        public void RejectsUnknownOrMalformedDecisionsBeforeSelectingAnyCase()
        {
            var metadata = PaymentJson.Default.PaymentDecision;
            foreach (var invalid in Fixture().GetProperty("invalid").EnumerateArray())
            {
                Assert.Throws<JsonException>(() => invalid.Deserialize(metadata));
            }

            const string duplicateTag = """
                {"version":1,"tag":"declined","tag":"authorized","schema":"payment.authorized.v1","value":{"authorizationId":"auth-1"}}
                """;
            const string duplicatePayload = """
                {"version":1,"tag":"declined","schema":"payment.declined.v1","value":{"reason":"x","reason":"y"}}
                """;
            Assert.Throws<JsonException>(() => JsonSerializer.Deserialize(duplicateTag, metadata));
            Assert.Throws<JsonException>(() => JsonSerializer.Deserialize(duplicatePayload, metadata));
            Assert.Throws<JsonException>(() => JsonSerializer.Serialize(default(PaymentDecision), metadata));
            Assert.Throws<JsonException>(() => JsonSerializer.Serialize(new PaymentDecision(new Declined("")), metadata));
            Assert.Throws<JsonException>(() => JsonSerializer.Serialize(new PaymentDecision(new Authorized(null!)), metadata));
        }

        [Test]
        public void AmbiguousRegistrationsAndMismatchedFactoriesFailClosed()
        {
            Assert.Throws<ArgumentException>(() => new InvalidConverter("authorized"));
            var options = new JsonSerializerOptions { Converters = { new InvalidConverter("declined") } };
            var valid = Fixture().GetProperty("valid");
            Assert.Throws<JsonException>(() => valid[0].Deserialize<PaymentDecision>(options));
            Assert.Throws<JsonException>(() => JsonSerializer.Serialize(new PaymentDecision(new RequiresReview("r")), options));
        }

        private sealed class InvalidConverter(string secondTag) : WorkflowUnionConverter<PaymentDecision>(
            static decision => decision.Value,
            Define("authorized", "payment.authorized.v1", PaymentJson.Default.Authorized,
                static _ => new PaymentDecision(new Declined("wrong case")), static _ => true),
            Define(secondTag, "payment.declined.v1", PaymentJson.Default.Declined,
                static item => new PaymentDecision(item), static _ => true));
    }
}
#endif
