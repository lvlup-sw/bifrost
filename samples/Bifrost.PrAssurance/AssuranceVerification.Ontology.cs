using Microsoft.Extensions.DependencyInjection;
using Bifrost.Ontology;
using Bifrost.Ontology.Builder;
using Bifrost.Ontology.Configuration;
using Bifrost.Ontology.Query;

namespace Bifrost.PrAssurance;

internal static partial class AssuranceVerification
{
    private static void VerifyOntology(IServiceProvider services)
    {
        using var baseline = new ServiceCollection()
            .AddOntology(options => options.AddDomain<NativeOntology>())
            .BuildServiceProvider();
        var expected = baseline.GetRequiredService<OntologyGraph>();
        var actual = services.GetRequiredService<OntologyGraph>();
        Require(actual.Version == expected.Version, "Property and native ontology graph hashes differ.");

        var types = services.GetRequiredService<IOntologyQuery>().GetObjectTypes("pr-assurance");
        Require(types.Count == 2, "The coordinator must expose both PR Assurance object types.");
        foreach (var type in types)
        {
            var native = expected.GetObjectType(type.DomainName, type.Name);
            Require(native is not null && type.ClrType == native.ClrType &&
                type.KeyProperty?.Name == "Id" && native.KeyProperty?.Name == type.KeyProperty.Name &&
                type.Properties.Select(p => (p.Name, p.PropertyType)).SequenceEqual(
                    native.Properties.Select(p => (p.Name, p.PropertyType))),
                $"The query model for {type.Name} differs from native registration.");
        }

        var id = Guid.NewGuid();
        var update = new AssuranceCaseUpdate(id, Guid.NewGuid(), "test", "digest");
        var caseUpdateType = actual.GetObjectType("pr-assurance", nameof(AssuranceCaseUpdate))
            ?? throw new InvalidOperationException("Missing AssuranceCaseUpdate object type.");
        var idAccessor = caseUpdateType.IdAccessor
            ?? throw new InvalidOperationException("Missing IdAccessor on AssuranceCaseUpdate.");
        Require(Equals(idAccessor(update), id),
            "The ontology could not read the persisted case update's identity.");
    }

    private sealed class NativeOntology : DomainOntology
    {
        public override string DomainName => "pr-assurance";

        protected override void Define(IOntologyBuilder builder)
        {
            builder.Object<AssuranceCaseUpdate>(type =>
            {
                type.Key(update => update.Id);
                type.Property(update => update.RunId);
                type.Property(update => update.Schema);
                type.Property(update => update.PayloadDigest);
            });

            builder.Object<PatchPublicationIntent>(type =>
            {
                type.Key(intent => intent.Id);
                type.Property(intent => intent.Snapshot);
                type.Property(intent => intent.Candidate);
                type.Property(intent => intent.Decision);
            });
        }
    }
}
