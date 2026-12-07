using Strategos.Ontology;
using Strategos.Ontology.Builder;

namespace Strategos.PrAssurance;

internal sealed class AssuranceOntology : DomainOntology
{
    public override string DomainName => "pr-assurance";

    public static ObjectType<AssuranceCaseUpdate> CaseUpdate { get; } = new(type =>
    {
        type.Key(update => update.Id);
        type.Property(update => update.RunId);
        type.Property(update => update.Schema);
        type.Property(update => update.PayloadDigest);
    });

    public static ObjectType<PatchPublicationIntent> PublicationIntent { get; } = new(type =>
    {
        type.Key(intent => intent.Id);
        type.Property(intent => intent.Snapshot);
        type.Property(intent => intent.Candidate);
        type.Property(intent => intent.Decision);
    });

    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object(CaseUpdate.Configure);
        builder.Object(PublicationIntent.Configure);
    }
}
