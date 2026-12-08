using Bifrost.Ontology.Provenance;

namespace Bifrost.Ontology.Tests.Provenance;

/// <summary>
/// DR-16 (T23, #126): W3C PROV-DM CORE provenance on a reified association — the
/// 3 types (Entity / Activity / Agent) and the 7 core relations, with the reified
/// association ≅ the qualified-influence node and the asserting agent sourced from
/// the host-supplied string-valued agent identity callback.
/// Bundles / Collections are deliberately out of scope.
/// </summary>
public class ProvCoreTests
{
    [Test]
    public async Task Provenance_AttachAndQuery_AgentActivityReason_FromCurrentAgentIdentity()
    {
        var currentAgent = "spiffe://td/workflow/wf-1/step/Drafting";
        var recorder = new AssociationProvenanceRecorder(() => currentAgent);

        var provenance = recorder.Attach(
            associationId: "emp-1",
            activityId: "wf-1/step/Drafting",
            reason: "promoted from candidate after interview loop");

        await Assert.That(provenance.Entity.Id).IsEqualTo("emp-1");

        await Assert.That(provenance.Agent).IsNotNull();
        await Assert.That(provenance.Agent!.Id).IsEqualTo("spiffe://td/workflow/wf-1/step/Drafting");

        await Assert.That(provenance.Activity.Id).IsEqualTo("wf-1/step/Drafting");

        await Assert.That(provenance.Reason).IsEqualTo("promoted from candidate after interview loop");

        await Assert.That(provenance.Influences.Select(i => i.Relation))
            .Contains(ProvRelation.WasGeneratedBy);
        await Assert.That(provenance.Influences.Select(i => i.Relation))
            .Contains(ProvRelation.WasAttributedTo);
        await Assert.That(provenance.Influences.Select(i => i.Relation))
            .Contains(ProvRelation.WasAssociatedWith);
    }

    // No envelope / no agent context active: the seam returns null. Provenance
    // must NOT fabricate an agent — wasAttributedTo is simply absent.
    //
    // The OTHER agent-bearing relation (the activity's responsible agent) is also
    // absent — no agent means neither agent-binding relation is fabricated.
    //
    // The activity-generation relation still holds (no agent required for it).
    [Test]
    public async Task Provenance_NoActiveAgent_AgentIsNull_NotInvented()
    {
        var recorder = new AssociationProvenanceRecorder(() => null);

        var provenance = recorder.Attach(
            associationId: "emp-2",
            activityId: "wf-1/step/Ingest",
            reason: "bulk import");

        await Assert.That(provenance.Agent).IsNull();
        await Assert.That(provenance.Influences.Select(i => i.Relation))
            .DoesNotContain(ProvRelation.WasAttributedTo);
        await Assert.That(provenance.Influences.Select(i => i.Relation))
            .DoesNotContain(ProvRelation.WasAssociatedWith);
        await Assert.That(provenance.Influences.Select(i => i.Relation))
            .Contains(ProvRelation.WasGeneratedBy);
    }

    // PROV-DM core is exactly seven relations (Bundles/Collections excluded).
    // Guard the enum surface so a future edit that adds a non-core relation or
    // drops a core one is caught.
    [Test]
    public async Task ProvRelation_CoversTheSevenPrimDmCoreRelations()
    {
        var relations = Enum.GetValues<ProvRelation>();

        await Assert.That(relations.Length).IsEqualTo(7);
        await Assert.That(relations).Contains(ProvRelation.WasGeneratedBy);
        await Assert.That(relations).Contains(ProvRelation.Used);
        await Assert.That(relations).Contains(ProvRelation.WasInformedBy);
        await Assert.That(relations).Contains(ProvRelation.WasDerivedFrom);
        await Assert.That(relations).Contains(ProvRelation.WasAttributedTo);
        await Assert.That(relations).Contains(ProvRelation.WasAssociatedWith);
        await Assert.That(relations).Contains(ProvRelation.ActedOnBehalfOf);
    }

    // INV-7: two attachments with identical inputs (same fixed agent seam)
    // produce structurally-equal provenance — the record carries no hidden
    // mutable / wall-clock state.
    [Test]
    public async Task Provenance_IsImmutable_StructurallyEqual()
    {
        var recorder = new AssociationProvenanceRecorder(() => "agent-x");

        var a = recorder.Attach("emp-1", "act-1", "r");
        var b = recorder.Attach("emp-1", "act-1", "r");

        await Assert.That(a).IsEqualTo(b);
    }
}
