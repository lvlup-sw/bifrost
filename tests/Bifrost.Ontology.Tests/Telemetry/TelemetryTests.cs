using Strategos.Ontology.ObjectSets;
using Strategos.Ontology.Telemetry;

namespace Strategos.Ontology.Tests.Telemetry;

public class TelemetryTests
{
    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task OntologyTelemetryContext_Create_HasAllRequiredFields()
    {
        var links = new List<string> { "Contacts" };
        var events = new List<string> { "Created" };

        var context = new OntologyTelemetryContext(
            Domain: "CRM",
            ObjectType: "Deal",
            ActionName: "Close",
            TraversedLinks: links,
            ProducedEvents: events,
            QueryDepth: 2,
            InclusionLevel: ObjectSetInclusion.Full);

        await Assert.That(context.Domain).IsEqualTo("CRM");
        await Assert.That(context.ObjectType).IsEqualTo("Deal");
        await Assert.That(context.ActionName).IsEqualTo("Close");
        await Assert.That(context.TraversedLinks).HasCount().EqualTo(1);
        await Assert.That(context.ProducedEvents).HasCount().EqualTo(1);
        await Assert.That(context.QueryDepth).IsEqualTo(2);
        await Assert.That(context.InclusionLevel).IsEqualTo(ObjectSetInclusion.Full);
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task OntologyTelemetryContext_TraversedLinks_DefaultsEmpty()
    {
        var context = new OntologyTelemetryContext(
            Domain: "CRM",
            ObjectType: "Contact");

        await Assert.That(context.TraversedLinks).HasCount().EqualTo(0);
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task OntologyTelemetryContext_ProducedEvents_DefaultsEmpty()
    {
        var context = new OntologyTelemetryContext(
            Domain: "CRM",
            ObjectType: "Contact");

        await Assert.That(context.ProducedEvents).HasCount().EqualTo(0);
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task IOntologyMetrics_InterfaceExists()
    {
        var type = typeof(IOntologyMetrics);

        await Assert.That(type.IsInterface).IsTrue();
    }
}
