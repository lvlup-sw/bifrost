using Strategos.Ontology.Events;

namespace Strategos.Ontology.Tests.Events;

public class EventQueryTests
{
    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task OntologyEvent_Create_HasTypeTimestampAndPayload()
    {
        var timestamp = DateTimeOffset.UtcNow;
        var payload = new { Value = 42 };

        var evt = new OntologyEvent("CRM", "Contact", "c-1", "Created", timestamp, payload);

        await Assert.That(evt.Domain).IsEqualTo("CRM");
        await Assert.That(evt.ObjectType).IsEqualTo("Contact");
        await Assert.That(evt.ObjectId).IsEqualTo("c-1");
        await Assert.That(evt.EventType).IsEqualTo("Created");
        await Assert.That(evt.Timestamp).IsEqualTo(timestamp);
        await Assert.That(evt.Payload).IsEqualTo(payload);
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task EventQuery_Create_HasDomainAndObjectType()
    {
        var query = new EventQuery("CRM", "Contact");

        await Assert.That(query.Domain).IsEqualTo("CRM");
        await Assert.That(query.ObjectTypeName).IsEqualTo("Contact");
        await Assert.That(query.ObjectId).IsNull();
        await Assert.That(query.Since).IsNull();
        await Assert.That(query.EventTypes).IsNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task EventQuery_WithSince_FiltersByTime()
    {
        var since = DateTimeOffset.UtcNow.AddHours(-1);

        var query = new EventQuery("CRM", "Contact", Since: since);

        await Assert.That(query.Since).IsEqualTo(since);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task EventQuery_WithEventTypes_FiltersByType()
    {
        var eventTypes = new List<string> { "Created", "Updated" };

        var query = new EventQuery("CRM", "Contact", EventTypes: eventTypes);

        await Assert.That(query.EventTypes).IsNotNull();
        await Assert.That(query.EventTypes!).HasCount().EqualTo(2);
    }
}
