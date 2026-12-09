namespace Bifrost.Ontology.MCP.Tests;

public class ToolAnnotationsTests
{
    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task ToolAnnotations_Construction_StoresAllFourHints()
    {
        var annotations = new ToolAnnotations(
            ReadOnlyHint: true,
            DestructiveHint: false,
            IdempotentHint: true,
            OpenWorldHint: false);

        await Assert.That(annotations.ReadOnlyHint).IsTrue();
        await Assert.That(annotations.DestructiveHint).IsFalse();
        await Assert.That(annotations.IdempotentHint).IsTrue();
        await Assert.That(annotations.OpenWorldHint).IsFalse();
    }

    // Arrange
    //
    // Act & Assert — record value semantics
    [Test]
    public async Task ToolAnnotations_RecordEquality_HoldsForSameInputs()
    {
        var a = new ToolAnnotations(true, false, true, false);
        var b = new ToolAnnotations(true, false, true, false);

        await Assert.That(a == b).IsTrue();
        await Assert.That(a.Equals(b)).IsTrue();
    }
}
