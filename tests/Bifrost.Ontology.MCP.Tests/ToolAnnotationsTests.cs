namespace Strategos.Ontology.MCP.Tests;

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

        await Assert.That(annotations.ReadOnlyHint).IsEqualTo(true);
        await Assert.That(annotations.DestructiveHint).IsEqualTo(false);
        await Assert.That(annotations.IdempotentHint).IsEqualTo(true);
        await Assert.That(annotations.OpenWorldHint).IsEqualTo(false);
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
