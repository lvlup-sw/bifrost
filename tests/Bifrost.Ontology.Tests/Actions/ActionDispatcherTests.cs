using Strategos.Ontology.Actions;

namespace Strategos.Ontology.Tests.Actions;

public class ActionDispatcherTests
{
    private static readonly ActionPrincipal Principal = new("User", "user-1");

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task ActionContext_Create_HasDomainObjectTypeAndAction()
    {
        var context = new ActionContext(Principal, "CRM", "Contact", "c-1", "SendEmail");

        await Assert.That(context.Domain).IsEqualTo("CRM");
        await Assert.That(context.ObjectType).IsEqualTo("Contact");
        await Assert.That(context.ObjectId).IsEqualTo("c-1");
        await Assert.That(context.ActionName).IsEqualTo("SendEmail");
        await Assert.That(context.Principal).IsSameReferenceAs(Principal);
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task ActionResult_Success_IsSuccessTrue()
    {
        var result = new ActionResult(true, Result: "done");

        await Assert.That(result.IsSuccess).IsTrue();
        await Assert.That(result.Result).IsEqualTo("done");
        await Assert.That(result.Error).IsNull();
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task ActionResult_Failure_IsSuccessFalseWithError()
    {
        var result = new ActionResult(false, Error: "Something went wrong");

        await Assert.That(result.IsSuccess).IsFalse();
        await Assert.That(result.Result).IsNull();
        await Assert.That(result.Error).IsEqualTo("Something went wrong");
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task IActionDispatcher_DispatchAsync_MethodSignatureExists()
    {
        var dispatcher = Substitute.For<IActionDispatcher>();
        var context = new ActionContext(Principal, "CRM", "Contact", "c-1", "SendEmail");
        var request = new { To = "test@example.com" };
        dispatcher.DispatchAsync(context, request, Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(new ActionResult(true, Result: "sent")));

        var result = await dispatcher.DispatchAsync(context, request, CancellationToken.None);

        await Assert.That(result.IsSuccess).IsTrue();
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task ActionContext_Options_DefaultsToNull()
    {
        var context = new ActionContext(Principal, "CRM", "Contact", "c-1", "SendEmail");

        await Assert.That(context.Options).IsNull();
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task ActionContext_Options_CanEnforcePreconditions()
    {
        var options = new ActionDispatchOptions { EnforcePreconditions = true };
        var context = new ActionContext(Principal, "CRM", "Contact", "c-1", "SendEmail", options);

        await Assert.That(context.Options).IsNotNull();
        await Assert.That(context.Options!.EnforcePreconditions).IsTrue();
    }

    [Test]
    public async Task ActionContext_MissingPrincipal_Throws()
    {
        await Assert.That(() => new ActionContext(null!, "CRM", "Contact", "c-1", "SendEmail"))
            .Throws<ArgumentNullException>();
    }

    // Arrange & Act
    // Assert
    [Test]
    public async Task ActionDispatchOptions_Default_EnforcesPreconditions()
    {
        var options = ActionDispatchOptions.Default;

        await Assert.That(options.EnforcePreconditions).IsTrue();
        await Assert.That(new ActionDispatchOptions().EnforcePreconditions).IsTrue();
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task ActionDispatchOptions_WithInit_SetsEnforcePreconditions()
    {
        var options = new ActionDispatchOptions { EnforcePreconditions = true };

        await Assert.That(options.EnforcePreconditions).IsTrue();
    }
}
