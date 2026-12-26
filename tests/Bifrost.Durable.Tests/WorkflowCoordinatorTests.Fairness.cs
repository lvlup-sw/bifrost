using System.Text.Json.Serialization;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private static string ConversationKey(int value) => value % 2 == 0 ? "conversation/α" : "conversation/β";
}

[JsonSerializable(typeof(int))]
internal sealed partial class FixtureFairnessJson : JsonSerializerContext;
