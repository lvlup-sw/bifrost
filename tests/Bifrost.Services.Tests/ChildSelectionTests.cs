using System.Text.Json;
using Bifrost.Execution.Continuation;

namespace Bifrost.Services.Tests;

public sealed class ChildSelectionTests
{
    [Test]
    [Arguments("""{"starts":[],"eligible":[]}""")]
    [Arguments("""{"starts":[],"eligible":["other"]}""")]
    [Arguments("""{"starts":[],"eligible":["A","A"]}""")]
    [Arguments("""{"starts":[{"key":"A","input":1}],"eligible":["A"]}""")]
    [Arguments("""{"starts":[{"key":"B","input":1},{"key":"C","input":2}],"eligible":["B"]}""")]
    [Arguments("""{"starts":[],"eligible":[],"complete":true}""")]
    public async Task RejectUnknownRepeatedExcessOrAbandonedHandles(string json)
    {
        using var document = JsonDocument.Parse(json);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            Task.FromResult(ChildSelectionRules.Read(document.RootElement, ["A"], 2)));
    }
}
