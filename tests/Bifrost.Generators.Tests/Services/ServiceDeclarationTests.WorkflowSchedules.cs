using System.Text.Json.Nodes;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Tests.Shared;

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    [Test]
    public async Task WorkflowScheduleTargetMatchesPortableJson()
    {
        var authored = Run(Declaration);
        await Assert.That(authored.Diagnostics.ExceptReviewReducers()).IsEmpty();
        var golden = Fixture("exports.service.json");
        var canonical = ServiceCompiler.CompileJson(golden).Service ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(PortableJson(authored)).IsEqualTo(canonical.PortableJson);
        var nightly = canonical.Graph.Schedules.Single(schedule => schedule.Key == "nightly");
        await Assert.That(nightly.Target).IsEqualTo(ScheduleTargetKind.Workflow);
        await Assert.That(nightly.Job).IsEqualTo(new VersionedKey("export", 1));
        await Assert.That((nightly.Input ?? throw new InvalidOperationException("Expected non-null value.")).OutputSchema).IsEqualTo("exports.state.v1");
        await Assert.That(canonical.Dispatcher.Schedules.Single(schedule => schedule.Key == "nightly").Target)
            .IsEqualTo(ScheduleTargetKind.Workflow);
    }

    [Test]
    public async Task JobSchedulesOmitTheirTargetSoEarlierDigestsHold()
    {
        var json = JsonNode.Parse(Fixture("exports.service.json"))!;
        var schedules = json["schedules"]!.AsArray();
        await Assert.That((schedules.Single(schedule => (string)(schedule ?? throw new InvalidOperationException("Expected non-null value."))["key"]! == "daily") ?? throw new InvalidOperationException("Expected non-null value."))["target"]!.GetValue<string>()).IsEqualTo("Job");
        var compiled = ServiceCompiler.CompileJson(json.ToJsonString()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(compiled.PortableJson).DoesNotContain("\"target\":\"Job\"");
        foreach (var schedule in schedules)
        {
            if ((string)TestValue.Required(schedule)["key"]! != "nightly")
            {
                schedule.AsObject().Remove("target");
            }
        }

        await Assert.That((ServiceCompiler.CompileJson(json.ToJsonString()).Service ?? throw new InvalidOperationException("Expected non-null value.")).Digest).IsEqualTo(compiled.Digest);
    }

    [Test]
    public async Task WorkflowScheduleTargetMustBeIncluded()
    {
        const string included = "[Service(\"exports\"), IncludesWorkflow(typeof(Export))]";
        await Assert.That(Declaration).Contains(included);
        var result = Run(Declaration.Replace(included, "[Service(\"exports\")]", StringComparison.Ordinal));
        await Assert.That(result.Diagnostics.Any(d => d.Id == "BF112")).IsTrue();
        await Assert.That(result.GeneratedTrees).IsEmpty();
    }

    [Test]
    [Arguments("outputSchema", "exports.request.v1")]
    [Arguments("job", "missing")]
    public async Task PortableWorkflowScheduleMustMatchTheWorkflowState(string field, string value)
    {
        var json = JsonNode.Parse(Fixture("exports.service.json"))!;
        var nightly = json["schedules"]!.AsArray().Single(schedule => (string)(schedule ?? throw new InvalidOperationException("Expected non-null value."))["key"]! == "nightly") ?? throw new InvalidOperationException("Expected non-null value.");
        if (field == "job")
        {
            nightly["job"]!["name"] = value;
        }
        else
        {
            nightly["input"]!["outputSchema"] = value;
        }

        var compiled = ServiceCompiler.CompileJson(json.ToJsonString());
        await Assert.That(compiled.Service).IsNull();
        await Assert.That(compiled.Diagnostics.Any(d => d.Code == "BF112")).IsTrue();
    }
}
