using System.Text.RegularExpressions;

namespace Strategos.Architecture.Tests;

/// <summary>Keep runtime property lowering independent of public fluent entry points and their implementations.</summary>
public sealed class StepPlanDependencyTests
{
    [Test]
    public async Task StepPlansAndGraphAssemblyHaveNoFluentDependencies()
    {
        var sources = RepoTree.Files("src/Bifrost/Steps/Declarations", "*.cs")
            .Append(RepoTree.RequireFile("src/Bifrost/Definitions/TypedWorkflowGraph.cs"))
            .Append(RepoTree.RequireFile("src/Bifrost/Definitions/LoopDefinition.cs"));
        var legacyType = new Regex(
            @"\b(?:Strategos\.Builders|Workflow(?=\s*<)|BranchCase(?=\s*<)|I?WorkflowBuilder|I?LoopBuilder|I?BranchBuilder|" +
            @"I?(?:Loop)?ForkJoinBuilder|I?ForkPathBuilder|I?FailureBuilder|I?Approval(?:Escalation|Rejection)?Builder|" +
            @"I?StepConfiguration(?:Builder)?|I?ContextBuilder|I?RetrievalBuilder|I?DiagnosticFork(?:Builder|AnchorStage|TriggerStage|Closure))\b");
        var hits = RepoTree.Grep(sources, legacyType, SourceText.StripCSharpCommentsAndStrings);
        await Assert.That(hits).IsEmpty().Because(RepoTree.Format(hits));
    }
}
