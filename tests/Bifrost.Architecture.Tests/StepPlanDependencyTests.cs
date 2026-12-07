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
        var hits = new List<Hit>();
        foreach (var file in sources)
        {
            var normalized = SourceText.StripCSharpCommentsAndStrings(File.ReadAllText(file));
            var relative = RepoTree.Relative(file);
            foreach (Match match in legacyType.Matches(normalized))
            {
                int line = 1;
                for (int i = 0; i < match.Index; i++)
                {
                    if (normalized[i] == '\n')
                    {
                        line++;
                    }
                }

                hits.Add(new Hit(relative, line, match.Value));
            }
        }

        await Assert.That(hits).IsEmpty().Because(RepoTree.Format(hits));
    }
}
