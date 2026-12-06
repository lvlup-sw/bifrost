using Strategos.Generators.ServiceModel;

namespace Strategos.Generators.Services;

internal static partial class ServiceDeclarationPipeline
{
    private static void AppendApprovalReviews(StringBuilder source, IReadOnlyList<ApprovalReviewContract> reviews)
    {
        if (reviews.Count == 0)
        {
            return;
        }

        source.Append("    public static global::System.Collections.Immutable.ImmutableArray<global::Strategos.Services.Routes.ApprovalReviewContract> ApprovalReviews { get; } =\n    [\n");
        foreach (var review in reviews.OrderBy(review => review.Workflow.Name, StringComparer.Ordinal)
            .ThenBy(review => review.Workflow.Version).ThenBy(review => review.Node, StringComparer.Ordinal))
        {
            source.Append("        new(").Append(Quoted(review.ServiceKey)).Append(", new(").Append(Quoted(review.Workflow.Name))
                .Append(", ").Append(review.Workflow.Version).Append("), ").Append(Quoted(review.Node)).Append(", ")
                .Append(Quoted(review.RequiredGrant)).Append(", ").Append(Quoted(review.ApproverId)).Append(", ")
                .Append(Quoted(review.Prompt)).Append(",\n        [\n");
            foreach (var option in review.Options)
            {
                source.Append("            new(").Append(Quoted(option.OptionId)).Append(", ").Append(Quoted(option.Label)).Append(", ")
                    .Append(Quoted(option.Description)).Append(", global::Strategos.Models.ApprovalDecision.").Append(option.Decision).Append("),\n");
            }

            source.Append("        ]),\n");
        }

        source.Append("    ];\n");
    }
}
