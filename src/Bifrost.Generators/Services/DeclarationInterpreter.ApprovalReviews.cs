using Microsoft.CodeAnalysis.Operations;
using Bifrost.Generators.ServiceModel;

namespace Bifrost.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    internal List<ApprovalReviewContract> ApprovalReviews { get; } = [];

    private void ReadApprovalReview(string service, VersionedKey workflow, RouteNode node, string grant)
    {
        if (!Members(node.Creation).TryGetValue("Review", out var value) || IsAbsent(value))
        {
            return;
        }

        this.ReadApprovalReviewValue(service, workflow, node.Key, grant, value);
    }

    private void ReadApprovalReviewValue(string service, VersionedKey workflow, string nodeKey, string grant, IOperation value)
    {
        if (Unwrap(value) is not IObjectCreationOperation { Type: { } type } creation || !this.HasType(type, "ApprovalReview`1"))
        {
            throw Unsupported(value, "Declare the typed approval review directly on the gate.");
        }

        var settings = Members(creation);
        if (!settings.TryGetValue("Prompt", out var prompt) || !settings.TryGetValue("Options", out var choices))
        {
            throw Unsupported(value, "Supply the review prompt and ordered option collection.");
        }

        var options = Elements(choices).Select(element =>
        {
            var option = Constructed(element);
            return new ApprovalReviewOption(this.ConstructorArg<string>(option, 0), this.ConstructorArg<string>(option, 1),
                this.ConstructorArg<string>(option, 2), (ApprovalDecision)this.ConstructorArg<int>(option, 3));
        }).ToImmutableArray();

        try
        {
            this.ApprovalReviews.Add(new(service, workflow, nodeKey, grant, this.ConstructorArg<string>(creation, 0),
                this.Value<string>(prompt), options));
        }
        catch (ArgumentException invalid)
        {
            throw Unsupported(value, invalid.Message);
        }
    }
}
