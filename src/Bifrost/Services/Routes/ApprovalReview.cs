using System.Collections.Immutable;
using Strategos.Models;

namespace Strategos.Services.Routes;

/// <summary>Describes a review in the authoring application and associates its marker with a stable reviewer ID.</summary>
public abstract class ApprovalReview
{
    private protected ApprovalReview(string approverId) => ApproverId = PortableIdentity.RequireIdentifier(approverId);

    /// <summary>Gets the stable reviewer ID sent to clients.</summary>
    public string ApproverId { get; }

    /// <summary>Gets the application marker for this reviewer.</summary>
    public abstract Type ApproverType { get; }

    /// <summary>Gets the text shown to the reviewer.</summary>
    public required string Prompt { get; init; }

    /// <summary>Gets the choices in presentation order.</summary>
    public required ImmutableArray<ApprovalReviewOption> Options
    {
        get;
        init
        {
            ApprovalReviewContract.ValidateOptions(value);
            field = value;
        }
    }

    /// <summary>Resolves a selected option to the decision sent for authorization.</summary>
    public ApprovalDecision DecisionFor(string optionId) => ApprovalReviewContract.Resolve(Options, optionId);
}

/// <summary>Associates an application reviewer type with its stable public identity.</summary>
public sealed class ApprovalReview<TApprover>(string approverId) : ApprovalReview(approverId)
{
    /// <inheritdoc/>
    public override Type ApproverType => typeof(TApprover);
}
