using System.Collections.Immutable;
using System.Text.Json.Serialization;

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel;
#else
using Bifrost.Models;

namespace Bifrost.Services.Routes;
#endif

/// <summary>One displayed option and the decision it requests from the approval gate.</summary>
public sealed record ApprovalReviewOption(string OptionId, string Label, string Description,
    [property: JsonRequired, JsonConverter(typeof(JsonStringEnumConverter<ApprovalDecision>))] ApprovalDecision Decision);

/// <summary>Identifies a review and its ordered choices independently of CLR names.</summary>
public sealed class ApprovalReviewContract
{
    /// <summary>Creates a review description for a particular service, workflow version and approval node.</summary>
    public ApprovalReviewContract(string serviceKey, VersionedKey workflow, string node, string requiredGrant,
        string approverId, string prompt, ImmutableArray<ApprovalReviewOption> options)
    {
        ServiceKey = PortableIdentity.RequireIdentifier(serviceKey);
        Workflow = workflow ?? throw new ArgumentNullException(nameof(workflow));
        Node = PortableIdentity.RequireIdentifier(node);
        RequiredGrant = PortableIdentity.RequireIdentifier(requiredGrant);
        ApproverId = PortableIdentity.RequireIdentifier(approverId);
        Prompt = string.IsNullOrWhiteSpace(prompt) ? throw new ArgumentException("Supply a review prompt.", nameof(prompt)) : prompt;
        ValidateOptions(options);
        Options = options;
    }

    internal static void ValidateOptions(ImmutableArray<ApprovalReviewOption> options)
    {
        if (options.IsDefaultOrEmpty)
        {
            throw new ArgumentException("Supply review options.", nameof(options));
        }

        var ids = new HashSet<string>(StringComparer.Ordinal);
        foreach (var option in options)
        {
            if (option is null || !ids.Add(PortableIdentity.RequireIdentifier(option.OptionId)) ||
                string.IsNullOrWhiteSpace(option.Label) || string.IsNullOrWhiteSpace(option.Description) ||
                option.Decision is not (ApprovalDecision.Approved or ApprovalDecision.Rejected))
            {
                throw new ArgumentException("Each review option needs a unique ID, label, description and an approved or rejected decision.", nameof(options));
            }
        }

        if (!options.Any(option => option.Decision == ApprovalDecision.Approved) ||
            !options.Any(option => option.Decision == ApprovalDecision.Rejected))
        {
            throw new ArgumentException("Supply at least one approved and one rejected option.", nameof(options));
        }
    }

    /// <summary>Gets the service key.</summary>
    public string ServiceKey { get; }
    /// <summary>Gets the stable workflow key and version.</summary>
    public VersionedKey Workflow { get; }
    /// <summary>Gets the approval node key.</summary>
    public string Node { get; }
    /// <summary>Gets the grant checked by the coordinator when accepting a decision.</summary>
    public string RequiredGrant { get; }
    /// <summary>Gets the stable reviewer identity.</summary>
    public string ApproverId { get; }
    /// <summary>Gets the text displayed to the reviewer.</summary>
    public string Prompt { get; }
    /// <summary>Gets the choices in presentation order.</summary>
    public ImmutableArray<ApprovalReviewOption> Options { get; }

    /// <summary>Returns the requested decision. The coordinator still validates the caller and pending visit.</summary>
    public ApprovalDecision DecisionFor(string optionId) => Resolve(Options, optionId);

    internal static ApprovalDecision Resolve(ImmutableArray<ApprovalReviewOption> options, string optionId)
    {
        ApprovalReviewOption? match = null;
        foreach (var option in options)
        {
            if (option.OptionId != optionId)
            {
                continue;
            }

            if (match is not null)
            {
                throw new InvalidOperationException("Sequence contains more than one matching element");
            }

            match = option;
        }

        return match?.Decision ?? throw new ArgumentException("Unknown approval option ID.", nameof(optionId));
    }
}
