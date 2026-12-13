using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Bifrost.Execution;

namespace Bifrost.ImperativeProbe;

/// <summary>Local approval callbacks supply their own authorization boundary.</summary>
internal sealed class ReviewDesk(IReadOnlySet<string> grants, LocalApprovalDecision decision)
{
    internal LocalApprovalPrompt? Prompt { get; private set; }

    internal ValueTask<LocalApprovalDecision> DecideAsync(LocalApprovalPrompt prompt, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        if (!grants.Contains(prompt.Grant))
        {
            throw new UnauthorizedAccessException(prompt.Grant);
        }

        if (Prompt != null)
        {
            throw new InvalidOperationException("A second business approval was requested.");
        }

        Prompt = prompt;
        return ValueTask.FromResult(decision);
    }
}
