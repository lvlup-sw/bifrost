using System.Globalization;

using Strategos.Execution;

namespace Strategos.AgentFramework;

internal static class SampleReport
{
    internal static bool Verify(SessionStore store, int distinctScopes)
    {
        int completedCount = 0;
        int rejectedCount = 0;
        bool passed = true;
        foreach (var (session, completed, other) in store.Snapshot())
        {
            Console.WriteLine($"session {session}: {completed.Count} completed, {other.Count} not run");
            for (int index = 0; index < completed.Count; index++)
            {
                var turn = completed[index];
                Console.WriteLine($"  #{turn.Sequence} {turn.Reply}");
                string marker = (index + 1).ToString(CultureInfo.InvariantCulture);
                passed &= turn.Sequence == index + 1 && turn.Reply == $"[{marker}] Noted: {turn.Message}";
            }

            foreach (var turn in other)
            {
                Console.WriteLine($"  #{turn.Sequence} {turn.Status} {turn.Rejection}");
                passed &= turn.Status == TurnStatus.Rejected && turn.Rejection == LocalAdmissionOutcome.FairnessKeyFull;
            }

            completedCount += completed.Count;
            rejectedCount += other.Count;
        }

        Console.WriteLine($"peak concurrent sessions: {store.PeakConcurrentSessions}, distinct scopes: {distinctScopes}");
        return passed && completedCount == 15 && rejectedCount == 3 && distinctScopes == completedCount &&
            store.PeakConcurrentSessions >= 2;
    }
}
