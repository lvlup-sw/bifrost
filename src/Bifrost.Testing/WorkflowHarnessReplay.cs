using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Execution;
using Bifrost.Services;

namespace Bifrost.Testing;

/// <summary>Retains one effect per node occurrence so independent fork arms may complete in either order.</summary>
internal sealed class WorkflowHarnessReplay
{
    private readonly ConcurrentDictionary<(VersionedKey Workflow, string Node, LocalWorkflowRunner.ReplayId Kind), int> counts = new();
    private readonly ConcurrentDictionary<(VersionedKey Workflow, string Node, LocalWorkflowRunner.ReplayId Kind, int Visit), Guid> identities = new();
    private readonly ConcurrentDictionary<Guid, Journal> journals = new();
    private readonly InMemoryAttemptStepMemoizer steps = new(int.MaxValue);

    internal Guid NextIdentity(VersionedKey workflow, string node, LocalWorkflowRunner.ReplayId kind)
    {
        int visit = this.counts.AddOrUpdate((workflow, node, kind), 1, static (_, count) => checked(count + 1));
        return this.identities.GetOrAdd((workflow, node, kind, visit), static _ => Guid.NewGuid());
    }

    internal void Rewind()
    {
        this.counts.Clear();
        foreach (var journal in this.journals.Values)
        {
            journal.Cursor = 0;
            journal.Divergent = false;
        }
    }

    internal void VerifyComplete()
    {
        if (this.journals.Values.Any(journal => journal.Divergent || journal.Cursor != journal.Outcomes.Count))
        {
            throw new InvalidOperationException("Restart diverged from the recorded workflow attempts.");
        }
    }

    internal JobAttemptContext Pin(JobAttemptContext context) => context with { StepMemoizer = this.steps };

    internal void Record(VersionedKey job, JsonElement request, Guid effect, JsonElement result, ExceptionDispatchInfo? error) =>
        this.For(effect).Outcomes.Add(new(job, request, result, error));

    internal TResult Read<TResult>(VersionedKey job, JsonElement request, JobAttemptContext context, JsonTypeInfo<TResult> reader)
    {
        var journal = this.For(context.EffectId);
        if (journal.Divergent || journal.Cursor >= journal.Outcomes.Count)
        {
            journal.Divergent = true;
            throw new InvalidOperationException("Restart reached an unexpected job.");
        }

        journal.Divergent = true;
        var saved = journal.Outcomes[journal.Cursor];
        if (saved.Job != job || !JsonElement.DeepEquals(saved.Request, request))
        {
            throw new InvalidOperationException("Restart changed the job or input.");
        }

        var result = saved.Error is null ? saved.Result.Deserialize(reader) : default;
        if (saved.Error is null && !JsonElement.DeepEquals(saved.Result, JsonSerializer.SerializeToElement(result!, reader)))
        {
            throw new InvalidOperationException("Restart changed the recorded result.");
        }

        journal.Cursor++;
        journal.Divergent = false;
        saved.Error?.Throw();
        return result!;
    }

    private Journal For(Guid effect) => this.journals.GetOrAdd(effect, static _ => new());

    // Attempts within one effect are sequential. Other arms never share this cursor.
    private sealed class Journal
    {
        internal List<Outcome> Outcomes { get; } = [];
        internal int Cursor { get; set; }
        internal bool Divergent { get; set; }
    }

    private sealed record Outcome(VersionedKey Job, JsonElement Request, JsonElement Result, ExceptionDispatchInfo? Error);
}
