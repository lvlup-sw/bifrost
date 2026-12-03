using System.Globalization;
using System.Runtime.CompilerServices;

using Microsoft.Extensions.AI;

namespace Strategos.AgentFramework;

internal sealed class ScriptedChatClient : IChatClient
{
    internal const string TimeoutPrompt = "Wait for the attempt timeout";

    private readonly TaskCompletionSource burstStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource releaseBurst = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource timeoutStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int calls;
    private int timeoutCalls;

    internal Task BurstStarted => this.burstStarted.Task;

    internal Task TimeoutStarted => this.timeoutStarted.Task;

    internal int TimeoutCalls => Volatile.Read(ref this.timeoutCalls);

    internal void CompleteBurst() => this.releaseBurst.TrySetResult();

    public async Task<ChatResponse> GetResponseAsync(IEnumerable<ChatMessage> messages, ChatOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        var history = messages.Where(message => message.Role == ChatRole.User).ToArray();
        string last = history.Length == 0 ? string.Empty : history[^1].Text;
        if (last == TimeoutPrompt)
        {
            Interlocked.Increment(ref this.timeoutCalls);
            this.timeoutStarted.TrySetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
        }

        if (Interlocked.Increment(ref this.calls) == 3)
        {
            this.burstStarted.TrySetResult();
        }

        await this.releaseBurst.Task.WaitAsync(cancellationToken);
        string count = history.Length.ToString(CultureInfo.InvariantCulture);
        return new ChatResponse(new ChatMessage(ChatRole.Assistant, $"[{count}] Noted: {last}"));
    }

    public async IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(IEnumerable<ChatMessage> messages,
        ChatOptions? options = null, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        var response = await this.GetResponseAsync(messages, options, cancellationToken);
        foreach (var update in response.ToChatResponseUpdates())
        {
            yield return update;
        }
    }

    public object? GetService(Type serviceType, object? serviceKey = null) =>
        serviceKey is null && serviceType.IsInstanceOfType(this) ? this : null;

    public void Dispose()
    {
    }
}
