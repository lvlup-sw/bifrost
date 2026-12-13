using Bifrost.Execution;
using Bifrost.Services.Routes;

namespace Bifrost.Experimental;

/// <summary>Compiler intrinsics for a durable method. None schedules CLR work.</summary>
public sealed class WorkflowContext
{
    /// <summary>Declares a durable delay.</summary>
    public ValueTask DelayAsync(string key, TimeSpan delay) => throw DeclarationBuilder<object>.Forbidden();

    /// <summary>Declares a typed dispatch and its unsuccessful execution paths.</summary>
    public ValueTask<TResult> DispatchAsync<TInput, TResult>(
        string key,
        Job<TInput, TResult> job,
        TInput input,
        DateTimeOffset deadline,
        int maxAttempts = 1,
        string? onFailure = null,
        string? onCancelled = null,
        string? onSuperseded = null,
        string? onReviewRequired = null,
        string? success = null,
        Type? reducers = null) => throw DeclarationBuilder<TResult>.Forbidden();

    /// <summary>Declares a single occurrence using the job key.</summary>
    public ValueTask<TResult> DispatchAsync<TInput, TResult>(
        Job<TInput, TResult> job,
        TInput input,
        DateTimeOffset deadline,
        int maxAttempts = 1,
        string? onFailure = null,
        string? onCancelled = null,
        string? onSuperseded = null,
        string? onReviewRequired = null,
        string? success = null,
        Type? reducers = null) => throw DeclarationBuilder<TResult>.Forbidden();

    /// <summary>Declares a durable business wait that advances on delivery or timeout.</summary>
    public ValueTask<SignalResult<T>> WaitForSignalAsync<T>(string key, WorkflowSignal<T> signal, TimeSpan timeout, string? onTimedOut = null) =>
        throw DeclarationBuilder<T>.Forbidden();

    /// <summary>Declares a human decision.</summary>
    public ValueTask<bool> ApproveAsync(string key, string permission, TimeSpan timeout) =>
        throw DeclarationBuilder<bool>.Forbidden();

    /// <summary>Records a state transition using a static binding.</summary>
    public void Step<T>(string key, T state) => throw DeclarationBuilder<T>.Forbidden();

    /// <summary>Assigns an identity to a closed enum choice.</summary>
    public T Route<T>(string key, T choice) where T : struct, Enum => throw DeclarationBuilder<T>.Forbidden();

    /// <summary>Assigns a stable edge label to the enclosing case.</summary>
    public void Label(string label) => throw DeclarationBuilder<object>.Forbidden();

    /// <summary>Identifies a boolean choice over immutable state.</summary>
    public bool Decide(string key, bool condition) => throw DeclarationBuilder<bool>.Forbidden();

    /// <summary>Marks the impossible default of a checked closed enum switch.</summary>
    public T Unreachable<T>() => throw DeclarationBuilder<T>.Forbidden();

    /// <summary>Names a terminal result.</summary>
    public T Finish<T>(string key, T state) => throw DeclarationBuilder<T>.Forbidden();
}
