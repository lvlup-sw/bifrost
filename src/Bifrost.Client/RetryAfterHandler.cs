using System.Net;
using Bifrost.Concurrency;

namespace Bifrost.Client;

/// <summary>Retries safe outbound reads when an upstream Retry-After fits the logical request budget.</summary>
public sealed class RetryAfterHandler : DelegatingHandler
{
    private readonly TimeProvider clock;
    private readonly TimeSpan budget;
    private readonly int maxRetries;

    /// <summary>Creates an opt-in handler for an HTTP client with one total request budget.</summary>
    public RetryAfterHandler(TimeSpan budget, int maxRetries = 1, TimeProvider? clock = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(budget, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(budget.TotalMilliseconds, uint.MaxValue - 1d);
        ArgumentOutOfRangeException.ThrowIfNegative(maxRetries);
        this.budget = budget;
        this.maxRetries = maxRetries;
        this.clock = clock ?? TimeProvider.System;
    }

    /// <inheritdoc/>
    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        using var deadline = DeadlineScope.Start(cancellationToken, this.budget, this.clock);
        try
        {
            return await this.SendWithinBudgetAsync(request, deadline.Token);
        }
        catch (OperationCanceledException error) when (deadline.IsTimeout(error))
        {
            throw deadline.Translate(error);
        }
    }

    [Bifrost.Conventions.RetryPolicy]
    private async Task<HttpResponseMessage> SendWithinBudgetAsync(HttpRequestMessage request, CancellationToken token)
    {
        var started = this.clock.GetTimestamp();
        var canReplay = request.Content is null && (request.Method == HttpMethod.Get || request.Method == HttpMethod.Head ||
            request.Method == HttpMethod.Options || request.Method == HttpMethod.Trace);
        for (var retries = 0; ; retries++)
        {
            using var pending = ResourceAcquisition.Own(await base.SendAsync(request, token));
            var response = pending.Value;
            if (!canReplay || retries == this.maxRetries ||
                response.StatusCode is not (HttpStatusCode.TooManyRequests or HttpStatusCode.ServiceUnavailable))
            {
                return pending.Transfer();
            }

            var header = response.Headers.RetryAfter;
            var delay = header?.Date is { } date ? date - this.clock.GetUtcNow() : header?.Delta;
            if (!delay.HasValue || delay.Value >= this.budget - this.clock.GetElapsedTime(started))
            {
                return pending.Transfer();
            }

            pending.Dispose();
            token.ThrowIfCancellationRequested();
            if (delay.Value > TimeSpan.Zero)
            {
                await Task.Delay(delay.Value, this.clock, token);
            }
        }
    }
}
