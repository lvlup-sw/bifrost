// =============================================================================
// <copyright file="CancellationAndDeadlineScopeRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Rules;
using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// The cancellation and deadline rule (U-21) with the two older rules that it tightens. Each fixture marks every line
/// that must be reported with a block comment that holds the last two digits of the rule id: <c>23</c> for the rule
/// itself, <c>18</c> for the tightened concurrency rule and <c>08</c> for the tightened lifecycle rule. A line without
/// a mark is the legal neighbour, so one comparison proves both the reports and the silence.
/// </summary>
public sealed partial class CancellationAndDeadlineScopeRuleTests
{
    private const string PrimitivesPath = "src/Fixture.Product/Primitives.cs";

    /// <summary>
    /// The canonical primitives as each fixture sees them: the deadline scope under its real name, with an
    /// <c>ExecuteAsync</c> that reads the token and translates without <c>Translate</c> (the exempt shape), and the two
    /// fixture owners, which a fixture extends as partial classes.
    /// </summary>
    private const string Primitives = """
        #nullable enable
        using System;
        using System.Threading;
        using System.Threading.Tasks;

        namespace Bifrost.Concurrency
        {
            public struct DeadlineScope : IDisposable
            {
                public CancellationToken Token => default;

                public bool IsDeadlineExpired => false;

                public bool IsTimeout(OperationCanceledException error) => false;

                public static DeadlineScope Start(CancellationToken callerToken, TimeSpan timeout) => default;

                public static DeadlineScope Link(CancellationToken first, CancellationToken second) => default;

                public static async ValueTask<TResult> ExecuteAsync<TState, TResult>(
                    TState state,
                    TimeSpan timeout,
                    CancellationToken callerToken,
                    Func<TState, CancellationToken, ValueTask<TResult>> action)
                {
                    using var scope = Start(callerToken, timeout);
                    try
                    {
                        return await action(state, scope.Token);
                    }
                    catch (OperationCanceledException ex)
                    {
                        if (!scope.IsDeadlineExpired)
                        {
                            throw;
                        }

                        throw new TimeoutException("The operation exceeded its configured deadline.", ex);
                    }
                }

                public Exception Translate(OperationCanceledException exception, string? timeoutMessage = null) => exception;

                public void Dispose()
                {
                }

                public sealed class Cutoff : IDisposable
                {
                    public Cutoff(CancellationToken parent = default)
                    {
                    }

                    public CancellationToken Token => default;

                    public void Arm(TimeSpan remaining)
                    {
                    }

                    public void CancelNow()
                    {
                    }

                    public void Dispose()
                    {
                    }
                }
            }
        }

        namespace Fixture
        {
            public sealed partial class TrackedLoopOwner
            {
            }

            public sealed partial class AsyncMutex
            {
            }

            public sealed partial class WorkerDrain
            {
            }
        }
        """;

    private const string Owners = """
        "owners": ["Bifrost.Concurrency.DeadlineScope", "Fixture.TrackedLoopOwner"],
        "lists": { "semaphoreOwners": ["Fixture.AsyncMutex"], "taskOwners": ["Fixture.TrackedLoopOwner"], "cutoffArmers": ["Fixture.WorkerDrain"] }
        """;

    [Test]
    public async Task LinkedAndTimedCancellationSourcesAreReportedOutsideTheOwners()
    {
        const string source = """
            using System;
            using System.Threading;
            namespace Fixture;
            public sealed class Caller
            {
                private readonly CancellationTokenSource stop = new();

                public void Linked(CancellationToken a, CancellationToken b)
                {
                    using var one = CancellationTokenSource.CreateLinkedTokenSource(a); /*23*/
                    using var two = CancellationTokenSource.CreateLinkedTokenSource(a, b); /*23*/
                    Func<CancellationToken, CancellationTokenSource> group = CancellationTokenSource.CreateLinkedTokenSource; /*23*/
                    group(a).Dispose();
                }

                public void Timed(TimeSpan delay)
                {
                    using var plain = new CancellationTokenSource();
                    plain.CancelAfter(delay); /*23*/
                    plain.CancelAfter(250); /*23*/
                    Action<int> later = plain.CancelAfter; /*23*/
                    later(1);
                    using var timed = new CancellationTokenSource(delay); /*23*/
                    using var millis = new CancellationTokenSource(250); /*23*/
                    using CancellationTokenSource target = new(delay); /*23*/
                    plain.Cancel();
                    this.stop.Cancel();
                    plain.Token.ThrowIfCancellationRequested();
                }
            }

            public sealed class TimedSource : CancellationTokenSource
            {
                public TimedSource(TimeSpan delay)
                    : base(delay) /*23*/
                {
                }
            }
            """;

        var result = await AssertMarkedAsync(source);

        var messages = Messages(result);
        await Assert.That(messages).Contains(message => message.Contains("'CancellationTokenSource.CreateLinkedTokenSource' is raw cancellation or deadline plumbing in Caller.Linked", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("'CancellationTokenSource.CancelAfter'", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("'new CancellationTokenSource(TimeSpan)'", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("'new CancellationTokenSource(int)'", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("in TimedSource..ctor", StringComparison.Ordinal));
        await Assert.That(messages.Where(message => !message.Contains("use DeadlineScope.Start", StringComparison.Ordinal)).ToList()).IsEmpty();
    }

    [Test]
    public async Task ACancellationOwnerMayUseTheRawSourcesAndOnlyTheScopeFileMakesAnOwner()
    {
        const string source = """
            using System;
            using System.Threading;
            namespace Fixture;
            public sealed partial class TrackedLoopOwner
            {
                public CancellationTokenSource Generation(CancellationToken outer, TimeSpan delay)
                {
                    var linked = CancellationTokenSource.CreateLinkedTokenSource(outer);
                    linked.CancelAfter(delay);
                    Action later = () => linked.CancelAfter(delay);
                    later();
                    return linked;
                }

                private sealed class Nested
                {
                    public CancellationTokenSource Timed(TimeSpan delay) => new(delay);
                }
            }

            public sealed class Stranger
            {
                public CancellationTokenSource Timed(TimeSpan delay) => new(delay); /*23*/
            }
            """;

        await AssertMarkedAsync(source);
        var withoutOwners = await RunAsync(source, """
            "owners": [],
            "lists": { "semaphoreOwners": [], "taskOwners": [] }
            """);

        await Assert.That(withoutOwners.CompilerErrors).IsEmpty();
        await Assert.That(Found(withoutOwners)).IsEquivalentTo(
        [
            BfiCatalog.Bfi023 + "@8",
            BfiCatalog.Bfi023 + "@9",
            BfiCatalog.Bfi023 + "@10",
            BfiCatalog.Bfi023 + "@17",
            BfiCatalog.Bfi023 + "@23",
        ]);
    }

    [Test]
    public async Task ACutoffMayBeArmedOnlyByTheTypesWhoseLifetimeItEnds()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Bifrost.Concurrency;
            namespace Fixture;
            public sealed class Caller
            {
                public async Task LeaksItsTimeout(CancellationToken ct, TimeSpan timeout)
                {
                    using var cutoff = new DeadlineScope.Cutoff(ct);
                    cutoff.Arm(timeout); /*23*/
                    Action<TimeSpan> later = cutoff.Arm; /*23*/
                    later(timeout);
                    await Task.Delay(1, cutoff.Token);
                }

                public async Task LinksAndCancels(CancellationToken ct)
                {
                    using var cutoff = new DeadlineScope.Cutoff(ct);
                    cutoff.CancelNow();
                    await Task.Delay(1, cutoff.Token);
                }
            }

            public sealed partial class WorkerDrain
            {
                private readonly DeadlineScope.Cutoff cutoff = new();

                public void Begin(TimeSpan grace) => this.cutoff.Arm(grace);

                private sealed class Launch
                {
                    public void Begin(DeadlineScope.Cutoff lifetime, TimeSpan remaining) => lifetime.Arm(remaining);
                }
            }

            public sealed class Cutoff
            {
                public void Arm(TimeSpan remaining)
                {
                }

                public void Begin(TimeSpan remaining) => this.Arm(remaining);
            }
            """;

        var result = await AssertMarkedAsync(source);

        await Assert.That(Messages(result)).Contains(message => message.Contains("DeadlineScope.Cutoff.Arm", StringComparison.Ordinal));
    }

    [Test]
    public async Task ADeadlineTokenReadMustSitInATryThatTranslatesOnTheSameScope()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Bifrost.Concurrency;
            namespace Fixture;
            public sealed class Caller
            {
                public async Task Uncovered(CancellationToken ct, TimeSpan timeout)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    await Task.Delay(1, deadline.Token); /*23*/
                }

                public async Task CopiedBeforeTheTry(CancellationToken ct, TimeSpan timeout)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    var token = deadline.Token; /*23*/
                    try
                    {
                        await Task.Delay(1, token);
                    }
                    catch (OperationCanceledException ex)
                    {
                        throw deadline.Translate(ex);
                    }
                }

                public async Task CaughtButNotTranslated(CancellationToken ct, TimeSpan timeout)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    try
                    {
                        await Task.Delay(1, deadline.Token); /*23*/
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        throw;
                    }
                }

                public async Task DerivedCatch(CancellationToken ct, TimeSpan timeout)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    try
                    {
                        await Task.Delay(1, deadline.Token); /*23*/
                    }
                    catch (TaskCanceledException ex)
                    {
                        throw deadline.Translate(ex);
                    }
                }

                public async Task BaseCatchWithoutAFilter(CancellationToken ct, TimeSpan timeout)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    try
                    {
                        await Task.Delay(1, deadline.Token); /*23*/
                    }
                    catch (Exception ex)
                    {
                        throw deadline.Translate(new OperationCanceledException(ex.Message, ex));
                    }
                }

                public async Task TranslatedOnAnotherScope(CancellationToken ct, TimeSpan timeout)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    using var other = DeadlineScope.Start(ct, timeout);
                    try
                    {
                        await Task.Delay(1, deadline.Token); /*23*/
                    }
                    catch (OperationCanceledException ex)
                    {
                        throw other.Translate(ex);
                    }
                }

                public async Task TranslationDiscarded(CancellationToken ct, TimeSpan timeout)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    try
                    {
                        await Task.Delay(1, deadline.Token); /*23*/
                    }
                    catch (OperationCanceledException ex)
                    {
                        _ = deadline.Translate(ex);
                        deadline.Translate(ex);
                        throw;
                    }
                }

                public async Task ReadInTheCatchAndAfterTheTry(CancellationToken ct, TimeSpan timeout)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    try
                    {
                        await Task.Delay(1, ct);
                    }
                    catch (OperationCanceledException ex)
                    {
                        deadline.Token.ThrowIfCancellationRequested(); /*23*/
                        throw deadline.Translate(ex);
                    }
                    finally
                    {
                        await Task.Delay(1, deadline.Token); /*23*/
                    }

                    await Task.Delay(1, deadline.Token); /*23*/
                }

                public async Task Translated(CancellationToken ct, TimeSpan timeout)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    try
                    {
                        await Task.Delay(1, deadline.Token);
                    }
                    catch (OperationCanceledException ex)
                    {
                        throw deadline.Translate(ex);
                    }
                }

                public async Task TranslatedUnderAFilter(CancellationToken ct, TimeSpan timeout)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    try
                    {
                        await Task.Delay(1, deadline.Token);
                    }
                    catch (OperationCanceledException ex) when (deadline.IsDeadlineExpired)
                    {
                        throw deadline.Translate(ex, "timed out");
                    }
                }

                public async Task TimeoutOnlyCleanup(CancellationToken ct, TimeSpan timeout)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    try
                    {
                        await Task.Delay(1, deadline.Token);
                    }
                    catch (OperationCanceledException ex) when (deadline.Translate(ex) is TimeoutException)
                    {
                    }
                }

                public async Task TranslationOfAnotherException(CancellationToken ct, TimeSpan timeout)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    try
                    {
                        await Task.Delay(1, deadline.Token); /*23*/
                    }
                    catch (OperationCanceledException ex)
                    {
                        throw deadline.Translate(new OperationCanceledException(ex.Message));
                    }
                }

                public async Task UnusedTranslator(CancellationToken ct, TimeSpan timeout)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    try
                    {
                        await Task.Delay(1, deadline.Token); /*23*/
                    }
                    catch (OperationCanceledException ex)
                    {
                        Exception Translate() => deadline.Translate(ex);
                        throw;
                    }
                }

                public async Task TranslatedInABaseCatchWhoseFilterNamesCancellation(CancellationToken ct, TimeSpan timeout)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    try
                    {
                        await Task.Delay(1, deadline.Token);
                    }
                    catch (Exception ex) when (ex is OperationCanceledException)
                    {
                        throw deadline.Translate((OperationCanceledException)ex);
                    }
                }

                public async Task<bool> TranslatedOnOnePathAndUsedAsAValue(CancellationToken ct, TimeSpan timeout, TaskCompletionSource<bool> done)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    try
                    {
                        try
                        {
                            Func<Task> body = () => Task.Delay(1, deadline.Token);
                            await body();
                        }
                        finally
                        {
                            done.TrySetResult(true);
                        }

                        return true;
                    }
                    catch (OperationCanceledException ex)
                    {
                        if (deadline.IsDeadlineExpired)
                        {
                            return false;
                        }

                        done.TrySetException(deadline.Translate(ex));
                        return false;
                    }
                }
            }
            """;

        var result = await AssertMarkedAsync(source);

        await Assert.That(Messages(result)).Contains(message => message.StartsWith(
            "'deadline.Token outside a try whose catch (OperationCanceledException) calls deadline.Translate' is raw cancellation or deadline plumbing in Caller.Uncovered; "
            + "use DeadlineScope.Start with deadline.Translate(exception), or DeadlineScope.ExecuteAsync instead",
            StringComparison.Ordinal));
    }

    [Test]
    public async Task TimeoutCoverageRequiresTheSameScopeAndAFilterThatAdmitsExpiry()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Bifrost.Concurrency;
            namespace Fixture;
            public sealed class Holder
            {
                public readonly DeadlineScope Field = DeadlineScope.Start(default, TimeSpan.Zero);
                public DeadlineScope Property { get; }

                public async Task Read(Holder left, Holder right, CancellationToken ct)
                {
                    try { await Task.Delay(1, left.Field.Token); } /*23*/
                    catch (OperationCanceledException ex) { throw right.Field.Translate(ex); }
                    try { await Task.Delay(1, left.Property.Token); } /*23*/
                    catch (OperationCanceledException ex) { throw right.Property.Translate(ex); }
                    try { await Task.Delay(1, left.Field.Token); } /*23*/
                    catch (OperationCanceledException ex) when (ct.IsCancellationRequested) { throw left.Field.Translate(ex); }
                    try { await Task.Delay(1, left.Field.Token); } /*23*/
                    catch (OperationCanceledException ex) when (right.Field.IsDeadlineExpired) { throw left.Field.Translate(ex); }
                    try { await Task.Delay(1, left.Property.Token); } /*23*/
                    catch (Exception ex) when (ex is OperationCanceledException && ct.IsCancellationRequested)
                    {
                        throw left.Property.Translate((OperationCanceledException)ex);
                    }

                    try { await Task.Delay(1, left.Property.Token); }
                    catch (OperationCanceledException ex) when (left.Property.IsTimeout(ex)) { throw left.Property.Translate(ex); }
                    try { await Task.Delay(1, Field.Token); }
                    catch (OperationCanceledException ex) when (this.Field.Translate(ex) is TimeoutException) { }
                    try { await Task.Delay(1, left.Field.Token); }
                    catch (OperationCanceledException ex) { throw left.Field.Translate(ex); }
                }

                public async Task Caller(CancellationToken caller, CancellationToken other, bool linkOther)
                {
                    using var direct = DeadlineScope.Start(caller, TimeSpan.Zero);
                    try { await Task.Delay(1, direct.Token); }
                    catch (OperationCanceledException ex) when (!caller.IsCancellationRequested) { throw direct.Translate(ex); }
                    try { await Task.Delay(1, direct.Token); } /*23*/
                    catch (OperationCanceledException ex) when (!other.IsCancellationRequested) { throw direct.Translate(ex); }
                    try { await Task.Delay(1, direct.Token); } /*23*/
                    catch (OperationCanceledException ex) when (linkOther) { throw direct.Translate(ex); }

                    using var link = linkOther ? DeadlineScope.Link(caller, other) : DeadlineScope.Link(caller, default);
                    using var linked = DeadlineScope.Start(link.Token, TimeSpan.Zero);
                    try { await Task.Delay(1, linked.Token); }
                    catch (OperationCanceledException ex) when (!caller.IsCancellationRequested) { throw linked.Translate(ex); }
                    try { await Task.Delay(1, linked.Token); } /*23*/
                    catch (OperationCanceledException ex) when (!other.IsCancellationRequested) { throw linked.Translate(ex); }
                }
            }
            """;

        await AssertMarkedAsync(source);
    }

    [Test]
    public async Task DeconstructionChecksEachDeadlineBeforeAnUninitializedHolderCanBeUsed()
    {
        const string source = """
            using System;
            using System.Threading;
            using Bifrost.Concurrency;
            namespace Fixture;
            public sealed class Holder
            {
                public void Set(CancellationToken ct, (int, DeadlineScope) pair)
                {
                    DeadlineScope first, next;
                    (first, next) = (DeadlineScope.Link(ct, default), default(DeadlineScope));
                    (first, (_, next)) = (default(DeadlineScope), (1, DeadlineScope.Start(ct, TimeSpan.Zero))); /*23*/
                    (_, first) = pair; /*23*/
                    var (other, _) = (DeadlineScope.Start(ct, TimeSpan.Zero), 1); /*23*/
                }
            }
            """;

        await AssertMarkedAsync(source);
    }

    [Test]
    public async Task ATranslatingCatchCannotProtectWorkThatRunsAfterItsScopeReturns()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Bifrost.Concurrency;
            namespace Fixture;
            public static class Forwarder
            {
                public static Task WithoutAwait(CancellationToken ct, TimeSpan timeout)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    try
                    {
                        return Task.Delay(1, deadline.Token); /*23*/
                    }
                    catch (OperationCanceledException ex)
                    {
                        throw deadline.Translate(ex);
                    }
                }

                public static ValueTask Wrapped(CancellationToken ct, TimeSpan timeout)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    try
                    {
                        return new ValueTask(Task.Delay(1, deadline.Token)); /*23*/
                    }
                    catch (OperationCanceledException ex)
                    {
                        throw deadline.Translate(ex);
                    }
                }

                public static Func<Task> Deferred(CancellationToken ct, TimeSpan timeout)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    try
                    {
                        return () => Task.Delay(1, deadline.Token); /*23*/
                    }
                    catch (OperationCanceledException ex)
                    {
                        throw deadline.Translate(ex);
                    }
                }

                public static CancellationToken Escape(CancellationToken ct, TimeSpan timeout)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    try
                    {
                        return deadline.Token; /*23*/
                    }
                    catch (OperationCanceledException ex)
                    {
                        throw deadline.Translate(ex);
                    }
                }

                public static async Task<int> Observed(CancellationToken ct, TimeSpan timeout)
                {
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    try
                    {
                        Func<Task> action = () => { return Task.Delay(1, deadline.Token); };
                        await action();
                        return await Task.FromResult(deadline.Token.CanBeCanceled ? 1 : 0);
                    }
                    catch (OperationCanceledException ex)
                    {
                        throw deadline.Translate(ex);
                    }
                }
            }
            """;

        await AssertMarkedAsync(source);
    }

    [Test]
    public async Task AScopeWithoutADeadlineIsFreeAndEveryOtherHolderIsLocked()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Bifrost.Concurrency;
            namespace Fixture;
            public sealed class Holders
            {
                private DeadlineScope started = DeadlineScope.Start(CancellationToken.None, TimeSpan.FromSeconds(1));
                private DeadlineScope linked = DeadlineScope.Link(CancellationToken.None, CancellationToken.None);
                private DeadlineScope late;

                public async Task Linked(CancellationToken a, CancellationToken b, bool both)
                {
                    using var link = DeadlineScope.Link(a, b);
                    await Task.Delay(1, link.Token);
                    using var either = both ? DeadlineScope.Link(a, b) : DeadlineScope.Link(a, CancellationToken.None);
                    await Task.Delay(1, either.Token);
                    using var mixed = both ? DeadlineScope.Start(a, TimeSpan.Zero) : DeadlineScope.Link(a, b);
                    await Task.Delay(1, mixed.Token); /*23*/
                    await Task.Delay(1, this.linked.Token);
                    await Task.Delay(1, this.late.Token);
                    await Task.Delay(1, this.started.Token); /*23*/
                }

                public void Assign(CancellationToken a, TimeSpan timeout)
                {
                    this.late = DeadlineScope.Link(a, CancellationToken.None);
                    this.late = default;
                    this.late = DeadlineScope.Start(a, timeout); /*23*/
                    this.linked = this.started; /*23*/
                }

                public async Task Field()
                {
                    try
                    {
                        await Task.Delay(1, this.started.Token);
                    }
                    catch (OperationCanceledException ex)
                    {
                        throw this.started.Translate(ex);
                    }
                }

                public async Task Parameter(DeadlineScope limit)
                {
                    await Task.Delay(1, limit.Token); /*23*/
                    try
                    {
                        await Task.Delay(1, limit.Token);
                    }
                    catch (OperationCanceledException ex)
                    {
                        throw limit.Translate(ex);
                    }
                }

                public CancellationToken Unheld(CancellationToken a, TimeSpan timeout) => DeadlineScope.Start(a, timeout).Token; /*23*/
            }
            """;

        var result = await AssertMarkedAsync(source);

        var messages = Messages(result);
        await Assert.That(messages).Contains(message => message.Contains("'started.Token outside a try", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("'limit.Token outside a try", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("'assignment of a DeadlineScope that is not DeadlineScope.Link(...) or default' is raw cancellation or deadline plumbing in Holders.Assign", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("'DeadlineScope.Token of a scope that no local, parameter or field holds'", StringComparison.Ordinal));
    }

    /// <summary>
    /// <c>DeadlineScope.ExecuteAsync</c> of the shared primitives reads the token and translates without a call of
    /// <c>Translate</c>, and no fixture reports it. The same body in any other type is reported, and a caller of
    /// <c>ExecuteAsync</c> holds no scope and is clean.
    /// </summary>
    [Test]
    public async Task ExecuteAsyncIsExemptAndItsBodyInAnotherTypeIsNot()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Bifrost.Concurrency;
            namespace Fixture;
            public static class Caller
            {
                public static ValueTask<int> Cold(CancellationToken ct, TimeSpan timeout) =>
                    DeadlineScope.ExecuteAsync(1, timeout, ct, static (state, token) => new ValueTask<int>(state));

                public static async ValueTask<TResult> Copy<TState, TResult>(
                    TState state,
                    TimeSpan timeout,
                    CancellationToken callerToken,
                    Func<TState, CancellationToken, ValueTask<TResult>> action)
                {
                    using var scope = DeadlineScope.Start(callerToken, timeout);
                    try
                    {
                        return await action(state, scope.Token); /*23*/
                    }
                    catch (OperationCanceledException ex)
                    {
                        if (!scope.IsDeadlineExpired)
                        {
                            throw;
                        }

                        throw new TimeoutException("The operation exceeded its configured deadline.", ex);
                    }
                }
            }
            """;

        await AssertMarkedAsync(source);
    }

    /// <summary>
    /// The defect of <c>McpToolSource.InvokeScopedToolAsync</c> that the plan cites: a linked source with a timer and no
    /// translation, so a tool timeout left as the cancellation of the workflow. The first method is the code as it was,
    /// the second is a migration to the scope that forgets the translation, and the third is the fix.
    /// </summary>
    [Test]
    public async Task TheMcpToolTimeoutLeakIsReportedBeforeAndAfterAHalfMigration()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Bifrost.Concurrency;
            namespace Fixture;
            public sealed class McpClient
            {
                public Task<string[]> ListToolsAsync(CancellationToken cancellationToken) => Task.FromResult(Array.Empty<string>());

                public Task<string> CallToolAsync(string name, CancellationToken cancellationToken) => Task.FromResult(name);
            }

            public sealed class ScopedTool(McpClient client, string name, TimeSpan timeout)
            {
                public async Task<string> InvokeScopedToolAsync(CancellationToken cancellationToken)
                {
                    using var deadline = cancellationToken.CanBeCanceled
                        ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken) /*23*/
                        : new CancellationTokenSource();
                    deadline.CancelAfter(timeout); /*23*/
                    var current = await client.ListToolsAsync(cancellationToken: deadline.Token);
                    if (Array.IndexOf(current, name) < 0)
                    {
                        throw new UnauthorizedAccessException("Tool unavailable.");
                    }

                    return await client.CallToolAsync(name, deadline.Token);
                }

                public async Task<string> HalfMigratedAsync(CancellationToken cancellationToken)
                {
                    using var deadline = DeadlineScope.Start(cancellationToken, timeout);
                    var current = await client.ListToolsAsync(cancellationToken: deadline.Token); /*23*/
                    if (Array.IndexOf(current, name) < 0)
                    {
                        throw new UnauthorizedAccessException("Tool unavailable.");
                    }

                    return await client.CallToolAsync(name, deadline.Token); /*23*/
                }

                public async Task<string> FixedAsync(CancellationToken cancellationToken)
                {
                    using var deadline = DeadlineScope.Start(cancellationToken, timeout);
                    try
                    {
                        return await client.CallToolAsync(name, deadline.Token);
                    }
                    catch (OperationCanceledException ex) when (deadline.IsDeadlineExpired)
                    {
                        throw deadline.Translate(ex, $"MCP tool '{name}' timed out after {timeout}.");
                    }
                }
            }
            """;

        await AssertMarkedAsync(source);
    }

    /// <summary>
    /// The defect of <c>AgentStepBase</c> that the plan cites: an unfiltered rethrow beside a <c>catch (Exception)</c>
    /// that translates, so the cancellation of a handler's own timeout passes the translation.
    /// </summary>
    [Test]
    public async Task AnUnfilteredRethrowBesideAGeneralCatchIsReported()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            namespace Fixture;
            public sealed class AgentStreamingException(string message, Exception inner) : Exception(message, inner);

            public interface IStreamingHandler
            {
                Task OnTokenReceivedAsync(string chunk, CancellationToken cancellationToken);
            }

            public sealed class AgentStep(IStreamingHandler handler)
            {
                public async Task Leaks(string chunkText, CancellationToken cancellationToken)
                {
                    try
                    {
                        await handler.OnTokenReceivedAsync(chunkText, cancellationToken);
                    }
                    catch (OperationCanceledException) /*23*/
                    {
                        throw;
                    }
                    catch (Exception ex)
                    {
                        throw new AgentStreamingException("Streaming token handler failed mid-stream.", ex);
                    }
                }

                public async Task LeaksADerivedTypeBesideABareCatch(string chunkText, CancellationToken cancellationToken)
                {
                    try
                    {
                        await handler.OnTokenReceivedAsync(chunkText, cancellationToken);
                    }
                    catch (TaskCanceledException) /*23*/
                    {
                        throw;
                    }
                    catch
                    {
                        throw new InvalidOperationException("Streaming token handler failed mid-stream.");
                    }
                }

                public async Task Filtered(string chunkText, CancellationToken cancellationToken)
                {
                    try
                    {
                        await handler.OnTokenReceivedAsync(chunkText, cancellationToken);
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception ex)
                    {
                        throw new AgentStreamingException("Streaming token handler failed mid-stream.", ex);
                    }
                }

                public async Task NarrowSibling(string chunkText, CancellationToken cancellationToken)
                {
                    try
                    {
                        await handler.OnTokenReceivedAsync(chunkText, cancellationToken);
                    }
                    catch (OperationCanceledException)
                    {
                        throw;
                    }
                    catch (ArgumentNullException)
                    {
                        throw new InvalidOperationException("Chat client returned a null response.");
                    }
                }

                public async Task HandledNotRethrown(string chunkText, CancellationToken cancellationToken)
                {
                    try
                    {
                        await handler.OnTokenReceivedAsync(chunkText, cancellationToken);
                    }
                    catch (OperationCanceledException)
                    {
                        await Task.Yield();
                        throw;
                    }
                    catch (Exception ex)
                    {
                        throw new AgentStreamingException("Streaming token handler failed mid-stream.", ex);
                    }
                }
            }
            """;

        var result = await AssertMarkedAsync(source);

        await Assert.That(Messages(result)).Contains(message => message.StartsWith(
            "'catch (OperationCanceledException) without a when filter rethrows beside a catch (Exception) on the same try' is raw cancellation or deadline plumbing in AgentStep.Leaks; "
            + "use a when filter that names the token whose cancellation this is, or DeadlineScope.Translate instead",
            StringComparison.Ordinal));
    }

    /// <summary>
    /// The defect of <c>CachingEmbeddingProvider.RunSingleInflightAsync</c> that the plan cites: an unfiltered catch that
    /// cancels the shared completion, so one caller's timeout cancels every waiter.
    /// </summary>
    [Test]
    public async Task AnUnfilteredCatchThatCancelsACompletionIsReported()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            namespace Fixture;
            public sealed class InflightEntry
            {
                public TaskCompletionSource<float[]> Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

                public CancellationToken Token { get; init; }
            }

            public sealed class Run
            {
                public void SetCanceled()
                {
                }
            }

            public sealed class CachingEmbeddingProvider
            {
                public async Task RunSingleInflightAsync(InflightEntry entry)
                {
                    try
                    {
                        var vector = await FetchAsync(entry.Token);
                        entry.Completion.TrySetResult(vector);
                    }
                    catch (OperationCanceledException oce) /*23*/
                    {
                        entry.Completion.TrySetCanceled(oce.CancellationToken);
                    }
                    catch (Exception ex)
                    {
                        entry.Completion.TrySetException(ex);
                    }
                }

                public async Task RethrowsWhereTheMemberCancelsTheCompletion(InflightEntry entry)
                {
                    try
                    {
                        await FetchAsync(entry.Token);
                    }
                    catch (OperationCanceledException) /*23*/
                    {
                        throw;
                    }
                    finally
                    {
                        entry.Completion?.SetCanceled();
                    }
                }

                public async Task Filtered(InflightEntry entry)
                {
                    try
                    {
                        var vector = await FetchAsync(entry.Token);
                        entry.Completion.TrySetResult(vector);
                    }
                    catch (OperationCanceledException oce) when (entry.Token.IsCancellationRequested)
                    {
                        entry.Completion.TrySetCanceled(oce.CancellationToken);
                    }
                }

                public async Task RethrowsAlone(InflightEntry entry)
                {
                    try
                    {
                        await FetchAsync(entry.Token);
                    }
                    catch (OperationCanceledException)
                    {
                        throw;
                    }
                }

                public async Task CancelsSomethingThatIsNotACompletion(InflightEntry entry, Run run)
                {
                    try
                    {
                        await FetchAsync(entry.Token);
                    }
                    catch (OperationCanceledException)
                    {
                        run.SetCanceled();
                    }
                }

                private static Task<float[]> FetchAsync(CancellationToken cancellationToken) => Task.FromResult(Array.Empty<float>());
            }
            """;

        var result = await AssertMarkedAsync(source);

        var messages = Messages(result);
        await Assert.That(messages).Contains(message => message.Contains("'catch (OperationCanceledException) without a when filter calls TrySetCanceled'", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("without a when filter rethrows in a member that calls TrySetCanceled' is raw cancellation or deadline plumbing in CachingEmbeddingProvider.RethrowsWhereTheMemberCancelsTheCompletion", StringComparison.Ordinal));
    }

    [Test]
    public async Task AWakeOrMutexSemaphoreConstructionIsReportedAndACountingOneIsNot()
    {
        const string source = """
            using System.Threading;
            namespace Fixture;
            public sealed class Gates
            {
                private const int One = 1;
                private readonly SemaphoreSlim wake = new(0, 1); /*18*/
                private readonly SemaphoreSlim counted = new SemaphoreSlim(0, int.MaxValue); /*18*/
                private readonly SemaphoreSlim mutex = new SemaphoreSlim(1, 1); /*18*/
                private readonly SemaphoreSlim single = new(1); /*18*/
                private readonly SemaphoreSlim named = new(maxCount: One, initialCount: One); /*18*/
                private readonly SemaphoreSlim binary;
                private readonly SemaphoreSlim throttle = new(4, 4);
                private readonly SemaphoreSlim burst = new(1, 4);
                private readonly SemaphoreSlim pair = new(2);
                private readonly SemaphoreSlim sized;

                public Gates(int workers)
                {
                    this.binary = new SemaphoreSlim(workers, 1); /*18*/
                    this.sized = new SemaphoreSlim(workers, workers);
                    using var drained = new SemaphoreSlim(0); /*18*/
                }
            }

            public sealed class Gate : SemaphoreSlim
            {
                public Gate()
                    : base(1, 1) /*18*/
                {
                }
            }

            public sealed class Signal() : SemaphoreSlim(0, 1); /*18*/
            """;

        var result = await AssertMarkedAsync(source);

        var messages = Messages(result);
        await Assert.That(messages).Contains(message => message.StartsWith(
            "'new SemaphoreSlim(0, ...) as a wake signal' introduces a concurrency race or non-deterministic hash ordering in Gates.wake; use AsyncMonotonicWakeSignal instead",
            StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.StartsWith(
            "'new SemaphoreSlim(1, 1) as a mutex' introduces a concurrency race or non-deterministic hash ordering in Gates.mutex; use AsyncMutex, or KeyedAsyncMutex<TKey> for one gate for each key instead",
            StringComparison.Ordinal));
    }

    [Test]
    public async Task EveryAsyncWaitRequiresAnOwnerIncludingAliasesAndCountingGates()
    {
        const string source = """
            using System;
            using System.Collections.Generic;
            using System.Threading;
            using System.Threading.Tasks;
            namespace Fixture;
            public sealed class Waits
            {
                private readonly SemaphoreSlim mutex = new(1, 1); /*18*/
                private readonly SemaphoreSlim wake = new(0, 1); /*18*/
                private readonly SemaphoreSlim throttle = new(8, 8);

                public async Task Lock(CancellationToken ct)
                {
                    await this.mutex.WaitAsync(ct); /*18*/
                    this.mutex.Release();
                    this.mutex.Wait(ct); /*18*/
                    Func<Task> group = this.mutex.WaitAsync; /*18*/
                    await group();
                }

                public async Task Wake(CancellationToken ct)
                {
                    await this.wake.WaitAsync(TimeSpan.FromSeconds(1), ct); /*18*/
                    using var local = new SemaphoreSlim(0); /*18*/
                    await local.WaitAsync(ct); /*18*/
                }

                public async Task Throttle(SemaphoreSlim borrowed, CancellationToken ct)
                {
                    await this.throttle.WaitAsync(ct); /*18*/
                    this.throttle.Release();
                    await borrowed.WaitAsync(ct); /*18*/
                    using var slots = new SemaphoreSlim(3, 3);
                    await slots.WaitAsync(ct); /*18*/
                    Func<Task> alias = borrowed.WaitAsync; /*18*/
                    await alias();
                    await (ct.IsCancellationRequested ? slots : borrowed).WaitAsync(ct); /*18*/
                    slots.Wait(0);
                    slots.Release();
                }

                public Task Leaked(AsyncMutex owner, CancellationToken ct) => owner.Gate.WaitAsync(ct); /*18*/
            }

            public sealed partial class AsyncMutex
            {
                public readonly SemaphoreSlim Gate = new(1, 1);
                private readonly SemaphoreSlim wake = new(0, 1);
                private readonly Dictionary<string, SemaphoreSlim> keyed = new();

                public async Task AcquireAsync(string key, CancellationToken ct)
                {
                    await this.Gate.WaitAsync(ct);
                    await this.wake.WaitAsync(ct);
                    this.keyed[key] = new SemaphoreSlim(1, 1);
                }
            }
            """;

        var result = await AssertMarkedAsync(source);

        var messages = Messages(result);
        await Assert.That(messages).Contains(message => message.Contains("'SemaphoreSlim.WaitAsync on the SemaphoreSlim(1, 1) mutex mutex' introduces a concurrency race", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("'SemaphoreSlim.WaitAsync on the SemaphoreSlim(0, ...) wake signal wake'", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("'SemaphoreSlim.WaitAsync on the semaphore Gate of owner AsyncMutex'", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("use AsyncPermitGate.AcquireAsync or AsyncMutex.AcquireAsync instead", StringComparison.Ordinal));
    }

    [Test]
    public async Task AKeyedMapOfSemaphoresIsReportedInEveryDeclaredShape()
    {
        const string source = """
            using System;
            using System.Collections.Concurrent;
            using System.Collections.Generic;
            using System.Collections.Immutable;
            using System.Threading;
            namespace Fixture;
            public sealed class Maps
            {
                private readonly ConcurrentDictionary<string, SemaphoreSlim> gates = new(); /*18*/
                private readonly IDictionary<Guid, SemaphoreSlim> plain = new Dictionary<Guid, SemaphoreSlim>(); /*18*/
                private readonly object hidden = new Dictionary<string, SemaphoreSlim>(); /*18*/
                private readonly ConcurrentDictionary<string, int> counts = new();
                private readonly Dictionary<SemaphoreSlim, int> reverse = new();
                private readonly List<SemaphoreSlim> pool = new();

                public ImmutableDictionary<string, SemaphoreSlim> Frozen { get; } = ImmutableDictionary<string, SemaphoreSlim>.Empty; /*18*/

                public IReadOnlyDictionary<string, SemaphoreSlim> Snapshot() => this.gates; /*18*/

                public int Evict(ConcurrentDictionary<string, SemaphoreSlim> other) /*18*/
                {
                    var copy = new Dictionary<string, SemaphoreSlim>(other); /*18*/
                    Dictionary<string, SemaphoreSlim>? later = null; /*18*/
                    return copy.Count + (later?.Count ?? 0) + this.counts.Count + this.reverse.Count + this.pool.Count;
                }
            }

            public sealed class GateTable : Dictionary<string, SemaphoreSlim>; /*18*/

            public sealed partial class AsyncMutex
            {
                private readonly Dictionary<string, SemaphoreSlim> keyed = new();

                public int Count(ConcurrentDictionary<string, SemaphoreSlim> other) => this.keyed.Count + other.Count;
            }
            """;

        var result = await AssertMarkedAsync(source);

        var messages = Messages(result);
        await Assert.That(messages).Contains(message => message.StartsWith(
            "'ConcurrentDictionary<string, SemaphoreSlim> gates' introduces a concurrency race or non-deterministic hash ordering in Maps; use KeyedAsyncMutex<TKey> instead",
            StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("'new Dictionary<string, SemaphoreSlim>'", StringComparison.Ordinal));
    }

    /// <summary>
    /// The two defects that the plan cites for the semaphore owners: the static <c>ResizeGates</c> map of
    /// <c>WorkflowKernel.CapacityEscrow</c>, which never evicted or disposed a gate, and the <c>SemaphoreSlim(0)</c>
    /// wake of <c>DirectStepExecutionService</c>, whose drain lost a release.
    /// </summary>
    [Test]
    public async Task TheResizeGateLeakAndTheDrainSignalWakeAreReported()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            namespace Fixture;
            internal sealed class CapacityEscrowCoordinator
            {
                private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, SemaphoreSlim> ResizeGates = /*18*/
                    new(StringComparer.Ordinal);

                public async Task<bool> RollForwardAsync(string pool, CancellationToken ct)
                {
                    SemaphoreSlim gate = ResizeGates.GetOrAdd(pool, static _ => new SemaphoreSlim(1, 1)); /*18*/
                    await gate.WaitAsync(ct); /*18*/
                    try
                    {
                        await Task.Yield();
                        return true;
                    }
                    finally
                    {
                        gate.Release();
                    }
                }
            }

            internal sealed class DirectStepExecutionService
            {
                public async Task RunAsync(CancellationToken ct)
                {
                    using var slotReleased = new SemaphoreSlim(0); /*18*/
                    slotReleased.Release();
                    await slotReleased.WaitAsync(ct); /*18*/
                    DrainSignal(slotReleased);
                }

                private static void DrainSignal(SemaphoreSlim signal)
                {
                    while (signal.CurrentCount > 0 && signal.Wait(0))
                    {
                    }
                }
            }
            """;

        await AssertMarkedAsync(source);
    }

    [Test]
    public async Task AnUnawaitedTaskStoredInAFieldOrAPropertyIsReported()
    {
        const string source = """
            using System.Threading.Tasks;
            namespace Fixture;
            public sealed class Work
            {
                public Task? Completion { get; init; }
            }

            public sealed class Host
            {
                private readonly Task warm = WarmAsync(); /*08*/
                private readonly Task done = Task.CompletedTask;
                private readonly Task<int> ready = Task.FromResult(1);
                private Task? loop;
                private ValueTask pending;
                private int last;

                public Task? Completion { get; set; }

                public Task Eager { get; } = RunAsync(); /*08*/

                public async Task<Work> Start(bool fast, TaskCompletionSource<int> source)
                {
                    this.loop = RunAsync(); /*08*/
                    this.loop ??= RunAsync(); /*08*/
                    this.pending = TickAsync(); /*08*/
                    this.Completion = fast ? RunAsync() : WarmAsync(); /*08*/
                    var alias = RunAsync();
                    this.loop = alias; /*08*/
                    this.loop = Task.WhenAll(RunAsync(), WarmAsync()); /*08*/
                    var item = new Work { Completion = RunAsync() }; /*08*/
                    this.loop = source.Task;
                    this.loop = Task.CompletedTask;
                    this.loop = null;
                    this.last = await CountAsync();
                    var local = RunAsync();
                    await local;
                    await RunAsync();
                    await this.warm;
                    await this.done;
                    await this.pending;
                    return this.last + await this.ready > 0 ? item : item;
                }

                private static Task RunAsync() => Task.CompletedTask;

                private static Task WarmAsync() => Task.CompletedTask;

                private static ValueTask TickAsync() => default;

                private static Task<int> CountAsync() => Task.FromResult(1);
            }
            """;

        var result = await AssertMarkedAsync(source);

        var messages = Messages(result);
        await Assert.That(messages).Contains(message => message.StartsWith(
            "'unawaited Task stored in field loop' violates lifecycle or async ownership in Host.Start; "
            + "use TrackedLoopOwner.StartLoop, or a local collection that the same member passes to Task.WhenAll instead",
            StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("'unawaited Task stored in property Completion'", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("'unawaited Task stored in the initializer of warm'", StringComparison.Ordinal));
    }

    [Test]
    public async Task ACombinatorMustBeObservedToOwnTheTasksItReceives()
    {
        const string source = """
            using System.Collections.Generic;
            using System.Threading.Tasks;
            namespace Fixture;
            public static class Pumps
            {
                private static Task RunAsync() => Task.CompletedTask;

                public static void Discard()
                {
                    var tasks = new List<Task>();
                    tasks.Add(RunAsync()); /*08*/
                    Task.WhenAll(tasks);
                    _ = Task.WhenAny(new[] { RunAsync() }); /*08*/
                    Task.WhenAll(new List<Task> { RunAsync() }); /*08*/
                }

                public static void Deferred()
                {
                    var tasks = new List<Task> { RunAsync() }; /*08*/
                    Task Later() => Task.WhenAll(tasks);
                    var pending = Task.WhenAll(new[] { RunAsync() }); /*08*/
                    Task NeverCalled() => pending;
                }

                public static async Task Replaced()
                {
                    var pending = Task.WhenAll(new[] { RunAsync() }); /*08*/
                    pending = Task.CompletedTask;
                    await pending;
                    await Ignore(Task.WhenAll(new[] { RunAsync() })); /*08*/
                }

                private static Task Ignore(Task input) => Task.CompletedTask;
                private static async Task Drain(Task input) => await input;

                public static async Task ThroughHelper()
                {
                    await Drain(Task.WhenAll(new[] { RunAsync() }));
                    Task pending;
                    pending = Task.WhenAll(new[] { RunAsync() });
                    await pending;
                }

                public static Task Forward()
                {
                    var tasks = new List<Task> { RunAsync() };
                    return Task.WhenAll(tasks);
                }

                public static async Task Observe()
                {
                    var tasks = new List<Task> { RunAsync() };
                    var pending = Task.WhenAll(tasks);
                    await pending.ConfigureAwait(true);
                    await foreach (var item in Task.WhenEach(new[] { RunAsync() })) await item;
                }

                public static ValueTask Wrap() => new ValueTask(Task.WhenAll(new[] { RunAsync() }));
            }
            """;

        await AssertMarkedAsync(source);
    }

    [Test]
    public async Task AnUnawaitedTaskAddedToACollectionIsReportedUnlessALocalIsAwaitedInTheSameMember()
    {
        const string source = """
            using System.Collections.Generic;
            using System.Linq;
            using System.Threading.Channels;
            using System.Threading.Tasks;
            namespace Fixture;
            public sealed class Pumps
            {
                private readonly List<Task> pumpTasks = new();
                private readonly Dictionary<string, Task> byKey = new();
                private readonly Queue<Task> queue = new();
                private readonly Task[] slots = new Task[4];
                private readonly List<Task> seeded = new() { RunAsync() }; /*08*/
                private readonly Task[] fixedSet = [RunAsync(), RunAsync()]; /*08*/
                private readonly Channel<Task> channel = Channel.CreateUnbounded<Task>();

                public int Park(string key, List<Task> sink)
                {
                    this.pumpTasks.Add(RunAsync()); /*08*/
                    this.byKey[key] = RunAsync(); /*08*/
                    this.byKey.TryAdd(key, RunAsync()); /*08*/
                    this.queue.Enqueue(RunAsync()); /*08*/
                    this.slots[0] = RunAsync(); /*08*/
                    this.channel.Writer.TryWrite(RunAsync()); /*08*/
                    sink.Add(RunAsync()); /*08*/
                    this.pumpTasks.Add(Task.CompletedTask);
                    return this.seeded.Count + this.fixedSet.Length;
                }

                public List<Task> Escapes()
                {
                    var tasks = new List<Task>();
                    tasks.Add(RunAsync()); /*08*/
                    return tasks;
                }

                public async Task AwaitedOneByOne()
                {
                    var tasks = new List<Task>();
                    tasks.Add(RunAsync()); /*08*/
                    foreach (var task in tasks)
                    {
                        await task;
                    }
                }

                public async Task HandedToAnotherMethod()
                {
                    var tasks = new List<Task> { RunAsync() }; /*08*/
                    Observe(tasks);
                    await Task.WhenAll(tasks);
                }

                public void Observed()
                {
                    Observe(new List<Task> { RunAsync() }); /*08*/
                    ObserveAll(RunAsync(), RunAsync()); /*08*/
                }

                public async Task Local(int count)
                {
                    var tasks = new List<Task>(count);
                    for (var i = 0; i < count; i++)
                    {
                        tasks.Add(RunAsync());
                    }

                    await Task.WhenAll(tasks);
                }

                public async Task LocalArray(int count)
                {
                    var workers = new Task[count];
                    for (var i = 0; i < workers.Length; i++)
                    {
                        workers[i] = RunAsync();
                    }

                    await Task.WhenAll(workers);
                }

                public async Task Direct()
                {
                    await Task.WhenAll(RunAsync(), RunAsync());
                    await Task.WhenAny(new[] { RunAsync(), RunAsync() });
                    await Task.WhenAll(new List<Task> { RunAsync() });
                    Task[] set = [RunAsync(), RunAsync()];
                    var first = await Task.WhenAny(set);
                    await first;
                    var seeded = new List<Task> { RunAsync() };
                    seeded.Add(RunAsync());
                    if (seeded.Count != 0 && seeded is not null)
                    {
                        await Task.WhenAll(seeded.ToArray());
                    }

                    var keyed = new Dictionary<int, Task> { [0] = RunAsync() };
                    await Task.WhenAll(keyed.Values);
                }

                public Task Selected(IEnumerable<int> items) => Task.WhenAll(items.Select(static _ => RunAsync()));

                private static void Observe(List<Task> tasks)
                {
                }

                private static void ObserveAll(params Task[] tasks)
                {
                }

                private static Task RunAsync() => Task.CompletedTask;
            }
            """;

        var result = await AssertMarkedAsync(source);

        var messages = Messages(result);
        await Assert.That(messages).Contains(message => message.Contains("'unawaited Task stored in collection field pumpTasks' violates lifecycle or async ownership in Pumps.Park", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("'unawaited Task stored in collection parameter sink'", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("'unawaited Task stored in local collection tasks, which escapes the member or is not passed to Task.WhenAll'", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("'unawaited Task stored in a new collection that is not passed to Task.WhenAll'", StringComparison.Ordinal));
    }

    /// <summary>
    /// The detached pump list of <c>HttpRemoteContinuationBindings</c> that the plan cites: each new lane parked its
    /// pump in a list that only disposal read. The lifecycle owner may keep such a list.
    /// </summary>
    [Test]
    public async Task TheDetachedPumpListIsReportedAndTheTaskOwnerMayKeepOne()
    {
        const string source = """
            using System;
            using System.Collections.Concurrent;
            using System.Collections.Generic;
            using System.Threading;
            using System.Threading.Channels;
            using System.Threading.Tasks;
            namespace Fixture;
            public sealed class HttpRemoteContinuationBindings
            {
                private readonly ConcurrentDictionary<string, Channel<int>> lanes = new(StringComparer.Ordinal);
                private readonly List<Task> pumpTasks = new();

                public bool Enqueue(string tenant, int pending)
                {
                    var channel = this.lanes.GetOrAdd(
                        tenant,
                        key =>
                        {
                            var created = Channel.CreateUnbounded<int>();
                            this.pumpTasks.Add(this.RunBatchPumpAsync(key, created.Reader)); /*08*/
                            return created;
                        });
                    return channel.Writer.TryWrite(pending);
                }

                private async Task RunBatchPumpAsync(string tenant, ChannelReader<int> reader)
                {
                    await foreach (var item in reader.ReadAllAsync())
                    {
                        await Task.Yield();
                    }
                }
            }

            public sealed partial class TrackedLoopOwner
            {
                private readonly List<Task> loops = new();
                private Task? current;

                public Task StartLoop(Func<CancellationToken, Task> body, CancellationToken token)
                {
                    this.current = body(token);
                    this.loops.Add(body(token));
                    return this.current;
                }
            }

            public sealed class Stranger
            {
                private readonly List<Task> loops = new();

                public void Start(Func<CancellationToken, Task> body, CancellationToken token) => this.loops.Add(body(token)); /*08*/
            }
            """;

        await AssertMarkedAsync(source);
    }

    /// <summary>
    /// A source suppression of any of the three ids that the rule reports is itself reported as the configuration
    /// diagnostic, which has no source location, so the rule cannot be turned off beside the code. A pragma does not
    /// even hide the report, because the descriptors are not configurable; an attribute hides it and leaves the
    /// configuration diagnostic. The guard reads the catalog, so it covers the new id without a change.
    /// </summary>
    /// <param name="id">The suppressed id.</param>
    /// <param name="line">The fixture line that the suppression hides.</param>
    [Test]
    [Arguments(BfiCatalog.Bfi023, "using var linked = System.Threading.CancellationTokenSource.CreateLinkedTokenSource(System.Threading.CancellationToken.None);")]
    [Arguments(BfiCatalog.Bfi018, "using var gate = new System.Threading.SemaphoreSlim(1, 1);")]
    [Arguments(BfiCatalog.Bfi008, "this.loop = System.Threading.Tasks.Task.Delay(1);")]
    public async Task ASourceSuppressionOfTheRuleIsReported(string id, string line)
    {
        var pragma = $$"""
            namespace Fixture;
            public sealed class Caller
            {
                private System.Threading.Tasks.Task? loop;

                public System.Threading.Tasks.Task? Run()
                {
            #pragma warning disable {{id}}
                    {{line}}
            #pragma warning restore {{id}}
                    return this.loop;
                }
            }
            """;
        var attribute = $$"""
            namespace Fixture;
            public sealed class Caller
            {
                private System.Threading.Tasks.Task? loop;

                [System.Diagnostics.CodeAnalysis.SuppressMessage("Bifrost.Conventions", "{{id}}:Reason", Justification = "none")]
                public System.Threading.Tasks.Task? Run()
                {
                    {{line}}
                    return this.loop;
                }
            }
            """;

        var unsuppressed = await RunAsync(pragma.Replace("#pragma", "#region", StringComparison.Ordinal).Replace("#region warning restore", "#endregion", StringComparison.Ordinal));
        var byPragma = await RunAsync(pragma);
        var byAttribute = await RunAsync(attribute);

        await Assert.That(unsuppressed.CompilerErrors).IsEmpty();
        await Assert.That(Unsuppressed(unsuppressed)).IsEquivalentTo([id]);
        await Assert.That(byPragma.CompilerErrors).IsEmpty();
        await Assert.That(Unsuppressed(byPragma)).IsEquivalentTo([id, BfiCatalog.Bfi000]);
        await Assert.That(Messages(byPragma)).Contains(message => message.Contains("disables " + id + " with #pragma", StringComparison.Ordinal));
        await Assert.That(byAttribute.CompilerErrors).IsEmpty();
        await Assert.That(Unsuppressed(byAttribute)).IsEquivalentTo([BfiCatalog.Bfi000]);
        await Assert.That(Messages(byAttribute)).Contains(message => message.Contains("suppresses " + id + " with [", StringComparison.Ordinal));
    }

    [Test]
    public async Task AnOwnerThatDoesNotResolveOrAKeyThatTheRuleDoesNotReadIsAConfigurationProblem()
    {
        const string source = "namespace Fixture;\n\npublic sealed class Plain { }\n";

        var missingOwner = await RunAsync(source, """
            "owners": ["Fixture.Missing"]
            """);
        var missingListed = await RunAsync(source, """
            "lists": { "semaphoreOwners": ["Fixture.NoMutex"], "taskOwners": ["Fixture.NoLoops"] }
            """);
        var symbols = await RunAsync(source, """
            "symbols": ["System.Threading.CancellationTokenSource.Cancel"]
            """);
        var bare = await RunAsync(source, string.Empty);

        await Assert.That(missingOwner.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
        await Assert.That(Messages(missingOwner).Single()).Contains("names cancellation owner 'Fixture.Missing', which does not resolve in this project");
        await Assert.That(missingListed.Ids).IsEquivalentTo([BfiCatalog.Bfi000, BfiCatalog.Bfi000]);
        await Assert.That(Messages(missingListed)).Contains(message => message.Contains("names semaphore owner 'Fixture.NoMutex'", StringComparison.Ordinal));
        await Assert.That(Messages(missingListed)).Contains(message => message.Contains("names task owner 'Fixture.NoLoops'", StringComparison.Ordinal));
        await Assert.That(symbols.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
        await Assert.That(Messages(symbols).Single()).Contains("reads no 'symbols' and no 'restrictions'");
        await Assert.That(bare.Ids).IsEmpty();
    }

    /// <summary>
    /// The block of the repository scope file is closed over Ring 1: it lists each project under <c>src/</c> and no
    /// other, and it names the canonical owners and nothing else. A new product project fails here until it is listed.
    /// </summary>
    [Test]
    public async Task TheRepositoryScopeListsEveryProductProjectAndOnlyTheCanonicalOwners()
    {
        var problems = ScopeFile.TryParse(RepositoryScope.Text, RepositoryScope.ProductProjects, out var scope);
        var productProjects = Directory
            .EnumerateFiles(Path.Combine(RepoRoot.Path, "src"), "*.csproj", SearchOption.AllDirectories)
            .Where(path => !Path.GetRelativePath(RepoRoot.Path, path)
                .Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar)
                .Any(part => part is "bin" or "obj"))
            .Select(path => Path.GetFileNameWithoutExtension(path))
            .Order(StringComparer.Ordinal)
            .ToList();

        await Assert.That(problems).IsEmpty();
        var rule = scope?.Rules[BfiCatalog.Bfi023] ?? throw new InvalidOperationException("The repository scope file has no block for the rule.");
        await Assert.That(rule.Projects.Order(StringComparer.Ordinal).ToList()).IsEquivalentTo(productProjects);
        await Assert.That(rule.Owners).IsEquivalentTo(["Bifrost.Concurrency.DeadlineScope", "Bifrost.Concurrency.TrackedLoopOwner"]);
        await Assert.That(rule.List(CancellationAndDeadlineScopeRule.SemaphoreOwnersList)).IsEquivalentTo(
        [
            "Bifrost.Concurrency.AsyncMonotonicWakeSignal",
            "Bifrost.Concurrency.AsyncMutex",
            "Bifrost.Concurrency.AsyncPermitGate",
            "Bifrost.Concurrency.KeyedAsyncMutex`1",
        ]);
        await Assert.That(rule.List(CancellationAndDeadlineScopeRule.TaskOwnersList)).IsEquivalentTo(["Bifrost.Concurrency.TrackedLoopOwner"]);
        await Assert.That(rule.List(CancellationAndDeadlineScopeRule.CutoffArmersList)).IsEquivalentTo(
        [
            "Bifrost.Durable.Hosting.DurableWorkerDrain",
            "Bifrost.Durable.Workflow.Supervisor.InProcessWorkerLauncher",
        ]);
        await Assert.That(rule.Symbols).IsEmpty();
        await Assert.That(rule.Restrictions).IsEmpty();
    }

    /// <summary>
    /// Under the real block and against the real product assemblies, each owner resolves (no configuration
    /// diagnostic), a probe in <c>Bifrost.Durable</c> is reported for each clause, and the canonical primitives of the
    /// product are usable without a report.
    /// </summary>
    [Test]
    public async Task TheRealScopeReportsAProbeInBifrostDurableAndItsOwnersResolve()
    {
        const string source = """
            using System;
            using System.Collections.Generic;
            using System.Threading;
            using System.Threading.Tasks;
            using Bifrost.Concurrency;
            namespace Bifrost.Durable.Workflow.Probe;
            internal sealed class Planner
            {
                private readonly SemaphoreSlim gate = new(1, 1); /*18*/
                private readonly List<Task> pumps = new();

                public async Task RunAsync(CancellationToken ct, TimeSpan timeout)
                {
                    using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct); /*23*/
                    using var deadline = DeadlineScope.Start(ct, timeout);
                    await Task.Delay(1, deadline.Token); /*23*/
                    this.pumps.Add(Task.Delay(1, linked.Token)); /*08*/
                    try
                    {
                        await Task.Delay(1, deadline.Token);
                    }
                    catch (OperationCanceledException ex)
                    {
                        throw deadline.Translate(ex, "The probe timed out.");
                    }

                    using var cutoff = new DeadlineScope.Cutoff(ct);
                    cutoff.Arm(timeout); /*23*/
                }
            }
            """;
        var rule = JsonNode.Parse(RepositoryScope.Text)?["rules"]?[BfiCatalog.Bfi023]?.AsObject()
            ?? throw new InvalidOperationException("The repository scope file has no block for the rule.");
        var block = (JsonObject)rule.DeepClone();
        var projects = block["projects"]?.AsArray().Select(name => name?.GetValue<string>()).ToList() ?? [];
        block["projects"] = new JsonArray([.. projects.Select(name => (JsonNode?)JsonValue.Create(name == RealProject ? RealFixtureAssembly : name))]);
        var scope = new JsonObject { ["rules"] = new JsonObject { [BfiCatalog.Bfi023] = block } }.ToJsonString();

        var result = await AnalyzerHarness.RunAsync(
            source,
            scope,
            exceptions: File.ReadAllText(RepoRoot.File(ExceptionFile.RelativePath)),
            sourcePath: "src/Bifrost.Durable/Workflow/Probe.cs",
            assemblyName: RealFixtureAssembly,
            productReferences: true);

        await Assert.That(projects).Contains(RealProject);
        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(Found(result)).IsEquivalentTo(Marked(source));
    }

    private const string RealProject = "Bifrost.Durable";

    /// <summary>An assembly name that <c>Bifrost</c> and <c>Bifrost.Durable</c> show their internals to, so the probe uses the real primitives.</summary>
    private const string RealFixtureAssembly = "Bifrost.Durable.Tests";

    private static Task<FixtureResult> RunAsync(string source, string properties = Owners) =>
        AnalyzerHarness.RunAsync(source, AnalyzerHarness.Scope(BfiCatalog.Bfi023, properties), others: [(PrimitivesPath, Primitives)]);

    private static async Task<FixtureResult> AssertMarkedAsync(string source)
    {
        var result = await RunAsync(source);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(Found(result)).IsEquivalentTo(Marked(source));
        return result;
    }

    private static List<string> Found(FixtureResult result) =>
        [.. result.Diagnostics
            .Select(diagnostic => diagnostic.Id + "@" + (diagnostic.Location.GetLineSpan().StartLinePosition.Line + 1).ToString(CultureInfo.InvariantCulture))
            .Order(StringComparer.Ordinal)];

    private static List<string> Unsuppressed(FixtureResult result) =>
        [.. result.Diagnostics.Where(diagnostic => !diagnostic.IsSuppressed).Select(diagnostic => diagnostic.Id)];

    private static List<string> Messages(FixtureResult result) =>
        [.. result.Diagnostics.Select(diagnostic => diagnostic.GetMessage(CultureInfo.InvariantCulture))];

    private static List<string> Marked(string source)
    {
        var expected = new List<string>();
        var lines = source.Split('\n');
        for (var index = 0; index < lines.Length; index++)
        {
            foreach (Match mark in Mark().Matches(lines[index]))
            {
                expected.Add(BfiCatalog.Bfi000[..^2] + mark.Groups[1].Value + "@" + (index + 1).ToString(CultureInfo.InvariantCulture));
            }
        }

        expected.Sort(StringComparer.Ordinal);
        return expected;
    }

    [GeneratedRegex(@"/\*(\d\d)\*/", RegexOptions.CultureInvariant)]
    private static partial Regex Mark();
}
