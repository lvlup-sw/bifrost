// =============================================================================
// <copyright file="NonOwningConnectionMultiplexer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Reflection;
using System.Runtime.ExceptionServices;

using StackExchange.Redis;

namespace Bifrost.Caching.Fusion;

/// <summary>
/// A view of a shared <see cref="IConnectionMultiplexer"/> that forwards every member except
/// <c>Close</c>, <c>CloseAsync</c>, <c>Dispose</c> and <c>DisposeAsync</c>, which do nothing.
/// </summary>
/// <remarks>
/// <para>
/// RedisCache disposes the multiplexer it reaches through <c>IDatabase.Multiplexer</c> (on dispose and
/// on a forced reconnect), and FusionCache's backplane disposes its multiplexer when it disconnects.
/// Each consumer gets this view, and the <see cref="IDatabase"/> and <see cref="ISubscriber"/> it hands
/// out report the view as their <c>Multiplexer</c>, so no consumer can close the connection the others
/// still use; <see cref="SharedRedisConnection"/> alone owns it. A consumer that "reconnects" through its
/// factory gets the same live multiplexer back, and StackExchange.Redis restores its sockets on its own.
/// Forwarding costs a reflective call per command, which is negligible next to a network round trip.
/// </para>
/// </remarks>
internal class NonOwningConnectionMultiplexer : DispatchProxy
{
    private IConnectionMultiplexer _inner = null!;

    internal IConnectionMultiplexer Inner => _inner;

    internal static IConnectionMultiplexer Wrap(IConnectionMultiplexer inner)
    {
        ArgumentNullException.ThrowIfNull(inner);
        return Initialize(Create<IConnectionMultiplexer, NonOwningConnectionMultiplexer>(), inner);
    }

    private static IConnectionMultiplexer Initialize(IConnectionMultiplexer view, IConnectionMultiplexer inner)
    {
        ((NonOwningConnectionMultiplexer)(object)view)._inner = inner;
        return view;
    }

    /// <inheritdoc/>
    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        ArgumentNullException.ThrowIfNull(targetMethod);
        switch (targetMethod.Name)
        {
            case nameof(IDisposable.Dispose):
            case nameof(IConnectionMultiplexer.Close):
                return null;
            case nameof(IAsyncDisposable.DisposeAsync):
                return ValueTask.CompletedTask;
            case nameof(IConnectionMultiplexer.CloseAsync):
                return Task.CompletedTask;
        }

        var result = Forward(targetMethod, _inner, args);
        return result switch
        {
            IDatabase database => MultiplexerScopedView<IDatabase>.Wrap(database, (IConnectionMultiplexer)(object)this),
            ISubscriber subscriber => MultiplexerScopedView<ISubscriber>.Wrap(subscriber, (IConnectionMultiplexer)(object)this),
            _ => result,
        };
    }

    internal static object? Forward(MethodInfo targetMethod, object target, object?[]? args)
    {
        try
        {
            return targetMethod.Invoke(target, args);
        }
        catch (TargetInvocationException exception) when (exception.InnerException is not null)
        {
            ExceptionDispatchInfo.Throw(exception.InnerException);
            throw;
        }
    }
}

/// <summary>
/// Forwards an <see cref="IDatabase"/> or <see cref="ISubscriber"/>, except that its <c>Multiplexer</c>
/// is the <see cref="NonOwningConnectionMultiplexer"/> view it came from.
/// </summary>
/// <typeparam name="T">The Redis interface.</typeparam>
internal class MultiplexerScopedView<T> : DispatchProxy
    where T : class, IRedisAsync
{
    private T _inner = null!;
    private IConnectionMultiplexer _view = null!;

    internal static T Wrap(T inner, IConnectionMultiplexer view)
    {
        var proxy = Create<T, MultiplexerScopedView<T>>();
        var scoped = (MultiplexerScopedView<T>)(object)proxy;
        scoped._inner = inner;
        scoped._view = view;
        return proxy;
    }

    /// <inheritdoc/>
    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        ArgumentNullException.ThrowIfNull(targetMethod);
        return targetMethod.Name == "get_" + nameof(IRedisAsync.Multiplexer)
            ? _view
            : NonOwningConnectionMultiplexer.Forward(targetMethod, _inner, args);
    }
}
