// =============================================================================
// <copyright file="ServiceFactory.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Execution;

/// <summary>Binds immutable registration inputs once while retaining per-scope service resolution.</summary>
internal static class ServiceFactory
{
    internal static Func<IServiceProvider, TService> Bind<TState, TService>(
        TState state,
        Func<IServiceProvider, TState, TService> factory)
    {
        ArgumentNullException.ThrowIfNull(factory);
        return new Registration<TState, TService>(state, factory).Create;
    }

    internal static Func<IServiceProvider, object?, TService> BindKeyed<TState, TService>(
        TState state,
        Func<IServiceProvider, object?, TState, TService> factory)
    {
        ArgumentNullException.ThrowIfNull(factory);
        return new KeyedRegistration<TState, TService>(state, factory).Create;
    }

    private sealed class Registration<TState, TService>(
        TState state,
        Func<IServiceProvider, TState, TService> factory)
    {
        internal TService Create(IServiceProvider provider) => factory(provider, state);
    }

    private sealed class KeyedRegistration<TState, TService>(
        TState state,
        Func<IServiceProvider, object?, TState, TService> factory)
    {
        internal TService Create(IServiceProvider provider, object? key) => factory(provider, key, state);
    }
}
