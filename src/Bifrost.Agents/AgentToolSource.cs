// =============================================================================
// <copyright file="AgentToolSource.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Reflection;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.AI;
using Strategos.Agents.Abstractions;
using Strategos.Agents.Exceptions;

namespace Strategos.Agents;

/// <summary>
/// In-process <see cref="IToolSource"/> adapter (DR-8). Builds <see cref="AIFunction"/>s
/// from ordinary CLR members rather than an external protocol: either by reflecting the
/// <c>[AgentTool]</c>-annotated methods of an instance (<see cref="FromObject"/>) or by
/// wrapping explicit delegates (<see cref="FromDelegates"/>). Each
/// <see cref="System.ComponentModel.DescriptionAttribute"/> on a method flows into the
/// resulting AIFunction, and <see cref="AgentToolAttribute.Name"/> overrides the tool
/// name. The adapter carries no <c>ModelContextProtocol</c> dependency (INV-3) and
/// surfaces any reflection/factory failure as an <see cref="AgentToolSourceException"/>
/// (AGAG007) naming the source type.
/// </summary>
public sealed class AgentToolSource : IToolSource
{
    private static readonly ConditionalWeakTable<Type, AnnotatedMethod[]> ReflectedMethodCache = new();
    private static readonly Task<IReadOnlyList<AIFunction>> EmptyToolsTask =
        Task.FromResult<IReadOnlyList<AIFunction>>(Array.Empty<AIFunction>());

    private readonly Func<IReadOnlyList<AIFunction>> _build;
    private readonly string _sourceType;
    private Task<IReadOnlyList<AIFunction>>? _cachedToolsTask;

    private AgentToolSource(string sourceType, Func<IReadOnlyList<AIFunction>> build)
    {
        _sourceType = sourceType;
        _build = build;
    }

    /// <summary>
    /// Creates a tool source from the <c>[AgentTool]</c>-annotated public and non-public
    /// instance methods declared on <paramref name="instance"/>'s runtime type. Methods
    /// without the attribute are ignored; a type with no annotated methods yields an
    /// empty (non-null) tool list.
    /// </summary>
    /// <param name="instance">The object whose annotated methods become tools.</param>
    /// <returns>An in-process tool source over the annotated methods.</returns>
    public static AgentToolSource FromObject(object instance)
    {
        ArgumentNullException.ThrowIfNull(instance);

        var type = instance.GetType();
        return new AgentToolSource(type.FullName ?? type.Name, () =>
        {
            var descriptors = ReflectedMethodCache.GetValue(type, ReflectAnnotatedMethods);
            if (descriptors.Length == 0)
            {
                return Array.Empty<AIFunction>();
            }

            var tools = new AIFunction[descriptors.Length];
            for (int i = 0; i < descriptors.Length; i++)
            {
                var descriptor = descriptors[i];
                tools[i] = AIFunctionFactory.Create(descriptor.Method, instance, descriptor.Options);
            }

            return tools;
        });
    }

    /// <summary>
    /// Creates a tool source from explicit delegates. Each delegate becomes one
    /// <see cref="AIFunction"/> via <see cref="AIFunctionFactory"/>.
    /// </summary>
    /// <param name="delegates">The delegates to expose as tools.</param>
    /// <returns>An in-process tool source over the supplied delegates.</returns>
    public static AgentToolSource FromDelegates(params Delegate[] delegates)
    {
        ArgumentNullException.ThrowIfNull(delegates);

        return new AgentToolSource(nameof(AgentToolSource), () =>
        {
            if (delegates.Length == 0)
            {
                return Array.Empty<AIFunction>();
            }

            var tools = new AIFunction[delegates.Length];
            for (int i = 0; i < delegates.Length; i++)
            {
                var d = delegates[i];
                ArgumentNullException.ThrowIfNull(d, nameof(delegates));
                tools[i] = AIFunctionFactory.Create(d);
            }

            return tools;
        });
    }

    /// <inheritdoc/>
    public Task<IReadOnlyList<AIFunction>> GetToolsAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var cached = Volatile.Read(ref _cachedToolsTask);
        if (cached is not null)
        {
            return cached;
        }

        try
        {
            var built = _build();
            var task = built.Count == 0 ? EmptyToolsTask : Task.FromResult(built);
            Volatile.Write(ref _cachedToolsTask, task);
            return task;
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            throw new AgentToolSourceException(
                "In-process tool source failed to resolve its AIFunctions.",
                _sourceType,
                ex);
        }
    }

    private static AnnotatedMethod[] ReflectAnnotatedMethods(Type type)
    {
        const BindingFlags flags = BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance;
        var methods = type.GetMethods(flags);
        List<AnnotatedMethod>? discovered = null;
        for (int i = 0; i < methods.Length; i++)
        {
            var method = methods[i];
            var attribute = method.GetCustomAttribute<AgentToolAttribute>(inherit: false);
            if (attribute is null)
            {
                continue;
            }

            discovered ??= new List<AnnotatedMethod>(4);
            discovered.Add(new AnnotatedMethod(method, new AIFunctionFactoryOptions { Name = attribute.Name }));
        }

        return discovered is null ? [] : discovered.ToArray();
    }

    private readonly record struct AnnotatedMethod(MethodInfo Method, AIFunctionFactoryOptions Options);
}
