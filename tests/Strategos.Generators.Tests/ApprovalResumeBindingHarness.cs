// -----------------------------------------------------------------------
// <copyright file="ApprovalResumeBindingHarness.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Reflection;
using Assembly = System.Reflection.Assembly;

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

using Strategos.Generators;
using Strategos.Generators.Tests.Fixtures;
using Strategos.Models;

namespace Strategos.Generators.Tests;

/// <summary>
/// Compiles a workflow through the real source generators and drives the generated
/// saga handlers. Resume commands bind <c>ApprovalRequestId</c> when that member
/// exists, which is the shape a fix adds; the current command has no such member.
/// </summary>
internal static class ApprovalResumeBindingHarness
{
    private static readonly Dictionary<string, Assembly> Compiled = new(StringComparer.Ordinal);

    /// <summary>
    /// Compiles <paramref name="source"/> once and returns the generated assembly.
    /// </summary>
    /// <param name="key">The cache key for this workflow.</param>
    /// <param name="source">The authored workflow source.</param>
    /// <returns>The assembly containing the generated saga.</returns>
    public static Assembly Compile(string key, string source)
    {
        if (Compiled.TryGetValue(key, out var existing))
        {
            return existing;
        }

        var compilation = CSharpCompilation.Create(
            assemblyName: "ApprovalResume_" + key,
            syntaxTrees:
            [
                CSharpSyntaxTree.ParseText(source),
                CSharpSyntaxTree.ParseText("global using System.Collections.Generic;"),
            ],
            references: GeneratorTestHelper.GetCompileGraphReferences(),
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            [new WorkflowIncrementalGenerator().AsSourceGenerator(), new StateReducerIncrementalGenerator().AsSourceGenerator()]);
        driver.RunGeneratorsAndUpdateCompilation(compilation, out var output, out var driverDiagnostics);
        var errors = output.GetDiagnostics()
            .Where(static diagnostic => diagnostic.Severity == DiagnosticSeverity.Error)
            .Concat(driverDiagnostics.Where(static diagnostic => diagnostic.Severity == DiagnosticSeverity.Error))
            .ToArray();
        if (errors.Length > 0)
        {
            throw new InvalidOperationException(
                "Generated workflow did not compile: "
                + string.Join(" | ", errors.Select(static diagnostic => diagnostic.Id + ": " + diagnostic.GetMessage())));
        }

        using var pe = new MemoryStream();
        var emitted = output.Emit(pe);
        if (!emitted.Success)
        {
            throw new InvalidOperationException(
                "Emit failed: "
                + string.Join(" | ", emitted.Diagnostics.Select(static diagnostic => diagnostic.ToString())));
        }

        var assembly = Assembly.Load(pe.ToArray());
        Compiled[key] = assembly;
        return assembly;
    }

    /// <summary>
    /// Starts a saga and runs its first step through to the approval request.
    /// </summary>
    /// <param name="assembly">The generated assembly.</param>
    /// <param name="workflow">The workflow's Pascal name.</param>
    /// <param name="stateTypeName">The state type's simple name.</param>
    /// <param name="configureState">Optional state initializer.</param>
    /// <returns>The parked saga.</returns>
    public static RunningSaga ParkAtFirstApproval(
        Assembly assembly,
        string workflow,
        string stateTypeName,
        Action<object>? configureState = null)
    {
        var running = Start(assembly, workflow, stateTypeName, configureState);
        var firstStart = RequireSingle(Invoke(running.Saga, Create(assembly, $"Start{running.FirstStep}Command", running.WorkflowId)));
        var completed = Invoke(CreateWorker(assembly, running.FirstStep), firstStart);
        _ = Invoke(running.Saga, RequireSingle(completed));
        return running;
    }

    /// <summary>
    /// Starts a saga and leaves it in <c>NotStarted</c>.
    /// </summary>
    /// <param name="assembly">The generated assembly.</param>
    /// <param name="workflow">The workflow's Pascal name.</param>
    /// <param name="stateTypeName">The state type's simple name.</param>
    /// <param name="configureState">Optional state initializer.</param>
    /// <returns>The new saga.</returns>
    public static RunningSaga Start(
        Assembly assembly,
        string workflow,
        string stateTypeName,
        Action<object>? configureState = null)
    {
        var workflowId = Guid.NewGuid();
        var stateType = Require(assembly, "TestNamespace." + stateTypeName);
        var state = Activator.CreateInstance(stateType)
            ?? throw new InvalidOperationException("State could not be constructed.");
        stateType.GetProperty("WorkflowId")?.SetValue(state, workflowId);
        configureState?.Invoke(state);

        var start = Create(assembly, $"Start{workflow}Command", workflowId, state);
        var sagaType = Require(assembly, $"TestNamespace.{workflow}Saga");
        var started = sagaType.GetMethod("Start")!.Invoke(null, [start])
            ?? throw new InvalidOperationException("Saga.Start returned null.");
        var saga = started.GetType().GetField("Item1")!.GetValue(started)
            ?? throw new InvalidOperationException("Saga.Start did not return a saga.");
        var first = started.GetType().GetField("Item2")!.GetValue(started)!.GetType().Name;
        var firstStep = first["Start".Length..^"Command".Length];
        return new RunningSaga(assembly, saga, workflowId, firstStep);
    }

    /// <summary>
    /// Records a pending approval request through the generated setter.
    /// </summary>
    /// <param name="running">The saga.</param>
    /// <param name="approvalPoint">The approval point name.</param>
    /// <param name="requestId">The request id the broker received.</param>
    public static void SetPending(RunningSaga running, string approvalPoint, string requestId)
    {
        var command = Create(
            running.Assembly,
            $"Set{approvalPoint}PendingApprovalCommand",
            running.WorkflowId,
            requestId);
        _ = Invoke(running.Saga, command);
    }

    /// <summary>
    /// Delivers the generated timeout command.
    /// </summary>
    /// <param name="running">The saga.</param>
    /// <param name="approvalPoint">The approval point name.</param>
    /// <param name="requestId">The request id carried by the timeout.</param>
    /// <returns>The messages the timeout handler returned.</returns>
    public static IReadOnlyList<object> Timeout(RunningSaga running, string approvalPoint, string requestId)
    {
        var command = Create(
            running.Assembly,
            $"{approvalPoint}ApprovalTimeoutCommand",
            running.WorkflowId,
            requestId);
        return Invoke(running.Saga, command);
    }

    /// <summary>
    /// Builds a resume command. <paramref name="requestId"/> is written to
    /// <c>ApprovalRequestId</c> when the generated command has that member.
    /// </summary>
    /// <param name="running">The saga the decision is addressed to.</param>
    /// <param name="approvalPoint">The approval point name.</param>
    /// <param name="decision">The approver's decision.</param>
    /// <param name="requestId">The request id the approver is answering, if the command can carry one.</param>
    /// <returns>The generated resume command.</returns>
    public static object Resume(
        RunningSaga running,
        string approvalPoint,
        ApprovalDecision decision,
        string? requestId)
    {
        var type = Require(running.Assembly, $"TestNamespace.Resume{approvalPoint}ApprovalCommand");
        var bound = type.GetConstructors()
            .FirstOrDefault(static ctor => ctor.GetParameters().Any(static parameter =>
                parameter.Name is "approvalRequestId" or "ApprovalRequestId"));
        if (bound is not null)
        {
            var arguments = bound.GetParameters()
                .Select(parameter => parameter.Name switch
                {
                    "workflowId" or "WorkflowId" => (object?)running.WorkflowId,
                    "decision" or "Decision" => decision,
                    "approvalRequestId" or "ApprovalRequestId" => requestId,
                    _ => null,
                })
                .ToArray();
            return bound.Invoke(arguments);
        }

        var command = RequireConstructor(type, [typeof(Guid), typeof(ApprovalDecision), typeof(string), typeof(string)])
            .Invoke([running.WorkflowId, decision, null, null]);
        if (requestId is null)
        {
            return command;
        }

        var property = type.GetProperty("ApprovalRequestId");
        if (property is { CanWrite: true, SetMethod.IsPublic: true })
        {
            property.SetValue(command, requestId);
        }

        var field = type.GetField("ApprovalRequestId");
        field?.SetValue(command, requestId);
        return command;
    }

    /// <summary>
    /// Invokes the generated <c>Handle</c> for <paramref name="message"/> and
    /// enumerates every yielded message. Enumeration is required: the handlers
    /// are iterator methods, so the body does not run until the sequence is read.
    /// </summary>
    /// <param name="target">The saga or worker.</param>
    /// <param name="message">The command or event.</param>
    /// <returns>The messages the handler produced.</returns>
    public static IReadOnlyList<object> Invoke(object target, object message)
    {
        var method = target.GetType()
            .GetMethods(BindingFlags.Instance | BindingFlags.Public)
            .FirstOrDefault(candidate =>
                candidate.Name is "Handle" or "HandleAsync"
                && candidate.GetParameters() is { Length: > 0 } parameters
                && parameters[0].ParameterType.IsInstanceOfType(message));
        if (method is null)
        {
            var available = string.Join(
                ", ",
                target.GetType().GetMethods().Select(static candidate => candidate.ToString()));
            throw new InvalidOperationException(
                $"No Handle method on {target.GetType().Name} accepts {message.GetType().Name}. Methods: {available}");
        }

        var arguments = method.GetParameters().Select(parameter => ArgumentFor(parameter, message, target.GetType())).ToArray();
        var result = method.Invoke(target, arguments);
        if (result is Task task)
        {
            task.GetAwaiter().GetResult();
            result = task.GetType().GetProperty("Result")?.GetValue(task);
        }

        return Materialize(result);
    }

    /// <summary>
    /// Runs every returned <c>Start*Command</c> through its saga handler and worker,
    /// which is the cascade Wolverine performs for a handler return value.
    /// </summary>
    /// <param name="running">The saga.</param>
    /// <param name="messages">The messages a handler returned.</param>
    public static void DispatchStarts(RunningSaga running, IReadOnlyList<object> messages)
    {
        foreach (var message in messages)
        {
            if (!IsStartCommand(message))
            {
                continue;
            }

            var step = message.GetType().Name["Start".Length..^"Command".Length];
            foreach (var workerCommand in Invoke(running.Saga, message))
            {
                if (!workerCommand.GetType().Name.Contains("WorkerCommand", StringComparison.Ordinal))
                {
                    continue;
                }

                _ = Invoke(CreateWorker(running.Assembly, step), workerCommand);
            }
        }
    }

    /// <summary>
    /// Reads the static execution counter on a generated step.
    /// </summary>
    /// <param name="assembly">The generated assembly.</param>
    /// <param name="step">The step type's simple name.</param>
    /// <returns>How many times the step body has run in this assembly.</returns>
    public static int Executions(Assembly assembly, string step)
    {
        var field = Require(assembly, "TestNamespace." + step).GetField("Executions");
        return field is null ? 0 : (int)field.GetValue(null)!;
    }

    /// <summary>
    /// Zeroes a step's execution counter.
    /// </summary>
    /// <param name="assembly">The generated assembly.</param>
    /// <param name="step">The step type's simple name.</param>
    public static void Reset(Assembly assembly, string step)
    {
        Require(assembly, "TestNamespace." + step).GetField("Executions")?.SetValue(null, 0);
    }

    /// <summary>
    /// Names of the <c>Start*Command</c> messages in <paramref name="messages"/>.
    /// </summary>
    /// <param name="messages">Handler output.</param>
    /// <returns>The start-command type names.</returns>
    public static IReadOnlyList<string> StartNames(IReadOnlyList<object> messages) =>
        messages.Where(IsStartCommand).Select(static message => message.GetType().Name).ToArray();

    private static object CreateWorker(Assembly assembly, string step)
    {
        var handlerType = Require(assembly, "TestNamespace." + step + "Handler");
        var constructor = handlerType.GetConstructors().Single();
        var arguments = constructor.GetParameters().Select(parameter =>
        {
            if (parameter.ParameterType.IsGenericType
                && parameter.ParameterType.GetGenericTypeDefinition() == typeof(ILogger<>))
            {
                return NullLogger(parameter.ParameterType.GetGenericArguments()[0]);
            }

            return Activator.CreateInstance(parameter.ParameterType)
                ?? throw new InvalidOperationException($"Could not construct {parameter.ParameterType.Name}.");
        }).ToArray();
        return constructor.Invoke(arguments);
    }

    private static object ArgumentFor(ParameterInfo parameter, object message, Type targetType)
    {
        if (parameter.ParameterType.IsInstanceOfType(message))
        {
            return message;
        }

        if (parameter.ParameterType == typeof(CancellationToken))
        {
            return CancellationToken.None;
        }

        if (parameter.ParameterType.IsGenericType
            && parameter.ParameterType.GetGenericTypeDefinition() == typeof(ILogger<>))
        {
            return NullLogger(parameter.ParameterType.GetGenericArguments()[0]);
        }

        throw new InvalidOperationException(
            $"Cannot supply {parameter.ParameterType.Name} to {targetType.Name}.{parameter.Member.Name}.");
    }

    private static object NullLogger(Type category) =>
        Activator.CreateInstance(typeof(NullLogger<>).MakeGenericType(category))
        ?? throw new InvalidOperationException("Could not construct a logger for " + category.FullName);

    private static object Create(Assembly assembly, string typeName, params object?[] arguments)
    {
        var type = Require(assembly, "TestNamespace." + typeName);
        return Activator.CreateInstance(type, arguments)
            ?? throw new InvalidOperationException($"Could not construct {typeName}.");
    }

    private static ConstructorInfo RequireConstructor(Type type, Type[] signature) =>
        type.GetConstructor(signature)
        ?? throw new InvalidOperationException(
            $"{type.Name} has no constructor ({string.Join(", ", signature.Select(static item => item.Name))}). "
            + string.Join(" | ", type.GetConstructors().Select(static ctor => ctor.ToString())));

    private static Type Require(Assembly assembly, string name) =>
        assembly.GetType(name, throwOnError: false)
        ?? throw new InvalidOperationException(
            $"Type {name} was not generated. Types: "
            + string.Join(", ", assembly.GetTypes().Select(static type => type.FullName)));

    private static object RequireSingle(IReadOnlyList<object> messages)
    {
        if (messages.Count != 1)
        {
            throw new InvalidOperationException(
                "Expected one message but got: " + string.Join(", ", messages.Select(static message => message.GetType().Name)));
        }

        return messages[0];
    }

    private static List<object> Materialize(object? result)
    {
        if (result is null)
        {
            return [];
        }

        if (result is System.Collections.IEnumerable enumerable and not string)
        {
            var list = new List<object>();
            foreach (var item in enumerable)
            {
                if (item is not null)
                {
                    list.Add(item);
                }
            }

            return list;
        }

        return [result];
    }

    private static bool IsStartCommand(object message)
    {
        var name = message.GetType().Name;
        return name.StartsWith("Start", StringComparison.Ordinal)
            && name.EndsWith("Command", StringComparison.Ordinal);
    }
}

/// <summary>
/// One generated saga instance and the assembly it was compiled from.
/// </summary>
/// <param name="Assembly">The generated assembly.</param>
/// <param name="Saga">The saga instance.</param>
/// <param name="WorkflowId">The saga identity.</param>
/// <param name="FirstStep">The first step's simple name.</param>
internal sealed record RunningSaga(Assembly Assembly, object Saga, Guid WorkflowId, string FirstStep)
{
    /// <summary>Gets the saga phase name.</summary>
    public string Phase => Saga.GetType().GetProperty("Phase")!.GetValue(Saga)!.ToString()!;

    /// <summary>Gets or sets the pending approval request id on this saga.</summary>
    public string? Pending
    {
        get => (string?)Saga.GetType().GetProperty("PendingApprovalRequestId")!.GetValue(Saga);
        set => Saga.GetType().GetProperty("PendingApprovalRequestId")!.SetValue(Saga, value);
    }

    /// <summary>Gets whether the saga has been marked completed.</summary>
    public bool IsCompleted => (bool)Saga.GetType().GetMethod("IsCompleted")!.Invoke(Saga, null)!;
}
