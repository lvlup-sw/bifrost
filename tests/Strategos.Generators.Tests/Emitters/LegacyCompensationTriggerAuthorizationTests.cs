// -----------------------------------------------------------------------
// <copyright file="LegacyCompensationTriggerAuthorizationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections;
using System.Reflection;
using System.Runtime.Loader;

using Marten;

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

using NSubstitute;

using Wolverine;
using Wolverine.ErrorHandling;
using Wolverine.Runtime;
using Wolverine.Runtime.Handlers;

namespace Strategos.Generators.Tests.Emitters;

/// <summary>
/// Spec for legacy compensation and <c>OnFailure</c> failure triggers.
/// </summary>
/// <remarks>
/// A no-argument <c>.Compensate&lt;T&gt;()</c> workflow, and a workflow whose recovery
/// is only <c>OnFailure</c>, lower a trigger handler that stores the command's
/// exception fields and dispatches the inverse or recovery worker. These tests drive
/// the generated saga to the in-flight forward step, then deliver a trigger built
/// without a saga-minted failure identity and cascade every message the handler
/// returns into the generated worker. They fail while that unbound trigger still
/// changes the saga or runs the inverse. The worker error policy's own trigger must
/// still run its inverse once.
/// </remarks>
[Property("Category", "Unit")]
public sealed class LegacyCompensationTriggerAuthorizationTests
{
    private const string SecretMarker = "saga-held-marker";

    /// <summary>
    /// An in-flight legacy saga must ignore a trigger that names its current step
    /// when the forward worker has not thrown and the worker error policy did not
    /// publish the trigger.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task InFlightLegacySaga_IgnoresTriggerNamingItsCurrentStep()
    {
        var fixture = SagaFixture.Start(PayWorkflowKind.Single);
        await fixture.DeliverAttackerTriggerAsync("HoldChargeStep");
        await fixture.AssertUntouchedAsync("HoldChargeStep");
    }

    /// <summary>
    /// A single-inverse legacy handler must ignore a trigger whose step name is not
    /// the in-flight step. That handler currently dispatches its only inverse for
    /// every name.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task InFlightLegacySaga_IgnoresTriggerNamingADifferentStep()
    {
        var fixture = SagaFixture.Start(PayWorkflowKind.Single);
        await fixture.DeliverAttackerTriggerAsync("NotTheInFlightStep");
        await fixture.AssertUntouchedAsync("HoldChargeStep");
    }

    /// <summary>
    /// With two compensated steps, a trigger naming the step that is not in flight
    /// must not run either inverse and must not complete the saga.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task InFlightLegacySaga_IgnoresTriggerSelectingAnotherInverse()
    {
        var fixture = SagaFixture.Start(PayWorkflowKind.Multi);
        await fixture.DeliverAttackerTriggerAsync("HoldShipStep");
        await fixture.AssertUntouchedAsync("HoldChargeStep");
    }

    /// <summary>
    /// The in-flight step's name is not a failure claim. The trigger has to carry
    /// the one-time identity minted for the execution that actually failed.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task InFlightMultiInverseSaga_IgnoresTriggerNamingTheInFlightStep()
    {
        var fixture = SagaFixture.Start(PayWorkflowKind.Multi);
        await fixture.DeliverAttackerTriggerAsync("HoldChargeStep");
        await fixture.AssertUntouchedAsync("HoldChargeStep");
    }

    /// <summary>
    /// Compensation together with <c>OnFailure</c> shares the compensation trigger.
    /// An unbound trigger must not run the inverse or the recovery step.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task InFlightLegacySaga_WithOnFailure_IgnoresUnboundTrigger()
    {
        var fixture = SagaFixture.Start(PayWorkflowKind.CompensationAndOnFailure);
        await fixture.DeliverAttackerTriggerAsync("HoldChargeStep");
        await fixture.AssertUntouchedAsync("HoldChargeStep");
    }

    /// <summary>
    /// An <c>OnFailure</c>-only workflow uses the failure-handler trigger. Publishing
    /// it must not start the recovery step or store the attacker's exception fields.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task InFlightOnFailureSaga_IgnoresUnboundTrigger()
    {
        var fixture = SagaFixture.Start(PayWorkflowKind.OnFailureOnly);
        await fixture.DeliverAttackerTriggerAsync("HoldChargeStep");
        await fixture.AssertUntouchedAsync("HoldChargeStep");
    }

    /// <summary>
    /// The trigger the generated worker error policy publishes after the forward
    /// step throws runs the declared inverse once, against the saga's state, and
    /// completes the saga. A second trigger built without that failure identity
    /// must not run the inverse again.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task WorkerErrorPolicyTrigger_RunsInverseOnce_AndReplayIsIgnored()
    {
        var fixture = SagaFixture.Start(PayWorkflowKind.Single);
        var policyTrigger = await fixture.CaptureErrorPolicyTriggerAsync();
        await fixture.CascadeAsync(policyTrigger);

        await Assert.That(fixture.CallsContaining("RefundStep")).IsEqualTo(1);
        await Assert.That(string.Join(",", fixture.CallMarkers("RefundStep"))).IsEqualTo(SecretMarker);
        await Assert.That(fixture.IsCompleted()).IsTrue();

        await fixture.DeliverAttackerTriggerAsync("HoldChargeStep");

        await Assert.That(fixture.CallsContaining("RefundStep")).IsEqualTo(1);
        await Assert.That(fixture.CallsContaining("NotifyStep")).IsEqualTo(0);
    }

    /// <summary>
    /// Event-sourced legacy compensation appends <c>StepFailed</c> from the same
    /// unbound trigger that yields the inverse. Neither the append nor the inverse
    /// may happen, and the saga fields must stay as they were.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task EventSourcedLegacySaga_IgnoresUnboundTriggerBeforeAppendingOrCompensating()
    {
        var events = Substitute.For<Marten.Events.IEventStoreOperations>();
        var session = Substitute.For<IDocumentSession>();
        session.Events.Returns(events);
        var fixture = SagaFixture.Start(PayWorkflowKind.EventSourced, session);
        await fixture.DeliverAttackerTriggerAsync("HoldChargeStep");

        await fixture.AssertUntouchedAsync("HoldChargeStep");
        await Assert.That(events.ReceivedCalls()).IsEmpty();
    }

    private static Delegate? FindCompensatingDelegate(object root)
    {
        var seen = new HashSet<object>(ReferenceEqualityComparer.Instance);
        var pending = new Queue<object>();
        pending.Enqueue(root);
        while (pending.Count > 0)
        {
            var current = pending.Dequeue();
            if (!seen.Add(current))
            {
                continue;
            }

            foreach (var field in current.GetType().GetFields(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic))
            {
                object? value;
                try
                {
                    value = field.GetValue(current);
                }
                catch (TargetException)
                {
                    continue;
                }

                if (value is Delegate compensating && IsCompensatingPublisher(compensating))
                {
                    return compensating;
                }

                if (value is null || value is string || value.GetType().IsPrimitive || value.GetType().IsEnum)
                {
                    continue;
                }

                if (value.GetType().Namespace?.StartsWith("System", StringComparison.Ordinal) == true
                    && value is not Delegate)
                {
                    continue;
                }

                pending.Enqueue(value);
            }
        }

        return null;
    }

    private static bool IsCompensatingPublisher(Delegate compensating)
    {
        var type = compensating.GetType();
        if (!type.IsGenericType || type.GetGenericTypeDefinition() != typeof(Func<,,,>))
        {
            return false;
        }

        var arguments = type.GetGenericArguments();
        return arguments[1] == typeof(Exception)
            && arguments[2] == typeof(IMessageBus)
            && arguments[3] == typeof(ValueTask);
    }

    private sealed class PublishedMessage
    {
        public object? Message { get; set; }
    }

    private class RecordingBus : DispatchProxy
    {
        private PublishedMessage published = null!;

        public static IMessageBus Create(PublishedMessage published)
        {
            var bus = Create<IMessageBus, RecordingBus>();
            ((RecordingBus)(object)bus).published = published;
            return bus;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod?.Name == "PublishAsync" && args is { Length: > 0 })
            {
                this.published.Message = args[0];
            }

            if (targetMethod?.ReturnType == typeof(ValueTask))
            {
                return default(ValueTask);
            }

            if (targetMethod?.ReturnType == typeof(Task))
            {
                return Task.CompletedTask;
            }

            return null;
        }
    }

    private enum PayWorkflowKind
    {
        Single,
        Multi,
        CompensationAndOnFailure,
        OnFailureOnly,
        EventSourced,
    }

    private sealed class SagaFixture
    {
        private readonly Assembly assembly;
        private readonly object saga;
        private readonly object logger;
        private readonly object? session;
        private readonly string phase;
        private readonly string executions;

        private SagaFixture(
            Assembly assembly,
            object saga,
            object logger,
            object? session,
            string phase,
            string executions)
        {
            this.assembly = assembly;
            this.saga = saga;
            this.logger = logger;
            this.session = session;
            this.phase = phase;
            this.executions = executions;
        }

        public static SagaFixture Start(PayWorkflowKind kind, object? session = null)
        {
            var assembly = CompileWorkflow(kind);
            var sagaType = RequiredType(assembly, "LegacyTriggerAttack.PaySaga");
            var stateType = RequiredType(assembly, "LegacyTriggerAttack.PayState");
            var workflowId = Guid.NewGuid();
            var state = Activator.CreateInstance(stateType)!;
            stateType.GetProperty("WorkflowId")!.SetValue(state, workflowId);
            stateType.GetProperty("Marker")!.SetValue(state, SecretMarker);
            if (stateType.GetProperty("Id") is { } id)
            {
                id.SetValue(state, workflowId);
            }

            var start = CreateMessage(
                RequiredType(assembly, "LegacyTriggerAttack.StartPayCommand"),
                workflowId,
                state);
            var started = sagaType.GetMethod("Start", BindingFlags.Public | BindingFlags.Static)!
                .Invoke(null, [start])!;
            var saga = started.GetType().GetField("Item1")!.GetValue(started)!;
            var startStep = started.GetType().GetField("Item2")!.GetValue(started)!;
            var logger = NullLogger(sagaType);
            _ = InvokeSaga(saga, startStep, logger, session);
            return new SagaFixture(
                assembly,
                saga,
                logger,
                session,
                PhaseName(saga),
                Executions(saga));
        }

        public async Task DeliverAttackerTriggerAsync(string failedStepName)
        {
            var trigger = CreateMessage(
                RequiredType(this.assembly, "LegacyTriggerAttack.TriggerPayFailureHandlerCommand"),
                this.WorkflowId(),
                failedStepName,
                "unbound failure",
                "InvalidOperationException",
                "attacker-stack");
            await this.CascadeAsync(trigger);
        }

        public async Task<object> CaptureErrorPolicyTriggerAsync()
        {
            var worker = this.ForwardWorker();
            var handlerType = this.assembly.GetTypes().Single(type => type.Name == "HoldChargeStepHandler");
            var configure = handlerType.GetMethod("Configure", BindingFlags.Public | BindingFlags.Static)
                ?? throw new InvalidOperationException("HoldChargeStepHandler did not emit Configure(HandlerChain).");
            var chain = new HandlerChain(worker.GetType(), new HandlerGraph());
            configure.Invoke(null, [chain]);

            var failure = new InvalidOperationException("forward step failed");
            var envelope = new Envelope(worker) { Attempts = 1 };
            IContinuation? continuation = null;
            foreach (FailureRule rule in chain.Failures)
            {
                if (rule.TryCreateContinuation(failure, envelope, out var created))
                {
                    continuation = created;
                    break;
                }
            }

            if (continuation is null)
            {
                throw new InvalidOperationException("The generated error policy did not build a continuation.");
            }

            var compensating = FindCompensatingDelegate(continuation)
                ?? throw new InvalidOperationException(
                    "The generated compensating action did not close over a trigger publisher.");
            var published = new PublishedMessage();
            var bus = RecordingBus.Create(published);
            var result = compensating.DynamicInvoke(worker, failure, bus);
            if (result is ValueTask valueTask)
            {
                await valueTask;
            }

            return published.Message
                ?? throw new InvalidOperationException("The worker error policy published no failure trigger.");
        }

        public async Task CascadeAsync(object? message)
        {
            if (message is null)
            {
                return;
            }

            if (message is IEnumerable enumerable and not string)
            {
                foreach (var item in enumerable)
                {
                    await this.CascadeAsync(item);
                }

                return;
            }

            var messageType = message.GetType();
            if (messageType.Name.Contains("WorkerCommand", StringComparison.Ordinal))
            {
                var completed = await ExecuteWorkerAsync(this.assembly, message);
                await this.CascadeAsync(completed);
                return;
            }

            if (!HasSagaHandle(this.saga, messageType))
            {
                return;
            }

            var result = InvokeSaga(this.saga, message, this.logger, this.session);
            await this.CascadeAsync(result);
        }

        public async Task AssertUntouchedAsync(string expectedPhase)
        {
            await Assert.That(PhaseName(this.saga)).IsEqualTo(expectedPhase);
            await Assert.That(PhaseName(this.saga)).IsEqualTo(this.phase);
            await Assert.That(this.saga.GetType().GetProperty("FailedStepName")!.GetValue(this.saga)).IsNull();
            await Assert.That(this.saga.GetType().GetProperty("FailureExceptionMessage")!.GetValue(this.saga)).IsNull();
            await Assert.That(this.saga.GetType().GetProperty("FailureExceptionType")!.GetValue(this.saga)).IsNull();
            await Assert.That(this.saga.GetType().GetProperty("FailureStackTrace")!.GetValue(this.saga)).IsNull();
            await Assert.That(this.saga.GetType().GetProperty("FailureTimestamp")!.GetValue(this.saga)).IsNull();
            await Assert.That(this.IsCompleted()).IsFalse();
            await Assert.That(Executions(this.saga)).IsEqualTo(this.executions);
            var state = this.saga.GetType().GetProperty("State")!.GetValue(this.saga)!;
            await Assert.That(state.GetType().GetProperty("Marker")!.GetValue(state)).IsEqualTo(SecretMarker);
            await Assert.That(this.CallsContaining("RefundStep")).IsEqualTo(0);
            await Assert.That(this.CallsContaining("RefundShipStep")).IsEqualTo(0);
            await Assert.That(this.CallsContaining("NotifyStep")).IsEqualTo(0);
            await Assert.That(this.CallsContaining("FinishStep")).IsEqualTo(0);
        }

        public int CallsContaining(string step) =>
            SnapshotCalls(this.assembly).Count(call => call.StartsWith(step + ":", StringComparison.Ordinal));

        public string[] CallMarkers(string step) =>
            SnapshotCalls(this.assembly)
                .Where(call => call.StartsWith(step + ":", StringComparison.Ordinal))
                .Select(call => call[(step.Length + 1)..])
                .ToArray();

        public bool IsCompleted() =>
            (bool)this.saga.GetType().GetMethod("IsCompleted")!.Invoke(this.saga, null)!;

        private object ForwardWorker()
        {
            var executions = (IDictionary)this.saga.GetType().GetProperty("ActiveStepExecutions")!.GetValue(this.saga)!;
            if (executions.Count != 1)
            {
                throw new InvalidOperationException(
                    "Expected one in-flight forward execution before reading its worker command.");
            }

            var executionId = executions.Values.Cast<Guid>().Single();
            var workerType = RequiredType(this.assembly, "LegacyTriggerAttack.ExecuteHoldChargeStepWorkerCommand");
            var state = this.saga.GetType().GetProperty("State")!.GetValue(this.saga)!;
            return CreateMessage(workerType, this.WorkflowId(), executionId, state);
        }

        private Guid WorkflowId() =>
            (Guid)this.saga.GetType().GetProperty("WorkflowId")!.GetValue(this.saga)!;
    }

    private static object? InvokeSaga(object saga, object message, object logger, object? session)
    {
        var method = saga.GetType().GetMethods(BindingFlags.Public | BindingFlags.Instance)
            .Single(candidate =>
            {
                var parameters = candidate.GetParameters();
                return candidate.Name == "Handle"
                    && parameters.Length > 0
                    && parameters[0].ParameterType == message.GetType();
            });
        var arguments = method.GetParameters().Select(parameter => ArgumentFor(parameter, message, logger, session)).ToArray();
        return method.Invoke(saga, arguments);
    }

    private static bool HasSagaHandle(object saga, Type messageType) =>
        saga.GetType().GetMethods(BindingFlags.Public | BindingFlags.Instance).Any(candidate =>
        {
            var parameters = candidate.GetParameters();
            return candidate.Name == "Handle"
                && parameters.Length > 0
                && parameters[0].ParameterType == messageType;
        });

    private static object? ArgumentFor(ParameterInfo parameter, object message, object logger, object? session)
    {
        if (parameter.ParameterType == message.GetType())
        {
            return message;
        }

        if (parameter.ParameterType.IsInstanceOfType(logger)
            || parameter.ParameterType.Name.StartsWith("ILogger", StringComparison.Ordinal))
        {
            return logger;
        }

        if (session is not null && parameter.ParameterType.IsInstanceOfType(session))
        {
            return session;
        }

        if (parameter.ParameterType == typeof(CancellationToken))
        {
            return CancellationToken.None;
        }

        throw new InvalidOperationException(
            "No value for saga handler parameter " + parameter.ParameterType.Name + ".");
    }

    private static async Task<object?> ExecuteWorkerAsync(Assembly assembly, object command)
    {
        var handlerType = assembly.GetTypes().Single(candidate =>
            candidate.GetMethods(BindingFlags.Public | BindingFlags.Instance).Any(method =>
                method.Name == "Handle"
                && method.GetParameters().Length >= 1
                && method.GetParameters()[0].ParameterType == command.GetType()));
        var constructor = handlerType.GetConstructors().Single();
        var step = Activator.CreateInstance(constructor.GetParameters()[0].ParameterType)!;
        var handler = Activator.CreateInstance(handlerType, step, NullLogger(handlerType))!;
        var method = handlerType.GetMethods().Single(candidate =>
            candidate.Name == "Handle"
            && candidate.GetParameters()[0].ParameterType == command.GetType());
        var result = method.Invoke(handler, [command, CancellationToken.None]);
        if (result is not Task task)
        {
            return result;
        }

        await task;
        var resultProperty = task.GetType().GetProperty("Result");
        return resultProperty?.GetValue(task);
    }

    private static string PhaseName(object saga) =>
        saga.GetType().GetProperty("Phase")!.GetValue(saga)!.ToString()!;

    private static string Executions(object saga)
    {
        var executions = (IDictionary)saga.GetType().GetProperty("ActiveStepExecutions")!.GetValue(saga)!;
        return string.Join(
            ",",
            executions.Keys.Cast<object>().OrderBy(key => key.ToString(), StringComparer.Ordinal)
                .Select(key => key + "=" + executions[key]));
    }

    private static object CreateMessage(Type messageType, params object?[] arguments) =>
        messageType.GetConstructors(BindingFlags.Public | BindingFlags.Instance)
            .Single(constructor => constructor.GetParameters().Length == arguments.Length)
            .Invoke(arguments);

    private static object NullLogger(Type category) =>
        typeof(NullLogger<>).MakeGenericType(category)
            .GetField("Instance", BindingFlags.Public | BindingFlags.Static)!
            .GetValue(null)!;

    private static string[] SnapshotCalls(Assembly assembly)
    {
        var gate = RequiredType(assembly, "LegacyTriggerAttack.AttackGate");
        return (string[])gate.GetMethod("Snapshot", BindingFlags.Public | BindingFlags.Static)!.Invoke(null, null)!;
    }

    private static Type RequiredType(Assembly assembly, string fullName) =>
        assembly.GetType(fullName, throwOnError: true)!;

    private static Assembly CompileWorkflow(PayWorkflowKind kind)
    {
        var compilation = CSharpCompilation.Create(
            "LegacyTrigger_" + Guid.NewGuid().ToString("N"),
            syntaxTrees:
            [
                CSharpSyntaxTree.ParseText(WorkflowSource(kind)),
                CSharpSyntaxTree.ParseText("global using System.Collections.Generic;"),
            ],
            references: MetadataReferences(),
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            new WorkflowIncrementalGenerator().AsSourceGenerator(),
            new StateReducerIncrementalGenerator().AsSourceGenerator());
        driver = driver.RunGeneratorsAndUpdateCompilation(
            compilation,
            out var output,
            out var driverDiagnostics);
        var errors = driverDiagnostics
            .Concat(output.GetDiagnostics())
            .Where(diagnostic => diagnostic.Severity == DiagnosticSeverity.Error)
            .Select(diagnostic => diagnostic.Id + ": " + diagnostic.GetMessage())
            .ToList();
        if (errors.Count > 0)
        {
            throw new InvalidOperationException(
                "Legacy trigger fixture failed compilation: " + string.Join(" | ", errors));
        }

        using var stream = new MemoryStream();
        var emit = output.Emit(stream);
        if (!emit.Success)
        {
            throw new InvalidOperationException(
                "Legacy trigger fixture failed emission: "
                + string.Join(" | ", emit.Diagnostics.Select(diagnostic => diagnostic.ToString())));
        }

        stream.Position = 0;
        return AssemblyLoadContext.Default.LoadFromStream(stream);
    }

    private static IEnumerable<MetadataReference> MetadataReferences()
    {
        var references = new List<MetadataReference>();
        var paths = new HashSet<string>(StringComparer.Ordinal);
        void AddReference(string path)
        {
            if (!string.IsNullOrEmpty(path) && paths.Add(path))
            {
                references.Add(MetadataReference.CreateFromFile(path));
            }
        }

        foreach (var path in Directory.EnumerateFiles(AppContext.BaseDirectory, "*.dll"))
        {
            AddReference(path);
        }

        if (AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") is string platformAssemblies)
        {
            foreach (var path in platformAssemblies.Split(Path.PathSeparator))
            {
                AddReference(path);
            }
        }

        foreach (var loaded in AppDomain.CurrentDomain.GetAssemblies())
        {
            if (!loaded.IsDynamic && !string.IsNullOrEmpty(loaded.Location))
            {
                AddReference(loaded.Location);
            }
        }

        return references;
    }

    private static string WorkflowSource(PayWorkflowKind kind)
    {
        var definition = kind switch
        {
            PayWorkflowKind.Single => """
                    .StartWith<HoldChargeStep>(step => step.Compensate<RefundStep>())
                    .Finally<FinishStep>();
                """,
            PayWorkflowKind.Multi => """
                    .StartWith<HoldChargeStep>(step => step.Compensate<RefundStep>())
                    .Then<HoldShipStep>(step => step.Compensate<RefundShipStep>())
                    .Finally<FinishStep>();
                """,
            PayWorkflowKind.CompensationAndOnFailure => """
                    .StartWith<HoldChargeStep>(step => step.Compensate<RefundStep>())
                    .OnFailure(handler => handler.Then<NotifyStep>())
                    .Finally<FinishStep>();
                """,
            PayWorkflowKind.OnFailureOnly => """
                    .StartWith<HoldChargeStep>()
                    .OnFailure(handler => handler.Then<NotifyStep>())
                    .Finally<FinishStep>();
                """,
            PayWorkflowKind.EventSourced => """
                    .StartWith<HoldChargeStep>(step => step.Compensate<RefundStep>())
                    .Finally<FinishStep>();
                """,
            _ => throw new ArgumentOutOfRangeException(nameof(kind)),
        };
        var persistence = kind == PayWorkflowKind.EventSourced
            ? ", Persistence = PersistenceMode.EventSourced"
            : string.Empty;
        var stateBase = kind == PayWorkflowKind.EventSourced
            ? "IEventSourcedState<PayState>"
            : "IWorkflowState";
        var eventMembers = kind == PayWorkflowKind.EventSourced
            ? """
                    public Guid Id { get; init; }

                    public PayState ApplyEvent(IProgressEvent evt) => this;
                """
            : string.Empty;
        var eventUsings = kind == PayWorkflowKind.EventSourced
            ? "using Strategos.Agents.Abstractions;"
            : string.Empty;

        return $$"""
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Strategos.Abstractions;
            using Strategos.Attributes;
            using Strategos.Builders;
            using Strategos.Definitions;
            using Strategos.Steps;
            {{eventUsings}}

            namespace LegacyTriggerAttack;

            public static class AttackGate
            {
                private static readonly object Sync = new();
                private static readonly List<string> Calls = new();

                public static void Record(string step, string marker)
                {
                    lock (Sync)
                    {
                        Calls.Add(step + ":" + marker);
                    }
                }

                public static string[] Snapshot()
                {
                    lock (Sync)
                    {
                        return Calls.ToArray();
                    }
                }
            }

            [WorkflowState]
            public sealed record PayState : {{stateBase}}
            {
                public Guid WorkflowId { get; init; }

                public string Marker { get; init; } = "";

                {{eventMembers}}
            }

            public sealed class HoldChargeStep : IWorkflowStep<PayState>
            {
                public Task<StepResult<PayState>> ExecuteAsync(
                    PayState state,
                    StepContext context,
                    CancellationToken cancellationToken)
                {
                    AttackGate.Record(nameof(HoldChargeStep), state.Marker);
                    throw new InvalidOperationException("forward step failed");
                }
            }

            public sealed class HoldShipStep : IWorkflowStep<PayState>
            {
                public Task<StepResult<PayState>> ExecuteAsync(
                    PayState state,
                    StepContext context,
                    CancellationToken cancellationToken)
                {
                    AttackGate.Record(nameof(HoldShipStep), state.Marker);
                    throw new InvalidOperationException("ship step failed");
                }
            }

            public sealed class RefundStep : IWorkflowStep<PayState>
            {
                public Task<StepResult<PayState>> ExecuteAsync(
                    PayState state,
                    StepContext context,
                    CancellationToken cancellationToken)
                {
                    AttackGate.Record(nameof(RefundStep), state.Marker);
                    return Task.FromResult(StepResult<PayState>.FromState(state));
                }
            }

            public sealed class RefundShipStep : IWorkflowStep<PayState>
            {
                public Task<StepResult<PayState>> ExecuteAsync(
                    PayState state,
                    StepContext context,
                    CancellationToken cancellationToken)
                {
                    AttackGate.Record(nameof(RefundShipStep), state.Marker);
                    return Task.FromResult(StepResult<PayState>.FromState(state));
                }
            }

            public sealed class NotifyStep : IWorkflowStep<PayState>
            {
                public Task<StepResult<PayState>> ExecuteAsync(
                    PayState state,
                    StepContext context,
                    CancellationToken cancellationToken)
                {
                    AttackGate.Record(nameof(NotifyStep), state.Marker);
                    return Task.FromResult(StepResult<PayState>.FromState(state));
                }
            }

            public sealed class FinishStep : IWorkflowStep<PayState>
            {
                public Task<StepResult<PayState>> ExecuteAsync(
                    PayState state,
                    StepContext context,
                    CancellationToken cancellationToken)
                {
                    AttackGate.Record(nameof(FinishStep), state.Marker);
                    return Task.FromResult(StepResult<PayState>.FromState(state));
                }
            }

            [Workflow("pay"{{persistence}})]
            public static partial class PayWorkflowDefinition
            {
                public static WorkflowDefinition<PayState> Definition => Workflow<PayState>
                    .Create("pay")
            {{definition}}
            }
            """;
    }
}
