// =============================================================================
// <copyright file="WorkflowOperationVocabularyTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.RegularExpressions;

namespace Bifrost.Architecture.Tests;

/// <summary>Checks the receiver, operation name and result together, including extension methods.</summary>
public sealed class WorkflowOperationVocabularyTests
{
    private const string Run = "Bifrost.Execution.WorkflowRun";
    private const string Builder = "Bifrost.Durable.Workflow.PostgresWorkflowBuilder";
    private const string Accepted = "Bifrost.Durable.Workflow.StagedWorkflowStart<TState>.Accepted";
    private const string Stream = "System.Collections.Generic.IAsyncEnumerable<Bifrost.Execution.WorkflowUpdate!>!";
    private const string Token = "System.Threading.CancellationToken cancellationToken";
    private const string Services = "Microsoft.Extensions.DependencyInjection.IServiceCollection";

    private static readonly Dictionary<(string Receiver, string Member), string> Operations =
        WorkflowVocabularyTests.Vocabulary["operations"]!.AsArray()
            .ToDictionary(row => (row!["receiver"]!.GetValue<string>(), row["member"]!.GetValue<string>()),
                row => row!["returns"]!.GetValue<string>());

    private static readonly HashSet<string> Clients = Operations.Keys.Select(key => key.Receiver)
        .Append("Bifrost.Execution.LocalWorkflowRunner").ToHashSet(StringComparer.Ordinal);

    private static readonly HashSet<string> Hosts = WorkflowVocabularyTests.Vocabulary["registration"]!["receivers"]!
        .AsArray().Select(node => node!.GetValue<string>()).ToHashSet(StringComparer.Ordinal);

    private static readonly string[] Prefixes = WorkflowVocabularyTests.Vocabulary["registration"]!["prefixes"]!
        .AsArray().Select(node => node!.GetValue<string>()).ToArray();

    private static readonly Regex GenericParent = new(@"<[\w, ]+>(?=\.)", RegexOptions.CultureInvariant);

    private static readonly Regex Method = new(
        @"^(?:[a-z]+ )*(?<type>[\w.]+)(?:<[^>]+>)?\.(?<member>\w+)(?:<[^>]+>)?\((?<parameters>.*)\) -> (?<result>.+)$",
        RegexOptions.CultureInvariant);

    private static readonly Regex TokenParameter = new(
        @"(?:^|, )System\.Threading\.CancellationToken \w+(?: = default\(System\.Threading\.CancellationToken\))?",
        RegexOptions.CultureInvariant);

    private static readonly Regex Qualifiers = new(@"(?:\w+\.)+|!", RegexOptions.CultureInvariant);

    [Test]
    [Arguments("net10.0")]
    [Arguments("net11.0")]
    public async Task CurrentOperationsAndRegistrationsUseTheSharedVocabulary(string target)
    {
        var symbols = WorkflowVocabularyTests.CurrentSymbols(target).ToArray();
        await Assert.That(symbols.Any(line => line.Contains(".DurableWorkflowClient.StartWorkflowAsync", StringComparison.Ordinal))).IsTrue();
        await Assert.That(symbols.Any(line => line.Contains(".BifrostRegistration.AddBifrost(", StringComparison.Ordinal))).IsTrue();
        await Assert.That(symbols.Where(IsViolation)).IsEmpty();
    }

    [Test]
    [Arguments(Run + "<TState>.WatchAsync(" + Token + ") -> " + Stream, false)]
    [Arguments(Run + "<TState>.Watch(" + Token + ") -> " + Stream, true)]
    [Arguments(Run + "<TState>.SubscribeAsync(" + Token + ") -> " + Stream, true)]
    [Arguments(Run + "<TState>.WatchAsync(" + Token + ", int count) -> " + Stream, true)]
    [Arguments(Run + "<TState>.WatchAsync(" + Token + ") -> System.Threading.Tasks.Task!", true)]
    [Arguments(Run + "<TState>.GetAwaiter() -> System.Runtime.CompilerServices.TaskAwaiter", true)]
    [Arguments("static Bifrost.Extensions.WatchAsync<T>(this " + Run + "<T>! run, " + Token + ") -> " + Stream, false)]
    [Arguments("static Bifrost.Extensions.SubscribeAsync<T>(this " + Run + "<T>! run, " + Token + ") -> " + Stream, true)]
    [Arguments("static Bifrost.Hosting.AddBilling(this " + Services + "! services) -> " + Services + "!", false)]
    [Arguments("static Bifrost.Hosting.RegisterBilling(this " + Services + "! services) -> " + Services + "!", true)]
    [Arguments("static Bifrost.Hosting.AddBillingAsync(this " + Services + "! services) -> System.Threading.Tasks.Task!", true)]
    [Arguments(Builder + ".AddAllRoles<TAccess>() -> Bifrost.Durable.Workflow.Supervisor.DurableWorkerHandlerBuilder!", false)]
    [Arguments(Builder + ".RegisterAllRoles<TAccess>() -> " + Builder + "!", true)]
    [Arguments(Builder + ".AddRetainedActivation() -> void", true)]
    [Arguments("Bifrost.Durable.Workflow.WorkflowDeployment.RegisterSignal<TPayload>() -> void", true)]
    [Arguments("Bifrost.Execution.IWorkflowRunAccess.AuthorizeAsync(" + Token + ") -> System.Threading.Tasks.ValueTask<bool>", false)]
    [Arguments("Bifrost.Execution.IWorkflowRunAccess.CheckAsync(" + Token + ") -> System.Threading.Tasks.ValueTask<bool>", true)]
    [Arguments(Accepted + ".AfterCommitAsync() -> System.Threading.Tasks.Task!", false)]
    [Arguments(Accepted + ".AfterCommitAsync() -> System.Threading.Tasks.ValueTask", true)]
    [Arguments(Accepted + ".CommitAsync() -> System.Threading.Tasks.Task!", true)]
    [Arguments("static Bifrost.Extensions.CommitAsync<TState>(this " + Accepted + "! start) -> System.Threading.Tasks.Task!", true)]
    [Arguments("Bifrost.Ontology.WorkflowRun.Subscribe() -> " + Stream, false)]
    [Arguments("Bifrost.Execution.LocalWorkflowRunner.RunAsync<T>() -> System.Threading.Tasks.Task<T>!", false)]
    [Arguments("Bifrost.Execution.LocalWorkflowRunner.RunAsync<T>() -> void", true)]
    public async Task OperationNamesAreSpecificToTheirReceiver(string signature, bool violation)
    {
        await Assert.That(IsViolation(signature)).IsEqualTo(violation);
    }

    [Test]
    public async Task CompiledStreamSymbolsKeepTheBclContract()
    {
        var methods = typeof(StreamConsumer).GetMethods().Where(method => method.DeclaringType == typeof(StreamConsumer));
        var violations = methods.Where(method => IsViolation(
            Run,
            method.Name,
            string.Join(", ", method.GetParameters().Select(p => $"{p.ParameterType.FullName} {p.Name}")),
            Format(method.ReturnType))).Select(method => method.Name);

        await Assert.That(violations).IsEquivalentTo(["SubscribeAsync", "ReadHistoryAsync"]);
    }

    private static string Format(Type type) => type.IsGenericType
        ? type.Name.Split('`')[0] + "<" + string.Join(", ", type.GenericTypeArguments.Select(Format)) + ">"
        : type.Name;

    private static bool IsViolation(string signature)
    {
        var match = Method.Match(GenericParent.Replace(signature, string.Empty));
        if (!match.Success)
        {
            return false;
        }

        var parameters = match.Groups["parameters"].Value;
        var type = match.Groups["type"].Value;
        var receiver = parameters.StartsWith("this ", StringComparison.Ordinal)
            ? parameters[5..].Split('<', '!', '?', ' ')[0]
            : type;
        var member = match.Groups["member"].Value;
        if ((!Hosts.Contains(receiver) && !Clients.Contains(receiver)) || type.EndsWith("." + member, StringComparison.Ordinal))
        {
            return false;
        }

        return IsViolation(receiver, member, parameters, Qualifiers.Replace(match.Groups["result"].Value, string.Empty));
    }

    // Only standard BCL signatures are exempt. Extensions with similar names remain in scope.
    private static bool IsViolation(string receiver, string member, string parameters, string result)
    {
        var token = TokenParameter.Match(parameters);
        if (token.Success && (token.Index + token.Length != parameters.Length ||
            token.Value.TrimStart(',', ' ').Split(" = ")[0] != Token))
        {
            return true;
        }

        if ((member == "DisposeAsync" && parameters.Length == 0 && result == "ValueTask") ||
            (member == "GetAsyncEnumerator" && token.Success && token.Index == 0 &&
                result.StartsWith("IAsyncEnumerator<", StringComparison.Ordinal)))
        {
            return false;
        }

        var asynchronous = result is "Task" or "ValueTask" || result.StartsWith("Task<", StringComparison.Ordinal) ||
            result.StartsWith("ValueTask<", StringComparison.Ordinal) || result.StartsWith("IAsyncEnumerable<", StringComparison.Ordinal);
        if (asynchronous != member.EndsWith("Async", StringComparison.Ordinal))
        {
            return true;
        }

        var exception = WorkflowVocabularyTests.ExceptionFor(receiver, member);
        if (Hosts.Contains(receiver))
        {
            var registration = Prefixes.Any(prefix => member.StartsWith(prefix, StringComparison.Ordinal));
            var chainable = receiver.EndsWith("." + result, StringComparison.Ordinal) || result.EndsWith("Builder", StringComparison.Ordinal);
            return asynchronous || (!exception && !(registration && chainable));
        }

        return !asynchronous || (!exception &&
            (!Operations.TryGetValue((receiver, member), out var expected) || result != expected));
    }

    private sealed record WorkflowUpdate;

    private abstract class StreamConsumer : IAsyncEnumerable<WorkflowUpdate>, IAsyncDisposable
    {
        public abstract IAsyncEnumerable<WorkflowUpdate> WatchAsync(CancellationToken cancellationToken);

        public abstract IAsyncEnumerable<WorkflowUpdate> SubscribeAsync(CancellationToken cancellationToken);

        public abstract IAsyncEnumerable<WorkflowUpdate> ReadHistoryAsync(CancellationToken cancellationToken, int count);

        public abstract IAsyncEnumerator<WorkflowUpdate> GetAsyncEnumerator(CancellationToken cancellationToken);

        public abstract ValueTask DisposeAsync();
    }
}
