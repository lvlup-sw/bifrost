// =============================================================================
// <copyright file="AgentStepConfigurationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Reflection;
using Microsoft.Extensions.AI;
using Strategos.Abstractions;
using Strategos.Agents.Abstractions;
using Strategos.Agents.Configuration;
using Strategos.Agents.Tests.Fixtures;
using Strategos.Steps;

namespace Strategos.Agents.Tests.Unit.Configuration;

[Property("Category", "Unit")]
public sealed class AgentStepConfigurationTests
{
    // record check — records have a generated `EqualityContract` property
    //
    // Closed instance test
    //
    // Constructor accessibility — internal (the builder is the only sanctioned creator)
    //
    // no public constructors
    [Test]
    public async Task AgentStepConfiguration_SealedRecord_CarriesAllHookDelegates()
    {
        var openGeneric = typeof(AgentStepConfiguration<,>);
        await Assert.That(openGeneric.IsSealed).IsTrue();

        var equalityContract = openGeneric.GetProperty("EqualityContract", BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public);
        await Assert.That(equalityContract).IsNotNull();

        Func<DummyState, string> systemPrompt = _ => "sys";
        Func<DummyState, string> userPrompt = _ => "user";
        Func<DummyState, DummyResult, CancellationToken, Task<StepResult<DummyState>>> apply =
            (s, _, _) => Task.FromResult(new StepResult<DummyState>(s));

        var config = new AgentStepConfiguration<DummyState, DummyResult>(
            SystemPrompt: systemPrompt,
            UserPrompt: userPrompt,
            ApplyResult: apply,
            Tools: Array.Empty<AIFunction>(),
            ToolSources: Array.Empty<IToolSource>(),
            ChatOptions: null,
            MaxToolIterations: null);

        await Assert.That(config.SystemPrompt).IsEqualTo(systemPrompt);
        await Assert.That(config.UserPrompt).IsEqualTo(userPrompt);
        await Assert.That(config.ApplyResult).IsEqualTo(apply);
        await Assert.That(config.Tools.Count).IsEqualTo(0);
        await Assert.That(config.ToolSources.Count).IsEqualTo(0);
        await Assert.That(config.ChatOptions).IsNull();
        await Assert.That(config.MaxToolIterations).IsNull();

        var ctors = openGeneric.GetConstructors(BindingFlags.Public | BindingFlags.Instance);
        await Assert.That(ctors.Length).IsEqualTo(0);
        var internalCtors = openGeneric.GetConstructors(BindingFlags.NonPublic | BindingFlags.Instance);
        await Assert.That(internalCtors.Length).IsGreaterThan(0);
    }

    // DR-9: ToolSources is a non-null list that mirrors the Tools null-entry guard.
    [Test]
    public async Task Configuration_ToolSources_RejectsNullEntries()
    {
        Func<DummyState, string> systemPrompt = _ => "sys";
        Func<DummyState, string> userPrompt = _ => "user";
        Func<DummyState, DummyResult, CancellationToken, Task<StepResult<DummyState>>> apply =
            (s, _, _) => Task.FromResult(new StepResult<DummyState>(s));

        var ex = Assert.Throws<ArgumentException>(() => new AgentStepConfiguration<DummyState, DummyResult>(
            SystemPrompt: systemPrompt,
            UserPrompt: userPrompt,
            ApplyResult: apply,
            Tools: Array.Empty<AIFunction>(),
            ToolSources: new IToolSource[] { null! },
            ChatOptions: null,
            MaxToolIterations: null));

        await Assert.That(ex!.ParamName).IsEqualTo("ToolSources");
    }

    // DR-2: the optional streaming handler defaults to null and round-trips when supplied.
    [Test]
    public async Task Configuration_StreamingHandler_RoundTrips()
    {
        Func<DummyState, string> systemPrompt = _ => "sys";
        Func<DummyState, string> userPrompt = _ => "user";
        Func<DummyState, DummyResult, CancellationToken, Task<StepResult<DummyState>>> apply =
            (s, _, _) => Task.FromResult(new StepResult<DummyState>(s));

        var defaultConfig = new AgentStepConfiguration<DummyState, DummyResult>(
            SystemPrompt: systemPrompt,
            UserPrompt: userPrompt,
            ApplyResult: apply,
            Tools: Array.Empty<AIFunction>(),
            ToolSources: Array.Empty<IToolSource>(),
            ChatOptions: null,
            MaxToolIterations: null);

        await Assert.That(defaultConfig.StreamingHandler).IsNull();

        var handler = new RecordingStreamingHandler();
        var withHandler = new AgentStepConfiguration<DummyState, DummyResult>(
            SystemPrompt: systemPrompt,
            UserPrompt: userPrompt,
            ApplyResult: apply,
            Tools: Array.Empty<AIFunction>(),
            ToolSources: Array.Empty<IToolSource>(),
            ChatOptions: null,
            MaxToolIterations: null,
            StreamingHandler: handler);

        await Assert.That(withHandler.StreamingHandler).IsSameReferenceAs((IStreamingHandler)handler);
    }

    // Clean break (DR-9): the old MCP-specific member must be gone.
    [Test]
    public async Task Configuration_NoMcpToolSourceMember()
    {
        var openGeneric = typeof(AgentStepConfiguration<,>);
        var legacy = openGeneric.GetProperty("McpToolSource", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);
        await Assert.That(legacy).IsNull();
    }

    // T5 / #84: the dead ChatClientConfigurator property is removed; the
    // configurator is applied at compose-time in AgentStepBuilder.ComposeChatClient
    // and does not need to be stored on the configuration record.
    [Test]
    public async Task Configuration_NoChatClientConfiguratorMember()
    {
        var openGeneric = typeof(AgentStepConfiguration<,>);
        var dead = openGeneric.GetProperty(
            "ChatClientConfigurator",
            BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);
        await Assert.That(dead).IsNull();
    }

    private sealed record DummyState : IWorkflowState
    {
        public Guid WorkflowId { get; init; } = Guid.NewGuid();
    }

    private sealed record DummyResult(string Value);
}
