# AgenticCoder: Iterative Code Generation with Test-Driven Refinement

## The Problem: AI Gets It Wrong on the First Try

You've connected an LLM to your codebase for automated code generation. The first attempt looks promising, but:
- It misses edge cases
- It uses the wrong API patterns
- Tests fail for subtle reasons the AI didn't anticipate

**The naive solution**: Retry with "please fix the errors." This rarely works because:
- The AI doesn't know WHAT failed (just that something did)
- Each retry is independent—no accumulated learning
- You have no visibility into what's been tried
- Eventually you hit rate limits or give up

**What you need**: A structured iteration loop that:
1. Captures what went wrong (test failures, not just "error")
2. Feeds that information back into the next attempt
3. Accumulates history for debugging and audit
4. Has a hard limit to prevent infinite loops
5. Requires human sign-off before deployment

This is iterative refinement with test-driven feedback—exactly what AgenticCoder demonstrates.

---

## Learning Objectives

After working through this sample, you will understand:

- **Bounded refinement loops** with condition-based termination
- **Immutable state that accumulates history** across iterations
- **Typed job handlers** (`IJobHandler<TRequest, TResult>`) bound to generated job handles
- **Memoized sub-steps** with `JobAttemptContext.RunAsync`, so a retried attempt does not repeat a model call
- **The in-process `LocalWorkflowRunner`**, which runs the compiled workflow, its loop and its approval gate
- **Why loops need bounds** (max iterations as a safety mechanism)
- **Human checkpoints** for final approval before completion
- **State design** that supports iterative refinement

---

## Conceptual Foundation

### Iterative Refinement vs. Random Retry

| Approach | How It Works | Result |
|----------|--------------|--------|
| **Random Retry** | "Try again" with no context | Same mistakes repeated |
| **Iterative Refinement** | Feed failure details into next attempt | Each attempt is informed by previous failures |

The key difference is **what you do with failure information**:

```text
Random Retry:
  Attempt 1 → Fail → "Try again" → Attempt 2 → Same failure

Iterative Refinement:
  Attempt 1 → Fail("Missing null check") → "Fix: add null check" → Attempt 2 → Better
```

### Why Loops Need Bounds

An unbounded loop is a bug waiting to happen:

```text
Loop forever until tests pass:
  - What if the task is impossible?
  - What if the tests are flaky?
  - What if the AI is stuck in a local minimum?
  - What if you run out of budget/tokens?
```

The refinement node sets `MaxIterations` to three. Its guard checks the latest test results before each attempt. Success or exhaustion transfers control to human review.

### Accumulating History in Immutable State

Workflow state is an immutable record, and every handler returns a new state instead of changing its input. Consider two ways to track attempts:

**Replace**:
```csharp
public CodeAttempt? LatestAttempt { get; init; }  // Only keeps the last attempt
```

**Accumulate**:
```csharp
public IReadOnlyList<CodeAttempt> Attempts { get; init; } = [];

// In the handler:
return state with { Attempts = [.. state.Attempts, attempt] };
```

Why accumulate?

1. **Debugging**: See what was tried before the solution
2. **Audit trail**: Compliance requires knowing the AI's journey
3. **Feedback loop**: The next attempt can see what failed
4. **Learning**: Patterns emerge across many workflows

### Human Checkpoints: Trust but Verify

After the refinement loop, the reviewer sees the prompt and the two choices declared on the approval node. An approved decision sets `HumanApproved`. Selecting “Request changes” follows the rejected edge and leaves the approval flag false. Both paths run the final reporting job, which can distinguish the outcomes from the state.

---

## Design Decisions

| Decision | Why This Approach | Alternative | Trade-off |
|----------|-------------------|-------------|-----------|
| **Refinement guard** | Condition-based exit | Fixed iteration count | More flexible but needs good condition |
| **maxIterations: 3** | Typical AI improvement plateaus | 5, 10, unlimited | More attempts = more cost, diminishing returns |
| **Accumulate attempts in state** | Need full history | Replace with latest | Memory usage, but essential for audit |
| **Human checkpoint after loop** | Quality gate before completion | Auto-complete | Slower, but safer for production code |

### When to Use This Pattern

**Good fit when**:
- Output quality can be objectively measured (tests, linting, type checking)
- Failures provide actionable feedback (not just "wrong")
- Multiple attempts typically improve results
- Human oversight is required before deployment

**Poor fit when**:
- No objective quality measure exists
- Failures don't provide useful feedback
- First attempt is typically final (no iteration needed)
- Fully autonomous operation required

### Anti-Patterns to Avoid

| Anti-Pattern | Problem | Correct Approach |
|--------------|---------|------------------|
| **No max iterations** | Infinite loops burn budget | Always set `maxIterations` |
| **Retry without feedback** | Same mistakes repeated | Feed test failures to next attempt |
| **Replace instead of accumulate** | Lose audit trail | Append with `[.. state.Attempts, attempt]` |
| **Skip human checkpoint** | Unsafe auto-deployment | Always require approval for production |
| **Too many iterations** | Diminishing returns after ~3 | Escalate to human sooner |

---

## Building the Workflow

### The Shape First

```text
┌─────────────┐    ┌───────────────────┐    ┌──────────────────────────────────────────┐
│ AnalyzeTask │───▶│ PlanImplementation│───▶│              Refinement Loop             │
│             │    │                   │    │  ┌────────────┐  ┌─────────┐  ┌────────┐ │
│ "FizzBuzz"  │    │ "1. Handle 15     │    │  │GenerateCode│─▶│RunTests │─▶│Review  │ │
│ → Valid     │    │  2. Handle 3/5    │    │  └────────────┘  └─────────┘  └────────┘ │
│             │    │  3. Handle other" │    │         ▲              │                 │
└─────────────┘    └───────────────────┘    │         └──────────────┘                 │
                                            │            (if tests fail)               │
                                            │            (max 3 iterations)            │
                                            └──────────────────────────────────────────┘
                                                              │
                                                              ▼
                                            ┌──────────────────────────────────────────┐
                                            │         Human Checkpoint                 │
                                            │  "Review code before completion"         │
                                            │  [Approve] [Reject]                      │
                                            └──────────────────────────────────────────┘
                                                              │
                                                              ▼
                                                        ┌──────────┐
                                                        │ Complete │
                                                        └──────────┘
```

### State: What We Track

```csharp
public sealed record CoderState : IWorkflowState
{
    public Guid WorkflowId { get; init; }

    public string TaskDescription { get; init; } = string.Empty;

    // Planning output (set once)
    public string? Plan { get; init; }

    // Iteration history (each attempt is appended, never replaced)
    public IReadOnlyList<CodeAttempt> Attempts { get; init; } = [];

    // Latest test results (replaced each iteration)
    public TestResults? LatestTestResults { get; init; }

    public int AttemptCount { get; init; }

    public bool HumanApproved { get; init; }
}
```

`IWorkflowState` marks the record as workflow state. The repository's architecture checks hold every such record to init-only properties and immutable collections, so a handler can only return a new state.

**Why this design?**

- `Plan`: Set once by `PlanImplementation`, never changes
- `Attempts`: Each iteration appends one attempt, so the full history survives
- `LatestTestResults`: Replaced each iteration, because only the most recent matters to the loop guard
- `AttemptCount`: Simple counter for logging
- `HumanApproved`: Set on the approved path after human review

The workflow itself carries a `CoderRun(CoderState State, DateTimeOffset Deadline)`, which adds the admission deadline the dispatch nodes read.

### The CodeAttempt Record

```csharp
public sealed record CodeAttempt(
    string Code,        // The generated code
    string Reasoning,   // Why the AI made these choices
    DateTimeOffset Timestamp);  // When this attempt happened
```

**Why include Reasoning?**
- Debugging: Understand the AI's logic when something goes wrong
- Feedback: The reasoning from failed attempts informs the next attempt
- Audit: Compliance may require understanding the AI's decision process

### The workflow definition

The catalog declares six versioned jobs on the `coding` pool. The workflow route references those jobs for analysis, planning, code generation, testing, review, and completion. Each refinement attempt includes the results review, even when the tests pass. The human checkpoint follows either a successful attempt or the third failed attempt. [Catalog](CoderCatalog.cs) · [Workflow and approval options](CoderWorkflow.cs)

```csharp
public override void Define(WorkflowRoute<CoderRun> flow)
{
    flow.StartWith(Analyze).Then(Plan).Then(Refinement);
    flow.From(Refinement).Iterate(Generate).ExitTo(HumanReview);
    flow.From(Generate).Then(Test).Then(Review).Then(Refinement);
    flow.From(HumanReview).IfRejectedOrTimedOut(RecordRejection).Then(RecordApproval);
    flow.From(RecordApproval).Then(Complete);
    flow.From(RecordRejection).Then(Complete);
    flow.From(Complete).FinishWith(Done);
}
```

`Refinement` is a `Loop<CoderRun>` whose `While` guard checks the latest test results and whose `MaxIterations` is three. The source generator compiles the route at build time, so a dangling edge or an unbounded loop fails the build.

### The Key Handler: GenerateCode

Each job has a typed handler that implements `IJobHandler<CoderState, CoderState>`. The model call runs as a memoized sub-step: if the attempt fails after the call returns and the dispatcher retries it, the retry reads the recorded `CodeAttempt` instead of calling the model again. [Handler](Steps/GenerateCode.cs)

```csharp
public async ValueTask<CoderState> HandleAsync(
    CoderState state,
    JobAttemptContext context,
    CancellationToken cancellationToken)
{
    var previousAttempt = state.Attempts.Count > 0 ? state.Attempts[^1].Code : null;
    var feedback = state.LatestTestResults is { Passed: false }
        ? string.Join("\n", state.LatestTestResults.Failures)
        : null;

    var attempt = await context.RunAsync(
        GenerateStepKey,
        CoderJson.Default.CodeAttempt,
        async ct =>
        {
            var (code, reasoning) = await _generator.GenerateCodeAsync(
                state.TaskDescription, state.Plan ?? string.Empty, previousAttempt, feedback, ct);
            return new CodeAttempt(code, reasoning, DateTimeOffset.UtcNow);
        },
        cancellationToken: cancellationToken);

    return state with
    {
        Attempts = [.. state.Attempts, attempt],
        AttemptCount = state.AttemptCount + 1,
    };
}
```

**The feedback loop**: The failures in `state.LatestTestResults` from the previous iteration become input to the next `GenerateCodeAsync` call. This is what makes it iterative refinement rather than random retry.

### Hosting the Handlers and Running the Workflow

The host binds each generated job handle to its handler. Bifrost resolves the handler from a new DI scope for every attempt. [Registrations](CoderJobs.cs)

```csharp
var jobs = services.AddBifrost(CoderCatalog.CompiledService, CoderJson.Default.Options)
    .UseLocalExecution(options => options.ConfigurePool(CoderCatalog.Coding,
        limits => limits with { Pending = 16, PendingPerTenant = 16, Concurrency = 1, TerminalHistoryCapacity = 64 }));
jobs.For(CoderCatalog.Jobs.AnalyzeV1).Use<AnalyzeTask>();
jobs.For(CoderCatalog.Jobs.GenerateV1).Use<GenerateCode>();
// ...one binding per job
```

`LocalWorkflowRunner` then runs the compiled workflow on the local dispatcher. It evaluates the loop guard, dispatches each job, and calls the approval handler at the human checkpoint. The sample's approval handler checks the reviewer's `coder.review` grant and maps the chosen option to approved or rejected. The runner exchanges state as JSON, so the session adapts the workflow's named `[Binding]` methods through `IContinuationBindings`. [Session](CoderSession.cs)

---

## The "Aha Moment"

> **The difference between "retry on failure" and "iterative refinement" is what you do with the failure information.**
>
> A retry says "try again." Iterative refinement says "try again, and here's exactly what went wrong last time."
>
> The accumulated `Attempts` list isn't just for logging—it's the memory that enables learning across iterations. Each attempt can see the full history of what's been tried.

---

## Running the Sample

```bash
dotnet run --project samples/AgenticCoder
dotnet run --project samples/AgenticCoder -- --interactive
dotnet run --project samples/AgenticCoder -- --decision reject
```

### What you'll see

The default run analyzes the FizzBuzz task, creates a plan, and dispatches the generation, test, and review jobs until the implementation passes or the three-attempt limit is reached. The default local reviewer approves a passing run and rejects an exhausted run. Use `--interactive` to read the prompt and choose an option, or supply `--decision approve` or `--decision reject` for a scripted selection. The sample supplies a reviewer with the `coder.review` grant. Both decisions reach the final job, and the console reports the resulting approval state.

## Extension Exercises

### Exercise 1: Add Escalation on Max Iterations

When max iterations is reached without passing tests, escalate to a senior developer:

1. Add an `Escalated` flag to state
2. After the loop, check if `AttemptCount >= 3 && !LatestTestResults.Passed`
3. Add a different approval path for escalated cases

### Exercise 2: Track Improvement Metrics

Measure how much each iteration improves:

1. Add a `TestsPassedCount` to `TestResults`
2. Calculate improvement rate between iterations
3. Log when improvement stalls (might indicate stuck in local minimum)

### Exercise 3: Implement Rollback on Rejection

When a human rejects the code, go back to the refinement loop:

1. Handle the "reject" option in the approval step
2. Clear `HumanApproved` and route back to `GenerateCode`
3. Add the rejection reason to feedback for the next attempt

---

## Running Tests

```bash
dotnet run --project samples/AgenticCoder.Tests
```

The tests verify:
- Task analysis validation
- Plan generation
- Code generation with feedback incorporation
- Test execution and result capture
- Loop termination on success and on the three-attempt limit, run through `LocalWorkflowRunner`
- Exactly one human review per run, and rejection of a reviewer without the `coder.review` grant

---

## Key Takeaways

1. **Iterative refinement requires feeding failure information forward**—not just "try again"
2. **Accumulated state creates audit trails**—every attempt is preserved, not replaced
3. **maxIterations is a circuit breaker**—prevents infinite loops and budget overruns
4. **Human checkpoints before deployment**—AI code should never auto-deploy
5. **ReviewResults is a checkpoint, not a decision maker**—the loop condition handles termination

---

## Learn More

- [Workflow routes guide](../../docs/src/content/docs/guide/workflow-routes.md) - Routes, loops, approval gates and typed job handlers
- [Durable sleep, typed signals and step memoization](../Bifrost.SleepAndSignals/README.md) - Long waits and memoized sub-steps
