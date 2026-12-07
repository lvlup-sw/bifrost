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
- **The `[Append]` attribute** for accumulating history across iterations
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

### The [Append] Attribute: Why Accumulate History?

Consider two approaches to tracking attempts:

**Replace (default)**:
```csharp
public CodeAttempt? LatestAttempt { get; init; }  // Only keeps last
```

**Append**:
```csharp
[Append]
public IReadOnlyList<CodeAttempt> Attempts { get; init; } = [];  // Keeps all
```

Why append?

1. **Debugging**: See what was tried before the solution
2. **Audit trail**: Compliance requires knowing the AI's journey
3. **Feedback loop**: Next attempt can see what failed
4. **Learning**: Patterns emerge across many workflows

### Human Checkpoints: Trust but Verify

After the refinement loop, the reviewer sees the prompt and the two choices declared on the approval node. An approved decision sets `HumanApproved`. Selecting “Request changes” follows the rejected edge and leaves the approval flag false. Both paths run the final reporting job, which can distinguish the outcomes from the state.

---

## Design Decisions

| Decision | Why This Approach | Alternative | Trade-off |
|----------|-------------------|-------------|-----------|
| **Refinement guard** | Condition-based exit | Fixed iteration count | More flexible but needs good condition |
| **maxIterations: 3** | Typical AI improvement plateaus | 5, 10, unlimited | More attempts = more cost, diminishing returns |
| **[Append] on Attempts** | Need full history | Replace with latest | Memory usage, but essential for audit |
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
| **Replace instead of Append** | Lose audit trail | Use `[Append]` for history |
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
[WorkflowState]
public sealed record CoderState : IWorkflowState
{
    // Identity
    public Guid WorkflowId { get; init; }

    // Input
    public string TaskDescription { get; init; } = string.Empty;

    // Planning output (set once)
    public string? Plan { get; init; }

    // Iteration history (accumulates with [Append])
    [Append]
    public IReadOnlyList<CodeAttempt> Attempts { get; init; } = [];

    // Latest test results (replaced each iteration)
    public TestResults? LatestTestResults { get; init; }

    // Loop counter
    public int AttemptCount { get; init; }

    // Human approval flag
    public bool HumanApproved { get; init; }
}
```

**Why this design?**

- `Plan`: Set once by `PlanImplementation`, never changes
- `Attempts`: Accumulates via `[Append]`—each iteration adds, never replaces
- `LatestTestResults`: Replaced each iteration—we only need the most recent
- `AttemptCount`: Simple counter for logging and max iteration tracking
- `HumanApproved`: Set on the approved path after human review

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

The catalog declares six versioned Bifrost jobs. The workflow references those jobs for analysis, planning, code generation, testing, review, and completion. Each refinement attempt includes the results review, even when the tests pass. The human checkpoint follows either a successful attempt or the third failed attempt. [Catalog](CoderCatalog.cs) · [Workflow and approval options](CoderWorkflow.cs)

### The Key Step: GenerateCode

```csharp
public async Task<StepResult<CoderState>> ExecuteAsync(
    CoderState state,
    StepContext context,
    CancellationToken cancellationToken)
{
    // Build context from previous attempts (if any)
    var feedback = state.Attempts.Count > 0
        ? $"Previous attempt failed: {string.Join(", ", state.LatestTestResults?.Failures ?? [])}"
        : null;

    // Generate code with context
    var generatedCode = await _codeGenerator.GenerateAsync(
        state.TaskDescription,
        state.Plan!,
        feedback,  // This is the key: feed failure info to next attempt
        cancellationToken);

    // Create attempt record
    var attempt = new CodeAttempt(
        Code: generatedCode.Code,
        Reasoning: generatedCode.Reasoning,
        Timestamp: _timeProvider.GetUtcNow());

    // Return state with new attempt appended
    return state with
    {
        Attempts = [attempt],  // [Append] attribute adds this to existing list
        AttemptCount = state.AttemptCount + 1,
    };
}
```

**The feedback loop**: Notice how `state.LatestTestResults?.Failures` from the previous iteration becomes input to the next `GenerateAsync` call. This is what makes it iterative refinement rather than random retry.

---

## The "Aha Moment"

> **The difference between "retry on failure" and "iterative refinement" is what you do with the failure information.**
>
> A retry says "try again." Iterative refinement says "try again, and here's exactly what went wrong last time."
>
> The `[Append]` attribute on `Attempts` isn't just for logging—it's the memory that enables learning across iterations. Each attempt can see the full history of what's been tried.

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
dotnet test samples/AgenticCoder.Tests
```

The tests verify:
- Task analysis validation
- Plan generation
- Code generation with feedback incorporation
- Test execution and result capture
- Loop termination on success
- Loop termination on max iterations

---

## Key Takeaways

1. **Iterative refinement requires feeding failure information forward**—not just "try again"
2. **`[Append]` creates audit trails**—every attempt is preserved, not replaced
3. **maxIterations is a circuit breaker**—prevents infinite loops and budget overruns
4. **Human checkpoints before deployment**—AI code should never auto-deploy
5. **ReviewResults is a checkpoint, not a decision maker**—the loop condition handles termination

---

## Learn More

- [Iterative Refinement Pattern](../../docs/examples/iterative-refinement.md) - Detailed pattern documentation
- [Approval Flow Pattern](../../docs/examples/approval-flow.md) - Human-in-the-loop patterns
- [WorkflowState Attributes](../../docs/learn/index.md) - `[Append]`, `[Snapshot]`, and other reducers
