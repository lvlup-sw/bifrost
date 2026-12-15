---
title: "Trace a code review"
---

Open [CoderWorkflow.Define](https://github.com/lvlup-sw/bifrost/blob/main/samples/AgenticCoder/CoderWorkflow.cs). Analysis and planning happen once. Generation, tests and review form the loop.

```csharp
flow.From(Refinement).Iterate(Generate).ExitTo(HumanReview);
flow.From(Generate).Then(Test).Then(Review).Then(Refinement);
flow.From(HumanReview).IfRejectedOrTimedOut(RecordRejection).Then(RecordApproval);
```

The declaration caps refinement at three attempts. Check the state after review to see why the next pass runs. On exit, a person still decides whether to accept the change. Both recording jobs lead to `Complete`. Inspect the recorded decision before treating completion as approval.

Compare this with [paging through orders](/bifrost/guide/loops/), where the cursor determines whether another pass is needed.
