---
title: "Workflow compiler diagnostics"
---

Start with the first diagnostic on the declaration. A missing generated handle can be a consequence of a failed catalog build.

| Code | What to check |
| --- | --- |
| BF110 | Verify the module file, key and positive module version. |
| BF111 | Check the binding class and the reported reason for each unresolved binding. |
| BF112 | Include the scheduled workflow and match its input projection to the state schema. |
| BF113 | Check how a review-required outcome changes state when the run parks. |
| BF114 | Replace captured variables, current time or unsupported calls in inline projections with recorded data or a named binding. |
| BF115 | Give every occurrence of a repeated dispatch an explicit key. |
| BF116, BF117 | Inspect the fragment and related location for cycles, duplicate keys or invalid expansion. |
| BF118 | Check the branch selector, labels and case coverage. |
| BF119 | Check versioned union tags, schemas and the serialized payload shape. |
| BF131 | A portable program is over an evaluation limit. Make the expression less deep, split a long walk with a step that waits, or copy fewer parts of the state in one transition. |

After correcting the declaration, build the consuming project and compare the generated graph with the deployed version. See [expression rules](/bifrost/guide/workflow-routes/#keep-decisions-deterministic) and [role outputs](/bifrost/reference/api/generators/).

## Earlier diagnostic names

For AGWF codes use the [generated catalog](https://github.com/lvlup-sw/bifrost/blob/main/docs/diagnostics/agwf.md). If an older project reports AGSR for reducer attributes, identify the generator version before applying a fix. The [migration guide](/bifrost/guide/typed-step-plans/) maps older steps into current declarations.

## Workflow binding diagnostics

When an ontology action binds to a workflow, check the binding before changing the public contract.

| Code | Resolution |
| --- | --- |
| AGWF039 | Match exactly one workflow by its ordinal ID. Check imported definitions for collisions. |
| AGWF040 | Resolve each occurrence to one [action identity](/bifrost/reference/api/workflow/#workflow-action-identity). |
| AGWF041 | Inspect the counterexample and the reported subject, frame, authority or isolation obligation. |
| AGWF042 | Replace opaque inputs with declarations the analyzer can prove. A runtime check alone cannot discharge a compile-time proof. |

See the [action calculus](/bifrost/reference/action-calculus/) for the proof rules.

## Portable binding diagnostics

A portable binding is a binding that the host can also evaluate from the program document. Use these resolutions when a binding is legal C# but has no portable form.

| Code | Resolution |
| --- | --- |
| AGWF054 | Rewrite the reported construct with a form that the portable expression language supports, or move the work into a job. |
| AGWF055 | Write each arithmetic operation in a `checked` expression, so the C# path and the portable path fail in the same way on overflow. |
