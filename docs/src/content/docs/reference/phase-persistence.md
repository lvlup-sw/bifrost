---
title: "Read legacy phase values"
---

Only the retired saga generator emitted a `Phase` enum. Current catalogs track visits and completion through the runtime.

For a legacy store, inspect a saved document and the serializer settings before changing the enum. If the document holds a number, preserve the old ordinal mapping. If it holds a name, preserve the spelling. A rename or reorder can otherwise change which step resumes.

Test the original reader against a restored copy. Include an active wait and a terminal record. Keep the old reader until those records have drained or you have verified their conversion. For new applications, [read the run snapshot](../api/workflow/) and [enable history](../workflow-history/).
