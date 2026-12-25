---
"go-workflow": patch
---

A hook resume writes its payload in the formats the hook's run reads, as the Workflow SDK detects them from its recorded `workflowCoreVersion` and `nodeVersion`, and wakes the run at its spec version.
