---
"go-workflow": patch
---

Add `StartOptions.AllowSpeculativeDecisions` and the `worlds.ExecutionContextAllowSpeculativeDecisions`, `worlds.ExecutionContextWorkflowVM` and `worlds.DefaultWorkflowVM` names: a run records its setting for speculative decisions, from the option or `WORKFLOW_ALLOW_SPECULATIVE_DECISIONS`, as the Workflow SDK's start does.
