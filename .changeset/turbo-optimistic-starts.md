---
"go-workflow": patch
---

Run a run's first delivery in turbo mode and start its new inline steps while their creation is written, as the Workflow SDK does by default, with `WORKFLOW_TURBO`, `WORKFLOW_OPTIMISTIC_INLINE_START` and `WORKFLOW_OPTIMISTIC_BACKGROUND_START` turning them off or on as in the SDK. Step spans carry the SDK's step latency attributes (`step.ttfs_ms`, `step.stso_ms`, `step.rsfs_ms`, `step.final_scheduling_replay_ms` and `step.latency_optimizations`).
