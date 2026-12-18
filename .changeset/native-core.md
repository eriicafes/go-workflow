---
"go-workflow": minor
---

Execute deliveries through the Workflow SDK's native core: the runtime moves to an internal package, `worlds/core` keeps only `Runtime`, `NewRuntime` and `WithConcurrency`, and its durable primitives and `WithRunAheadDepth` are removed.
