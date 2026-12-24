---
"go-workflow": patch
---

A delivery keeps its workflow running between activations: after the first replay, it hands the workflow only the new jobs, and replays from the start only when the core asks.
