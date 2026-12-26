---
"go-workflow": patch
---

Record the Workflow SDK's latency fields (`ttfs`, `stso`, `stepCount`, `eventCount`, `rsfs`, `finalSchedulingReplay`, `optimizations`) on an inline step's `step_completed` or `step_failed`, as whole milliseconds, and pass an empty `optimizations` list to the Vercel backend as the SDK does.
