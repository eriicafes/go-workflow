---
"go-workflow": minor
---

Runs record the Workflow SDK's `workflow.start`, `workflow.execute`, `workflow.run`, `queue.publish`, `step.execute` and stream spans, its `workflow.step.execute.duration` metric and its run baggage, `WORKFLOW_TRACE_MODE` picks how deliveries relate to the run's start trace, and world-http counts refused deliveries in `workflow.queue.delivery.refused`.
