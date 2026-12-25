---
"go-workflow": minor
---

Run deliveries on the native core's turns: the core arms its own timers and watches the run's log while the flow waits on its inline steps, polling it every `WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS` (2 s) or, while the World's push is up, `WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS` (10 s), as the Workflow SDK reads them. Workflow and step metadata report the run's URL and whether its payloads are encrypted, as the core gives them.
