---
"go-workflow": patch
---

Add `ReplayDivergenceCount` and `ReplayDivergenceEventIDs` to `worlds.EventsCreateParams`, the divergences a delivery recovered from, which the Vercel World sends as telemetry; read `WORKFLOW_REPLAY_DIVERGENCE_MAX_RETRIES` and `WORKFLOW_REPLAY_TIMEOUT_MAX_RETRIES`.
