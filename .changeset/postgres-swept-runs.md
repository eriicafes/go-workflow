---
"go-workflow": patch
---

The Postgres World refuses an event to a run its metadata retention deleted as the Workflow SDK's world-postgres does: a `*RunExpiredError` for a `run_started`, a `hook_received` and a `step_started` that does not create its step, and `ErrEntityConflict` alone for every other event. Writes and closes of a deleted run's streams are dropped.
