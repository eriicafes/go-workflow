---
"go-workflow": minor
---

Add `localworld.Flow` and `Config.FlowURL`: a local World opened with a nil executor posts deliveries to the app's flow route, authenticated with the queue key in the data directory's `queue-auth-key`, as the Workflow SDK's Local World does.
