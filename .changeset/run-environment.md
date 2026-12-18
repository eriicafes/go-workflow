---
"go-workflow": minor
---

Add the optional worlds.Environments interface, which the Vercel World implements, so a run's first delivery in another environment than its creator's is acknowledged without running; StartQueueInput now takes the World.
