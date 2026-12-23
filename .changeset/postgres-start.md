---
"go-workflow": minor
---

`postgresworld.Open` and `New` take the executor, and `World.Start` recovers active runs and executes deliveries in the background, replacing `Worker` and `WorkerOptions`. Add `postgresworld.Flow` and `Config.FlowURL`: with a nil executor, deliveries go to the app's flow route with a queue key kept in the database.
