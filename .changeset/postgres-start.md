---
"go-workflow": minor
---

`postgresworld.Open` takes the executor and an optional pool in its `Config` and starts the World's workers, replacing `New`, `Worker` and `WorkerOptions`, and `Config.BaseURL` and `Config.SkipWorkers` choose whether they post to the app's flow route or don't run.
