---
"go-workflow": minor
---

`localworld.Open` takes the executor in its `Config` and starts the World, replacing `Prepare`, and a World without one posts deliveries to the flow route of the app at `Config.BaseURL`, which `localworld.Flow` serves.
