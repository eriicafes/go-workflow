---
"go-workflow": patch
---

World Remote serves `runs.getMany`, `runs.cancelMany` and a run's event feed when the served World has them, listed as the `getMany`, `cancelMany` and `eventsFeed` features, and `worlds/remote` uses each only when its server lists it. `worlds.Features` reports them, `worlds.ReadBatches`, `worlds.CancelBatches` and `worlds.EventsFeed` check a World for them, and `worlds.GetRunsEach` reads runs one at a time.
