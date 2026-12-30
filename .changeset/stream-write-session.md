---
"go-workflow": minor
---

Replace `worlds.StreamWriter` with `StreamWriteSession`, whose `Write` takes the writer's `chunkSeq`, which can write after `Release` and which `Dispose` ends.
