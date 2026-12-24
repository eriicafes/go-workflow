---
"go-workflow": patch
---

Keep native core instances for reuse by their memory size, not their largest message.
Compile the core once when its cache directory can't be written, and replay for another writer's event a write reports while inline steps run.
