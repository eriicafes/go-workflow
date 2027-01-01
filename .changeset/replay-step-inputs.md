---
"go-workflow": minor
---

A replay no longer encodes the inputs of recorded steps, so a marshal method nested in an input runs only when its step is created.
