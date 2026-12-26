---
"go-workflow": patch
---

Give values identity as JavaScript objects have it: within one payload, a pointer, map, slice or frozen value is encoded once wherever it recurs and decoded as one Go value, and a frozen value passed on from a step keeps the identity the native core handed it with, so the core knows it for the version it was read as, as the Workflow SDK does, while `workflow.Freeze` makes a new value.
